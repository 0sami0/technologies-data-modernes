# TP 1 · Socle technique et couche Bronze

## 1. Tableau comparatif CSV vs Parquet

| Mesure | CSV | Parquet |
| :--- | :--- | :--- |
| Taille sur MinIO (Mo) | 27,9 Mo | 10,6 Mo |
| Temps de la requête 1 ou 2 (s) | 0,229 s | 0,034 s |
| Nombre de colonnes lues | 8 (toutes les colonnes) | 3 (`city`, `amount`, `status`) |

**Bonus Polars :** La même requête sur Parquet avec `polars.scan_parquet(...)` s'exécute en **0,218 s** (contre **0,034 s** pour DuckDB).

*(Insérer ici la capture d'écran de la console MinIO `http://localhost:9001` montrant les buckets `bronze`, `silver` et `gold` et les objets ingérés.)*

---

## 2. Réponses aux questions — Étape 3 (Ingestion Bronze)

1. **Facteur de compression CSV vs Parquet et origine de l'écart :**
   - Facteur de compression mesuré : `27,9 / 10,6 ≈ 2,63×` (Parquet est ~2,6× plus léger).
   - **Origine :** Le CSV stocke toutes les valeurs en texte brut avec séparateurs ligne par ligne, alors que Parquet est un format binaire **orienté colonne**, **typé**, qui applique des encodages adaptés par colonne (dictionnaire sur les chaînes répétitives comme `city` et `status`, RLE/bit-packing) ainsi qu'une compression **SNAPPY** par page/row-group.

2. **Motif `ingestion_date=...` :**
   - Ce motif s'appelle le **Hive partitioning** (partitionnement de style Hive).
   - Il permet d'organiser les objets par valeur de clé dans des sous-dossiers et aux moteurs (DuckDB, Spark) d'effectuer du **partition pruning** (ne lire que les dossiers correspondant aux dates filtrées) tout en exposant `ingestion_date` comme colonne virtuelle.

3. **Rôle de `_ingested_at` et `_batch_id` :**
   - `_ingested_at` (horodatage UTC d'ingestion) et `_batch_id` (identifiant unique du lot) assurent la **traçabilité (lignage/audit)** et permettent le **rejeu** ou la **dédoublonnage** en aval (par exemple en gardant la version la plus récente d'une commande en couche Silver).

4. **Idempotence lors de la relance du script :**
   - **Non**, la couche Bronze n'est pas idempotente ici : la 2ᵉ exécution a créé un nouveau lot `7ce277ee` (`10,6 Mo`) en plus du lot `306cc60d` (`10,6 Mo`), dupliquant les 200 000 commandes dans le même dossier `ingestion_date=2026-12-10/`.
   - **Problème :** En cas de reprise sur erreur ou de ré-exécution d'une tâche d'orchestration, les données sont ingérées plusieurs fois.
   - **Correction :** Utiliser une **clé déterministe** dérivée de la fenêtre/source (ex. `ingestion_date={day}/orders_{day}.parquet` ou `batch_id` hashé sur la date/fichier source) afin qu'une ré-exécution écrase le même objet au lieu d'en ajouter un second, ou maintenir un journal des lots déjà ingérés.

---

## 3. Réponses aux questions — Étape 5 (Réflexion)

1. **Pourquoi DuckDB peut interroger MinIO sans charger les données au préalable :**
   - Grâce à l'extension `httpfs`, DuckDB utilise l'API HTTP S3 avec des requêtes **HTTP Range GET**. Pour un fichier Parquet, il lit d'abord le *footer* (métadonnées et statistiques min/max) puis ne télécharge que les plages d'octets correspondant aux **colonnes** et **row groups** nécessaires à la requête (*projection & predicate pushdown*).

2. **Limites d'un dossier Parquet brut pour gérer des mises à jour (`PAID` → `SHIPPED`) :**
   - Un fichier Parquet est **immuable** : on ne peut pas modifier une seule ligne en place. Pour mettre à jour une commande, il faudrait réécrire tout le fichier concerné, sans garantie transactionnelle (ACID) ni gestion de concurrence.

3. **Lecture concurrente pendant l'écriture d'un nouveau lot :**
   - En stockage objet S3, `put_object` est atomique pour un seul objet, mais l'écriture d'un lot multi-fichiers n'est **pas atomique** au niveau du dossier : un lecteur peut voir un état partiel (seulement une partie des nouveaux fichiers) ou lire des fichiers temporaires s'il n'y a pas de couche de métadonnées transactionnelle (comme Apache Iceberg).

4. **Stratégie de suppression (droit à l'effacement RGPD) :**
   - En couche Bronze immuable, réécrire tous les fichiers Parquet concernés en filtrant `customer_id != X` (coûteux) ou adopter un **format de table ouvert** (Apache Iceberg / Delta Lake) en couche Silver/Bronze permettant des `DELETE` ciblés suivis d'un `expire_snapshots` + `remove_orphan_files` pour purger physiquement les fichiers contenant les données supprimées.

5. **Cas où conserver du CSV ou du JSON en Bronze plutôt que du Parquet :**
   - Lorsque la source fournit déjà des flux semi-structurés à **schéma évolutif ou imbriqué** (JSON d'API/webhooks, logs applicatifs) qu'on souhaite archiver strictement **à l'identique (« raw »)** sans risquer d'erreur de typage/parsing lors de l'ingestion, afin de pouvoir rejouer le parsing en aval si une règle change.
