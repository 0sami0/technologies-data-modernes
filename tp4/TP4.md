# TP 4 · Orchestration Dagster et streaming Apache Kafka

## 1. Orchestration Dagster (Partie A)

* **Exécution complète du graphe (`bronze_orders` → `silver/orders` → `shopnova_dbt`) :** `RUN_SUCCESS` en `27,36 s` (`bronze_orders` : `4,59 s`, `silver/orders` : `1,02 s`, `shopnova_dbt` : `9,34 s`, `20/20 PASS`).
* **Planification :** `shopnova_daily` configurée à `0 6 * * *` (`Africa/Casablanca`).
* **Relances et échec :** En cas d'erreur dans `bronze_orders`, Dagster applique la `RetryPolicy(max_retries=3, delay=10)` puis bloque les assets en aval (`silver/orders`, `shopnova_dbt`). En cas d'échec d'un test dbt sur `fct_orders`, le mart aval `mart_ca_journalier` n'est pas construit (`SKIP`), et **Re-execute from failure** permet de ne relancer que l'étape en échec après correction.

*(Insérer ici les captures : graphe d'assets Dagster, exécution en échec puis réussie.)*

---

## 2. Streaming Apache Kafka (Partie B)

### Répartition observée des 3 partitions (`group.id = "bronze-writer"`)

* **1 consommateur :** `partitions : [0, 1, 2]`
* **2 consommateurs :** `partitions : [2]` et `partitions : [0, 1]`
* **3 consommateurs :** `partitions : [1]`, `partitions : [0]`, `partitions : [2]`
* **4 consommateurs :** un consommateur reste inactif avec `partitions : []` (car il n'y a que 3 partitions).

### État du consumer group (`kafka-consumer-groups.sh --describe`)

* Partition `0` : offset `77 / 77` (`LAG = 0`)
* Partition `1` : offset `82 / 82` (`LAG = 0`)
* Partition `2` : offset `70 / 70` (`LAG = 0`)
* Total vérifié dans MinIO via DuckDB (`s3://bronze/stream/orders/*/*.parquet`) : `229` événements, `229` `order_id` distincts.

*(Insérer ici la capture de la répartition des partitions dans les terminaux.)*

---

## 3. Réponses aux questions

1. **Garantie de livraison du consommateur :**
   * Le consommateur offre une garantie **at-least-once** (au moins une fois).
   * **Justification :** `enable.auto.commit` est à `False`, et `c.commit(asynchronous=False)` est exécuté **après** `s3.put_object(...)`. Si le processus plante juste après l'écriture dans MinIO et avant le commit de l'offset dans Kafka, les mêmes messages seront relus et réécrits au redémarrage (aucune perte de données, mais doublons possibles).

2. **Pourquoi utiliser `order_id` comme clé du message (et effet sans clé) :**
   * Kafka calcule le hash de la clé pour router tous les événements d'un même `order_id` vers **la même partition**, garantissant leur **ordre chronologique** (ex. `PAID` puis `SHIPPED`).
   * Sans clé (`key=None`), les messages sont répartis en *sticky/round-robin* sur les 3 partitions : l'ordre des événements d'une même commande n'est plus garanti à la consommation.

3. **Problème des petits fichiers et solution :**
   * **Oui**, un flush toutes les 30 secondes ou tous les 1 000 événements génère de nombreux petits fichiers Parquet dans Bronze.
   * **Conséquences :** Surcharge des requêtes LIST/GET sur S3, explosion des métadonnées et ralentissement des lectures analytiques.
   * **Traitement (séance 2) :** Effectuer une **compaction** périodique (comme `rewrite_data_files` dans Apache Iceberg pour regrouper les fichiers vers une taille cible de 128 Mo) ou consolider lors du passage en Silver.

4. **Rendre l'alimentation de la couche Silver idempotente malgré les doublons :**
   * Appliquer un **dédoublonnage déterministe sur la clé métier** `order_id` en ne conservant que la version la plus récente (ex. `SELECT DISTINCT ON (order_id) ... ORDER BY order_id, _ingested_at DESC` dans DuckDB, `dropDuplicates` ou `MERGE INTO` dans Spark/Iceberg).

5. **Idempotence de bout en bout du pipeline Dagster & étape la plus fragile :**
   * **Non**, le pipeline n'est pas totalement idempotent de bout en bout si l'on relance depuis Bronze.
   * **`silver/orders`** (réécriture dédoublonnée) et **`shopnova_dbt`** (`delete+insert` sur `unique_key='order_id'`) sont idempotents à entrée Bronze constante.
   * **Étape la plus fragile :** **`bronze_orders`** (`tp1/ingest.py`), car elle génère à chaque exécution 200 000 nouveaux `uuid4()` et crée un nouveau fichier aléatoire dans MinIO, augmentant la table Silver et `fct_orders` à chaque relance.

6. **Comparaison approche orientée tâches (Airflow) vs orientée assets (Dagster) :**
   * **Airflow (orienté tâches)** définit *comment et quand* enchaîner des opérations impératives (`ingest` → `clean` → `dbt`), sans modéliser nativement les tables/fichiers produits ni leur état.
   * **Dagster (orienté assets)** modélise directement les **données produites** (`bronze_orders`, `silver/orders`, modèles dbt) et déduit automatiquement le graphe de dépendances, offrant le lignage unifié jusqu'aux colonnes/modèles dbt, les métadonnées (`nb_lignes`), les *asset checks* intégrés et la reprise ciblée (*Re-execute from failure*).
