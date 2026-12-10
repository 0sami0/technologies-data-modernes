# TP 2 · Couche Silver avec Spark et Apache Iceberg

## 1. Suivi des fichiers et snapshots après chaque étape

| Étape | Opération | Nb de snapshots | Nb de fichiers actifs | Remarques |
| :--- | :--- | :--- | :--- | :--- |
| Étape 2 | `append` initial | 1 | 91 | 400 000 lignes sur 91 partitions journalières |
| Étape 3a | `MERGE INTO` (Copy-on-Write) | 2 | 92 | 1 fichier réécrit (+2 ajoutés, -1 supprimé) |
| Étape 3b | `MERGE INTO` (Merge-on-Read) | 3 | 95 (94 data + 1 pos-delete) | 0 fichier réécrit, 1 fichier position-delete |
| Étape 4 | `DELETE` + `rollback_to_snapshot` + `ALTER` | 4 | 91 | Retour à l'état du snapshot initial (400 000 lignes) |
| Étape 5 | `rewrite_data_files` + `expire_snapshots` | 2 (retain_last=5) | 4 | 91 petits fichiers compactés en 4 fichiers (~13,6 Mo) |

---

## 2. Comparaison chiffrée Copy-on-Write vs Merge-on-Read ()

| Métrique (snapshot) | Copy-on-Write (`7123210200019229097`) | Merge-on-Read (`4993347481479211841`) |
| :--- | :--- | :--- |
| `added-data-files` | 2 | 2 |
| `deleted-data-files` | 1 | 0 |
| `added-position-delete-files` | 0 | 1 |
| `added-records` | 4 742 | 1 500 |
| `deleted-records` | 4 242 | 0 |

---

## 3. Arborescence annotée de `metadata/` (et `data/`)

```text
s3://warehouse/silver/orders/
├── data/
│   └── order_ts_day=YYYY-MM-DD/      # Fichiers de données Parquet (zstd) + position-delete files
└── metadata/
    ├── 00000-9d3ddcde-e0ce-4a0c-8afc-97bdcf60f92d.metadata.json
    ├── 00001-d86f074c-1f29-4689-a9be-66ed526aeec4.metadata.json
    ├── 00002-d2b30245-5e73-471c-9759-608617a3b592.metadata.json
    ├── 00003-036f68ab-45c7-490a-832e-801ea0621298.metadata.json
    ├── 00004-83e72ecf-c759-420a-8cc8-76113e70eb0a.metadata.json
    ├── 00005-08c020de-b8be-4280-a267-40f890aa286d.metadata.json
    ├── 00006-38316aef-659e-4b5a-8034-a9180e17166b.metadata.json
    ├── 00007-07c6493b-112f-453c-ad34-4138598aac4e.metadata.json
    ├── 00008-ed026a07-4988-4e6a-9d3a-4d078421467b.metadata.json
    ├── 00009-1c73f92c-aa1a-4d76-b9c8-aa2c445b39c4.metadata.json
    ├── 00010-fa51a0cb-ef43-457b-a64c-ece827e31fdc.metadata.json
    ├── 00011-1ddf8d0b-b365-4416-8e48-1540ec44e3ab.metadata.json
    ├── 00012-eac48178-3e9e-45bf-8f14-89aaf43d5c71.metadata.json
    ├── ad56dee4-421d-44ee-a950-38284ed3c694-m0.avro
    ├── ad56dee4-421d-44ee-a950-38284ed3c694-m1.avro
    ├── c7f003f8-c9d0-48af-ba1f-90383ccb1431-m0.avro
    ├── snap-5922322507870809505-1-ad56dee4-421d-44ee-a950-38284ed3c694.avro
    ├── snap-6198181162626161913-1-c7f003f8-c9d0-48af-ba1f-90383ccb1431.avro
```

* **`*.metadata.json`** : état complet de la table à un instant donné (schémas `schema-id` 0..3, spécifications de partition `spec-id` 0..1, liste des snapshots et `current-snapshot-id`).
* **`snap-*.avro` (manifest list)** : liste des fichiers manifestes composant un snapshot, avec statistiques par partition.
* **`*-m*.avro` (manifest file)** : liste des fichiers Parquet (`content=0`) et de suppression (`content=1`) avec leurs bornes min/max par colonne.

---

## 4. Réponses aux questions

### Étape 2 — Table Silver et métadonnées
1. **Nombre de dossiers `order_ts_day=…` dans MinIO :**
   - **91 dossiers**. `ingest.py` génère des `order_ts` tirés aléatoirement sur une plage de `0` à `90` jours dans le passé, soit **91 jours calendaires distincts**.
2. **Inspection du dernier `*.metadata.json` (`00012-...`) :**
   - `format-version` : `2`
   - `current-snapshot-id` : `5922322507870809505`
   - `current-schema-id` : `3` (colonnes `order_id`, `customer_id`, `order_ts`, `delivery_city`, `amount decimal(12, 2)`, `status`, `_ingested_at`, `channel`)
   - `partition-specs` : `spec-id: 0` (`order_ts_day`, transform `day`, `source-id: 3`) et `spec-id: 1` (`order_ts_month`, transform `month`, `source-id: 3`).
3. **`EXPLAIN` sans citer la colonne de partition :**
   - **Oui**, le partitionnement est quand même exploité automatiquement par Iceberg. Ce mécanisme s'appelle le **Hidden Partitioning** (partitionnement caché) : Iceberg traduit le prédicat sur `order_ts` via la transformation `days(order_ts)` pour élaguer les partitions (`partition pruning`) sans que l'utilisateur ait besoin de filtrer une colonne de partition dédiée.

### Étape 3 — Upsert avec `MERGE INTO`
1. **Fichiers de données réécrits pour modifier 1 000 lignes :**
   - En **copy-on-write** : **1 fichier de données** a été supprimé/réécrit (et 2 nouveaux fichiers créés : la partition réécrite + 1 fichier pour les 500 insertions).
   - En **merge-on-read** : **0 fichier de données** existant n'a été réécrit.
2. **Type de fichier apparu en merge-on-read et impact sur les lectures :**
   - Un fichier de type **position delete** (`content = 1`) apparaît (`added-position-delete-files = 1`).
   - **Impact sur les lectures :** Les écritures sont très rapides, mais les lectures doivent **fusionner à la volée** les fichiers de données avec les fichiers de suppression (*delete files*), ce qui dégrade progressivement les performances de lecture jusqu'à la compaction (`rewrite_data_files`).
3. **Idempotence du `MERGE` :**
   - Si l'on rejoue le `MERGE` avec **exactement le même jeu de données `updates`**, la clause `WHEN MATCHED AND t.status <> s.status` devient fausse pour les lignes déjà passées à `SHIPPED` (elles ne sont plus modifiées), et les 500 lignes insérées matchent désormais sur `order_id` avec le même statut `PAID` (donc ne déclenchent ni `UPDATE` ni `INSERT`) : le `MERGE` est **idempotent**. *(Attention toutefois : si la vue contenait `uuid()` non matérialisé, sa réévaluation générerait de nouveaux `order_id` à chaque exécution.)*

### Étape 4 — Time travel, rollback et évolution
1. **Lecture des anciens fichiers Parquet après `RENAME COLUMN city TO delivery_city` :**
   - Iceberg identifie chaque colonne par un **identifiant numérique unique (`field-id`)** et non par son nom. Ici, `city` et `delivery_city` partagent le même `field-id: 4`. Iceberg mappe donc les anciennes données Parquet via cet identifiant sans réécrire les fichiers.
2. **Où sont écrites les nouvelles données après changement de partitionnement (`days` → `months`) :**
   - Les **nouvelles données** sont écrites dans des dossiers partitionnés au mois (`order_ts_month=YYYY-MM`). Les **anciennes données ne sont pas déplacées** : elles restent dans leurs dossiers `order_ts_day=YYYY-MM-DD`, et Iceberg gère les deux `partition-specs` (0 et 1) de façon transparente grâce au *partition evolution*.
3. **Pourquoi `DECIMAL(10,2)` → `DECIMAL(12,2)` est autorisé mais pas l'inverse :**
   - L'élargissement de précision (`10` → `12`) préserve toutes les valeurs existantes sans perte de données ni corruption de lecture sur les anciens fichiers Parquet. À l'inverse, réduire la précision pourrait provoquer des débordements (*overflow*) ou troncatures sur les valeurs déjà stockées.
