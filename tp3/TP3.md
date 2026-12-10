# TP 3 · Couche Gold testée avec dbt, DuckDB et Soda

## 1. Résultats d'exécution et expérience incrémentale

* **Construction initiale (`fct_orders`, 400 000 lignes) :** `0,94 s`
* **Exécution incrémentale après ajout de 500 commandes récentes (`add_orders.py`) :** `0,50 s` (seule la fenêtre des 3 derniers jours a été retraitée ; total : `400 500` lignes)
* **Reconstruction complète (`dbt build --full-refresh -s fct_orders`) :** `1,06 s` (réécriture intégrale des `400 500` lignes)
* **`dbt build` complet (6 modèles, 1 seed, 13 tests) :** `20/20 PASS` en `3,90 s` – `4,71 s`
* **`dbt source freshness` (`silver.orders`) :** `PASS` (`0,08 s`)

*(Insérer ici la capture d'écran du graphe de lineage depuis `dbt docs serve --port 8081`.)*

---

## 2. Contrôles Soda Core (`soda scan`) — 9/9 PASSED

* `fct_orders`: `row_count > 0`, `Schema Check`, `duplicate_count(order_id) = 0`, `missing_count(customer_id) = 0`, `invalid_count(status) = 0`, `avg(amount) between 50 and 700`, `freshness(ordered_at) < 2d` — **7/7 PASSED**
* `mart_ca_journalier`: `row_count > 0`, `min(chiffre_affaires) >= 0` — **2/2 PASSED**

---

## 3. Simulation d'erreur (doublons sur `order_id`)

En réutilisant 500 `order_id` existants dans `orders.parquet` puis en lançant `dbt build --full-refresh` :
* Le modèle `fct_orders` se construit, puis le test **`unique_fct_orders_order_id` échoue (`FAIL 500`)**.
* Le modèle en aval **`mart_ca_journalier`** ainsi que ses 2 tests (`not_null_mart_ca_journalier_order_date`, `not_null_mart_ca_journalier_segment`) sont automatiquement **ignorés (`SKIP`)**, empêchant la propagation des doublons vers le mart métier.

---

## 4. Réponses aux questions

1. **Grain de chacune des tables de faits :**
   * **`fct_orders`** : **une ligne par commande (`order_id`)**.
   * **`mart_ca_journalier`** : **une ligne par couple `(order_date, segment)`**, agrégeant le nombre de commandes, le chiffre d'affaires (hors annulées) et le panier moyen.

2. **Commande qui passe de `PAID` à `CANCELLED` 10 jours après sa création :**
   * **Non**, le modèle incrémental actuel ne la mettra pas à jour car il filtre sur `o.ordered_at > (select max(ordered_at) from {{ this }}) - interval 3 day`.
   * **Correction :** Exposer `_ingested_at` dans `stg_orders.sql` et `fct_orders.sql`, et filtrer de manière incrémentale sur `o._ingested_at > (select max(_ingested_at) from {{ this }}) - interval 1 day` (avec `unique_key = 'order_id'`).

3. **Pourquoi les modèles de staging sont des vues et les marts des tables :**
   * **Staging en vues :** Transformations légères sans duplication de stockage, reflétant toujours la donnée Silver la plus fraîche.
   * **Marts en tables :** Jointures et agrégations coûteuses précalculées pour offrir des temps de réponse rapides aux outils BI et à Soda.

4. **Différence entre un test dbt et un contrôle Soda + exemple adapté à chacun :**
   * **Test dbt** : exécuté au moment du build dans le DAG (bloquant pour l'aval), vérifie l'intégrité structurelle/référentielle et les règles SQL (*ex. `relationships` sur `customer_id`*).
   * **Contrôle Soda** : contrôle d'observabilité en production (SodaCL), indépendant du build, orienté métriques statistiques, fraîcheur et dérive (*ex. `avg(amount) between 50 and 700` et `freshness(ordered_at) < 2d`*).

5. **Implémentation d'une SCD de type 2 sur le segment client (snapshot dbt) :**
   Snapshot `snapshots/snap_customers.sql` avec `unique_key='customer_id'`, `strategy='check'`, `check_cols=['segment']` sur `{{ ref('stg_customers') }}` (génère automatiquement `dbt_valid_from` et `dbt_valid_to`).
