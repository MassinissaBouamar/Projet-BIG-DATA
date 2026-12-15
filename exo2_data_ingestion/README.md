# Exercice 2 : nettoyage et ingestion multi-branche

Un seul job Spark (`UnifiedPipeline`) lit le Parquet brut des taxis jaunes de
New York dans RustFS, vérifie d'abord son schéma, puis le contrat qualité, et
alimente les deux branches avec le même résultat :

```text
s3a://nyc-raw/yellow_tripdata_2026-01.parquet   (brut, jamais modifié)
        │
        ▼
TripSchema.conform  ──► Dataset[TripRecord]   (contrat de schéma, typé)
        │
        ▼
QualityRules.classify ──► statut_qualite / motifs_rejet / alertes_qualite
        │
        ├── branche 1 ──► s3a://nyc-raw/processed/yellow_2026_01/   (VALIDE + A_VERIFIER, pour le ML)
        │                 s3a://nyc-raw/quarantine/yellow_2026_01/  (REJETE, avec motifs)
        │
        └── branche 2 ──► FactTransform.toFacts ──► staging JDBC ──► dw.fact_trip
                          (transaction SQL unique, modèle en flocon de l'exercice 3)
```

## Organisation du code

```text
exo2_data_ingestion/
├── build.sbt
└── src/
    ├── main/scala/cytech/ingestion/
    │   ├── TripSchema.scala       # case class TripRecord + contrat de schéma (DataFrame -> Dataset)
    │   ├── QualityRules.scala     # contrat qualité : 33 règles déclaratives
    │   ├── FactTransform.scala    # branche 2 : course -> colonnes de dw.fact_trip (fonction pure)
    │   └── UnifiedPipeline.scala  # orchestration : lecture RustFS, branches 1 et 2, contrôles de comptage
    └── test/scala/cytech/ingestion/
        ├── SparkTestSession.scala # SparkSession locale + course de référence
        ├── TripSchemaSpec.scala   # 9 tests du contrat de schéma
        ├── QualityRulesSpec.scala # 38 tests : chaque règle, ses cas limites et la priorité des statuts
        ├── FactTransformSpec.scala # 9 tests : clés, membres « inconnu », colonnes de dw.fact_trip
        └── UnifiedPipelineSpec.scala # 4 tests : choix du mois (--month, PIPELINE_MONTH)
```

### Choix de conception

- `TripRecord` décrit les 20 colonnes du dictionnaire TLC, toutes en `Option` :
  le code ne manipule jamais `null`. `TripSchema.conform` vérifie les colonnes
  obligatoires, convertit les types (anciens fichiers en `double`, `airport_fee`
  en minuscules) et renvoie un `Dataset[TripRecord]`. Un fichier mal formé est
  donc refusé dès la lecture.
- Chaque règle est une valeur `Rule(code, bloquante, description, condition)`.
  Les conditions sont des expressions Spark SQL, que Catalyst optimise. Ajouter
  une règle, c'est ajouter une ligne.
- On ne remplit et on ne supprime aucune valeur (pas de `na.fill` ni de
  `na.drop`). La donnée publiée par la TLC reste telle quelle et l'anomalie est
  tracée. Côté Data Warehouse, un code inconnu pointe vers le membre `-1` de sa
  dimension et une zone inconnue vers la zone `0` (voir `FactTransform`).
- `TripSchema.conform`, `QualityRules.classify` et `FactTransform.toFacts` ne
  lisent ni RustFS ni PostgreSQL : on les teste sur des courses fabriquées.

## Contrat qualité

Une course est `REJETE` dès qu'une règle bloquante est enfreinte, et part en
quarantaine. Sinon elle est `A_VERIFIER` si au moins une alerte est levée,
`VALIDE` sinon. On garde les courses `A_VERIFIER` parce que certaines anomalies
ont un sens métier (remboursements, litiges, courses annulées). Quand une course
a plusieurs codes, ils sont séparés par ` | `.

Référence : [dictionnaire NYC TLC Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
et `exo3_sql_olap/taxi_zone_lookup.csv`.

### Règles bloquantes (quarantaine)

| Code | Condition | Justification |
|---|---|---|
| `DATE_DEPART_MANQUANTE` | `tpep_pickup_datetime` absent | Course non datable : ni dimension date ni durée |
| `DATE_ARRIVEE_MANQUANTE` | `tpep_dropoff_datetime` absent | Durée incalculable |
| `DATES_INCOHERENTES` | dépose antérieure à la prise en charge | Durée négative, physiquement impossible |
| `DISTANCE_MANQUANTE` | `trip_distance` absent | Mesure principale de la course |
| `DISTANCE_NEGATIVE` | `trip_distance < 0` | Valeur impossible |
| `MONTANT_MANQUANT` | `total_amount` absent | Variable cible du modèle ML et mesure du DW |

### Alertes (course conservée, statut `A_VERIFIER`)

| Code | Condition |
|---|---|
| `DISTANCE_NULLE` | `trip_distance = 0` |
| `MONTANT_NEGATIF` | `total_amount < 0` (remboursement, litige) |
| `PASSAGERS_MANQUANTS` / `PASSAGERS_ZERO` / `PASSAGERS_NEGATIFS` | `passenger_count` absent / `= 0` / `< 0` |
| `PASSAGERS_EXCESSIFS` | `passenger_count > 6` |
| `FOURNISSEUR_MANQUANT` / `FOURNISSEUR_INVALIDE` | `VendorID` absent / hors 1, 2, 6, 7 |
| `TARIF_MANQUANT` / `TARIF_INVALIDE` | `RatecodeID` absent / hors 1–6 et 99 |
| `TARIF_NON_RENSEIGNE` | `RatecodeID = 99` (« Null/unknown » dans le dictionnaire) |
| `FLAG_MANQUANT` / `FLAG_INVALIDE` | `store_and_fwd_flag` absent / différent de `Y`, `N` |
| `PAIEMENT_MANQUANT` / `PAIEMENT_INVALIDE` | `payment_type` absent / hors 0–6 |
| `ZONE_DEPART_INVALIDE` / `ZONE_ARRIVEE_INVALIDE` | zone absente ou `<= 0` |
| `ZONE_HORS_REFERENTIEL` | zone `> 265`, absente de `taxi_zone_lookup.csv` |
| `ZONE_INCONNUE` | zone `264` (« Unknown » dans le référentiel) |
| `COMPOSANTE_NEGATIVE` | au moins une des 9 composantes tarifaires `< 0` (`fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee`) |
| `MTA_TAX_HORS_BAREME` | \|`mta_tax`\| différent de 0 et 0,50 $ |
| `SURCHARGE_HORS_BAREME` | \|`improvement_surcharge`\| différent de 0, 0,30 et 1 $ |
| `TARIF_NUL_MONTANT_POSITIF` | `fare_amount = 0` et `total_amount > 0` |
| `POURBOIRE_ESPECES` | paiement en espèces (`2`) avec `tip_amount > 0` : le dictionnaire précise que les pourboires en espèces ne sont pas enregistrés |
| `DUREE_NULLE` | prise en charge et dépose à la même seconde |
| `DUREE_EXCESSIVE` | course de plus de 24 h |
| `DISTANCE_EXCESSIVE` | `trip_distance > 200` miles |

Les barèmes `mta_tax` et `improvement_surcharge` sont comparés en valeur
absolue : une course annulée porte les mêmes montants au signe près, et elle est
déjà signalée par `COMPOSANTE_NEGATIVE`, inutile de la signaler deux fois.
Les colonnes `congestion_surcharge`, `Airport_fee` et `cbd_congestion_fee` sont
facultatives, parce qu'elles n'existent pas dans les fichiers plus anciens que
ces frais (la `cbd_congestion_fee` date de janvier 2025).

### Ce qu'on ne contrôle pas, exprès

- La somme des composantes face à `total_amount` : sur janvier 2026, environ
  1,43 million de courses ont un écart, souvent les mêmes valeurs (+2,50 $ ou
  −3,25 $), que le dictionnaire TLC n'explique pas. Une règle là-dessus
  signalerait plus d'un tiers des courses sans repérer de vraie erreur, donc on
  ne l'a pas mise. L'écart est expliqué dans le rapport.
- Le mois de la course : quelques courses de fin décembre sont dans le fichier
  de janvier (c'est la TLC qui les publie ainsi). Elles restent valides et sont
  datées correctement dans la dimension date.

## Lancement

Depuis la racine du dépôt. Le Parquet brut doit être dans RustFS (exercice 1)
et le schéma SQL doit exister (exercice 3).

```bash
cd exo2_data_ingestion
sbt test                                   # 60 tests, sans RustFS ni PostgreSQL

export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin
export PG_PASSWORD=nyc_dw                  # identifiants du docker-compose

sbt "runMain cytech.ingestion.UnifiedPipeline --dry-run"   # lit et contrôle, n'écrit rien
sbt run                                                     # branches 1 et 2, environ 8 min
```

Variables facultatives : `S3_ENDPOINT` (`http://localhost:9000`), `S3_BUCKET`
(`nyc-raw`), `PG_JDBC_URL` (`jdbc:postgresql://localhost:5432/nyc_dw`),
`PG_USER` (`nyc`), `SPARK_MASTER` (`local[2]`).

Messages attendus sur janvier 2026 :

```text
=== SOURCE BRUTE : 3724889 COURSES ===
=== CONSERVEES : 3724888 ; REJETEES : 1 ===
=== BRANCHE 1 OK : 3724888 + 1 ===
Lignes en staging : 3724888
=== CHARGEMENT COMMIT : 3724888 COURSES ===
=== PIPELINE UNIFIE TERMINE ===
```

Puis la vérification côté SQL, depuis la racine :

```bash
docker compose exec -T postgres psql -U nyc -d nyc_dw -f /sql/verification_unifie.sql
```

### Autre mois

Par défaut le job traite janvier 2026. Pour un autre mois, le Parquet
`yellow_tripdata_AAAA-MM.parquet` doit être à la racine du bucket :

```bash
sbt "runMain cytech.ingestion.UnifiedPipeline --month=2026-02"
```

Les sorties deviennent `processed/yellow_2026_02` et `quarantine/yellow_2026_02`.
Les courses qui ne rentrent pas dans le Data Warehouse (date hors calendrier SQL,
durée négative, montant non représentable) partent en quarantaine avec le motif
`HORS_CONTRAT_DW` au lieu de bloquer le mois. Le DAG Airflow de l'exercice 6
lance le job de cette façon chaque mois.

### Relancer un mois

La transaction SQL supprime puis réinsère seulement les lignes du fichier traité :
relancer le job ne crée pas de doublons. `trip_id` et `ingested_at` sont en
revanche régénérés. `staging.fact_trip_load` est une table de travail partagée,
d'où le verrou PostgreSQL qui empêche deux lancements en même temps.

RustFS et PostgreSQL ne sont pas dans une même transaction : si la branche 2
échoue, PostgreSQL garde l'ancien lot alors que les Parquet de la branche 1 ont
peut-être déjà été remplacés. Relancer le job réaligne les deux.

## Résultats sur janvier 2026

Exécution complète du 14/12/2026 (`local[2]`, 5 min 20 s ; refaite le 15/12 sur
une installation neuve avec les mêmes chiffres) :

| Mesure | Courses |
|---|---:|
| Lues dans le Parquet brut | 3 724 889 |
| `VALIDE` | 2 390 535 |
| `A_VERIFIER` | 1 334 353 |
| `REJETE` (quarantaine, motif `DATES_INCOHERENTES`) | 1 |
| Écrites dans `processed/` et chargées dans `dw.fact_trip` | 3 724 888 |

Alertes levées (une course peut en porter plusieurs) :

| Alerte | Courses |
|---|---:|
| `PASSAGERS_MANQUANTS`, `TARIF_MANQUANT`, `FLAG_MANQUANT` (mêmes lignes) | 1 088 058 |
| `DISTANCE_NULLE` | 125 738 |
| `TARIF_NON_RENSEIGNE` | 110 863 |
| `DUREE_NULLE` | 45 069 |
| `COMPOSANTE_NEGATIVE` | 40 049 |
| `MONTANT_NEGATIF` | 39 984 |
| `PASSAGERS_ZERO` | 14 787 |
| `ZONE_INCONNUE` | 8 615 |
| `TARIF_NUL_MONTANT_POSITIF` | 1 157 |
| `DISTANCE_EXCESSIVE` | 115 |
| `DUREE_EXCESSIVE` | 35 |
| `POURBOIRE_ESPECES` | 24 |
| `PASSAGERS_EXCESSIFS` | 7 |
| `MTA_TAX_HORS_BAREME` | 6 |

Les autres règles ne se déclenchent pas sur ce mois. Ces comptages ont été
recoupés avec une requête DuckDB indépendante sur le même fichier brut
(mêmes valeurs, dont 1 334 353 courses `A_VERIFIER`).

Le contrat complet passe 161 980 courses de `VALIDE` à `A_VERIFIER` par rapport
à la première version (contrôles des composantes tarifaires, durées, zone 264).
Les mesures chargées dans `dw.fact_trip` (montants, durées, clés) sont
identiques à celles de la première version : seules `quality_status` et
`quality_alerts` changent.

## Contrôles d'intégrité

Le job vérifie à chaque exécution, et s'arrête sinon :

```text
lignes brutes          = conservées + rejetées
relecture processed/   = conservées      relecture quarantine/ = rejetées
lignes en staging      = lignes chargeables
lignes dans fact_trip  = lignes chargeables   (avant COMMIT)
```

## Références

- Jeux de données : <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>
- Dictionnaire NYC Yellow Taxi : <https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf>
