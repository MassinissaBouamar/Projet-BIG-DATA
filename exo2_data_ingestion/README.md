# Exercice 2 — Nettoyage et ingestion multibranche

Un seul job Spark (`UnifiedPipeline`) lit le Parquet brut des taxis jaunes de
New York dans **RustFS**, applique le **contrat de schéma** puis le **contrat
qualité**, et alimente deux branches à partir du même résultat :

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
        └── FactTransformSpec.scala # 9 tests : clés, membres « inconnu », colonnes de dw.fact_trip
```

### Choix de conception

- **Dataset typé** : `TripRecord` décrit les 20 colonnes du dictionnaire TLC avec
  des `Option` (aucune valeur `null` manipulée dans le code). `TripSchema.conform`
  vérifie les colonnes obligatoires, convertit les types (anciens fichiers en
  `double`, `airport_fee` en minuscules) et renvoie un `Dataset[TripRecord]` :
  un fichier mal formé est refusé dès la lecture (« parse, don't validate »).
- **Règles déclaratives** : chaque règle est une valeur `Rule(code, bloquante,
  description, condition)`. Les conditions sont des expressions Spark SQL,
  optimisées par Catalyst ; ajouter une règle revient à ajouter une ligne.
- **Aucune imputation** : on ne remplit ni ne supprime aucune valeur (`na.fill`
  et `na.drop` ne sont pas utilisés). La donnée publiée par la TLC est conservée
  telle quelle et l'anomalie est tracée. Côté Data Warehouse, les codes inconnus
  pointent vers le membre `-1` des dimensions et les zones inconnues vers la
  zone `0` (voir `FactTransform`).
- **Fonctions pures testables** : `TripSchema.conform`, `QualityRules.classify`
  et `FactTransform.toFacts` ne lisent ni RustFS ni PostgreSQL ; elles sont
  testées sur des courses synthétiques.

## Contrat qualité

Une course est **REJETEE** si au moins une règle bloquante est enfreinte ; elle
part en quarantaine. Sinon, elle est **A_VERIFIER** si au moins une alerte est
levée, **VALIDE** dans le cas contraire. Les courses `A_VERIFIER` sont
conservées : certaines anomalies ont un sens métier (remboursements, litiges,
courses annulées). Plusieurs codes sont séparés par ` | `.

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

Les barèmes `mta_tax` et `improvement_surcharge` sont comparés **en valeur
absolue** : une course annulée porte les mêmes montants, au signe près, et ne
doit pas être signalée deux fois (elle l'est déjà par `COMPOSANTE_NEGATIVE`).
Les colonnes `congestion_surcharge`, `Airport_fee` et `cbd_congestion_fee` sont
facultatives : elles n'existent pas dans les fichiers antérieurs à
l'introduction de ces frais (la `cbd_congestion_fee` date de janvier 2025).

### Non contrôlé volontairement

- **Somme des composantes = `total_amount`** : sur janvier 2026, environ
  1,43 million de courses présentent un écart entre `total_amount` et la somme
  des 9 composantes, avec des valeurs récurrentes (+2,50 $ ou −3,25 $) que le
  dictionnaire TLC n'explique pas. Une règle sur cet écart signalerait plus
  d'un tiers des courses sans distinguer d'erreur réelle : elle n'est donc pas
  retenue, et l'écart est documenté dans le rapport.
- **Mois de la course** : quelques courses de fin décembre figurent dans le
  fichier de janvier (publication TLC) ; elles restent valides et sont datées
  correctement dans la dimension date.

## Lancement (Linux / macOS)

Prérequis : JDK 17, sbt, Docker. Depuis la racine du dépôt :

```bash
docker compose up -d rustfs postgres
# le Parquet brut doit être présent : voir exo1_data_retrieval
# le schéma SQL doit exister : voir exo3_sql_olap
cd exo2_data_ingestion
sbt test                                   # 56 tests, sans RustFS ni PostgreSQL

export AWS_ACCESS_KEY_ID=rustfsadmin       # identifiants du docker-compose local
export AWS_SECRET_ACCESS_KEY=rustfsadmin
read -rsp "Mot de passe PostgreSQL : " PG_PASSWORD; export PG_PASSWORD

sbt "runMain cytech.ingestion.UnifiedPipeline --dry-run"   # lit et contrôle, n'écrit rien
sbt run                                                     # branches 1 et 2
```

Sous Windows, remplacer `export VAR=valeur` par `$env:VAR="valeur"` et
`sbt` par `.\sbtw.ps1`. Variables facultatives : `S3_ENDPOINT`
(`http://localhost:9000`), `S3_BUCKET` (`nyc-raw`), `PG_JDBC_URL`
(`jdbc:postgresql://localhost:5432/nyc_dw`), `PG_USER` (`nyc`).
Le détail des branches, de l'idempotence et des vérifications SQL est dans
[`README_PIPELINE_UNIFIE.md`](README_PIPELINE_UNIFIE.md).

## Résultats — janvier 2026

Exécution complète du 14/12/2026 (`local[2]`, 5 min 20 s) :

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
