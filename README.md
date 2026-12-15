# Projet BIG DATA — Data Engineering pour l'intelligence artificielle

Projet de groupe réalisé dans le cadre du cours **Data Engineering pour l'intelligence artificielle** à CY Tech.

Pipeline complet sur les données **NYC TLC Yellow Taxi** : collecte dans un Data Lake, contrôle qualité, alimentation d'un Data Warehouse, visualisation, prédiction du prix d'une course et orchestration mensuelle.

📄 **Rapport : [docs/rapport.md](docs/rapport.md)**

## Architecture

```text
NYC TLC — fichiers Parquet mensuels
             |
             v   Exo 1 (Scala)
       RustFS / S3 (Data Lake)
             |
             v   Exo 2 : un seul job Scala / Spark
        QualityRules
             |
        +----+-----------------------+
        |                            |
        v Branche 1                  v Branche 2
 Parquet nettoyé                Transformations
 + quarantaine (RustFS)         -> PostgreSQL (Exo 3, flocon)
        |                            |
        v Exo 5                      v Exo 4
 Modèle ML (Python)             Dashboard Streamlit

 Exo 6 : DAG Airflow mensuel (collecte -> entrepôt -> pipeline -> contrôle)
```

## Avancement

| Exercice | Description | État |
|---|---|---|
| 1 | Collecte directe NYC → RustFS (Scala, SHA-256, tests) | ✅ Terminé |
| 2 | Job Spark unique à deux branches (Parquet + PostgreSQL, idempotent) | ✅ Terminé |
| 3 | Data Warehouse PostgreSQL en flocon (`creation.sql`, `insertion.sql`) | ✅ Terminé |
| 4 | Dashboard Streamlit connecté à PostgreSQL | ✅ Terminé |
| 5 | Prédiction du prix (forêt aléatoire, RMSE 7,68) + front Streamlit | ✅ Terminé |
| 6 (optionnel) | Orchestration mensuelle avec Airflow | ✅ Terminé |

## Organisation du dépôt

```text
.
├── docker-compose.yml           # RustFS, PostgreSQL, cluster Spark, Airflow
├── docs/                        # Rapport et captures d'écran
├── exo1_data_retrieval/         # Collecte HTTP -> S3 (Scala)
├── exo2_data_ingestion/         # Pipeline Spark à deux branches (Scala)
├── exo3_sql_olap/               # Schéma SQL du Data Warehouse
├── exo4_dashboard/              # Dashboard Streamlit
├── exo5_ml_prediction_service/  # Modèle ML, API FastAPI et front Streamlit
└── exo6_orchestration/          # DAG Airflow
```

## Prérequis

- Docker Desktop (avec WSL 2 sous Windows) ;
- Java 17 ou 21 (sbt est téléchargé automatiquement par `sbtw.ps1`) ;
- [uv](https://docs.astral.sh/uv/) pour les exercices Python ;
- **Sous Windows uniquement** : `winutils.exe` et `hadoop.dll` (Hadoop 3.4) dans `%HADOOP_HOME%\bin`, sinon Spark ne peut pas écrire de fichiers.

## Démarrage rapide (PowerShell)

Depuis la racine du dépôt :

```powershell
# 1. Infrastructure
docker compose up -d rustfs postgres

# 2. Data Warehouse (exo 3)
docker compose exec -T postgres psql -U nyc -d nyc_dw -v ON_ERROR_STOP=1 -f /sql/creation.sql
docker compose exec -T postgres psql -U nyc -d nyc_dw -v ON_ERROR_STOP=1 -f /sql/insertion.sql
docker compose exec -T postgres psql -U nyc -d nyc_dw -v ON_ERROR_STOP=1 -f /sql/import_zones.sql
```

3. Déposer `yellow_tripdata_2026-01.parquet` dans le bucket `nyc-raw` (console RustFS : <http://localhost:9001>), ou lancer l'exercice 1.

```powershell
# 4. Pipeline Spark (exo 2)
cd exo2_data_ingestion
$env:AWS_ACCESS_KEY_ID="rustfsadmin"
$env:AWS_SECRET_ACCESS_KEY="rustfsadmin"
$env:PG_PASSWORD="nyc_dw"
powershell -ExecutionPolicy Bypass -File .\sbtw.ps1 "runMain cytech.ingestion.UnifiedPipeline"
cd ..

# 5. Dashboard (exo 4) -> http://localhost:8501
cd exo4_dashboard
uv sync
uv run streamlit run app.py
```

Pour le modèle ML et Airflow, voir les README de `exo5_ml_prediction_service/` et `exo6_orchestration/`.

> Les identifiants ci-dessus sont ceux de **développement local** définis dans `docker-compose.yml`. Ne jamais committer de vrais secrets ni de fichiers `.parquet`.

## Résultats — janvier 2026

| Indicateur | Courses |
|---|---:|
| Lignes brutes | 3 724 889 |
| `VALIDE` | 2 552 515 |
| `A_VERIFIER` | 1 172 373 |
| `REJETE` (quarantaine) | 1 |
| Chargées dans `dw.fact_trip` | 3 724 888 |

## Sources

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Dictionnaire de données Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
