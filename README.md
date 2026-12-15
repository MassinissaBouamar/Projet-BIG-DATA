# Projet Big Data : Data Engineering pour l'intelligence artificielle

Projet de groupe du cours Data Engineering pour l'intelligence artificielle, à CY Tech.

On construit un pipeline complet sur les données NYC TLC Yellow Taxi : collecte dans un Data Lake, contrôle qualité, chargement d'un Data Warehouse, visualisation, prédiction du prix d'une course et orchestration mensuelle.

Le rapport est dans [docs/rapport.md](docs/rapport.md).

## Architecture

```text
NYC TLC, fichiers Parquet mensuels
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
 Modèle ML + API FastAPI        Dashboard Streamlit

 Exo 6 : DAG Airflow mensuel (collecte -> entrepôt -> pipeline -> contrôle)
```

## Contenu

| Exercice | Ce qui est fait | Tests |
|---|---|---:|
| 1 | Collecte directe NYC → RustFS, vérifiée par SHA-256 | 12 |
| 2 | Job Spark unique à deux branches (Parquet + PostgreSQL), Dataset typé, contrat qualité de 33 règles | 60 |
| 3 | Data Warehouse PostgreSQL en flocon (`creation.sql`, `insertion.sql`, `import_zones.sql`) | scripts de vérification SQL |
| 4 | Dashboard Streamlit branché sur PostgreSQL | 5 |
| 5 | Prédiction du prix (forêt aléatoire, RMSE 7,68), API FastAPI et front Streamlit | 29 |
| 6 (optionnel) | Orchestration mensuelle avec Airflow | 6 |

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

Docker et Docker Compose, Java 17, sbt, [uv](https://docs.astral.sh/uv/).

## Lancer tout le projet

Depuis la racine du dépôt. Les identifiants sont ceux de développement définis
dans `docker-compose.yml`.

```bash
# 1. Infrastructure (--wait attend que PostgreSQL accepte les connexions)
docker compose up -d --wait rustfs postgres

# 2. Data Warehouse (exo 3)
for f in creation insertion import_zones; do
  docker compose exec -T postgres psql -U nyc -d nyc_dw -v ON_ERROR_STOP=1 -f /sql/$f.sql
done

# 3. Collecte vers RustFS (exo 1) : bucket nyc-raw, puis téléchargement
uv run --no-project --with boto3 python -c "import boto3; boto3.client('s3', endpoint_url='http://localhost:9000', aws_access_key_id='rustfsadmin', aws_secret_access_key='rustfsadmin', region_name='us-east-1').create_bucket(Bucket='nyc-raw')"
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin PG_PASSWORD=nyc_dw
(cd exo1_data_retrieval && sbt test run)

# 4. Job Spark à deux branches (exo 2), environ 8 min
(cd exo2_data_ingestion && sbt test run)
docker compose exec -T postgres psql -U nyc -d nyc_dw -f /sql/verification_unifie.sql

# 5. Dashboard (exo 4) -> http://localhost:8501
(cd exo4_dashboard && uv sync && uv run pytest && uv run streamlit run app.py)
```

Pour le Machine Learning (exo 5), dans un autre terminal :

```bash
cd exo5_ml_prediction_service
uv sync && uv run pytest
uv run python train.py                          # crée modele.joblib, affiche le RMSE
uv run python predict.py                        # prix de deux courses d'exemple
# puis, chacun dans son terminal :
uv run uvicorn api:app --port 8000              # API -> http://localhost:8000/docs
uv run streamlit run app.py --server.port 8502  # front -> http://localhost:8502
```

L'orchestration Airflow (exo 6) est décrite dans `exo6_orchestration/README.md`
(interface sur <http://localhost:8088>).

Ne jamais committer de vrais secrets ni de fichiers `.parquet`.

## Résultats — janvier 2026

| Indicateur | Courses |
|---|---:|
| Lignes brutes | 3 724 889 |
| `VALIDE` | 2 390 535 |
| `A_VERIFIER` | 1 334 353 |
| `REJETE` (quarantaine) | 1 |
| Chargées dans `dw.fact_trip` | 3 724 888 |

## Sources

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Dictionnaire de données Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
