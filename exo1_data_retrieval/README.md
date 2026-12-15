# Exercice 1 — Collecte des données vers RustFS

Le programme télécharge le Parquet mensuel des taxis jaunes sur le site de NYC TLC
et l'envoie directement dans le bucket `nyc-raw` de RustFS (question 3 de l'énoncé),
sans passer par le disque local. Le fichier part par blocs (upload multipart), puis
l'objet déposé est relu entièrement et comparé à la source (taille et SHA-256).

## Fichiers

```text
exo1_data_retrieval/
├── build.sbt
└── src/
    ├── main/scala/cytech/retrieval/
    │   ├── Config.scala      # configuration lue dans les variables d'environnement
    │   ├── HttpSource.scala  # flux HTTP du fichier NYC
    │   ├── Retriever.scala   # upload multipart vers RustFS + vérification SHA-256
    │   └── Main.scala
    └── test/scala/cytech/retrieval/
        └── RetrieverSpec.scala  # 12 tests (S3 simulé avec Mockito)
```

## Lancement

Depuis la racine du dépôt. RustFS doit tourner et le bucket `nyc-raw` doit exister :
le programme ne le crée pas.

```bash
docker compose up -d --wait rustfs

# création du bucket, une seule fois
uv run --no-project --with boto3 python -c "import boto3; boto3.client('s3', endpoint_url='http://localhost:9000', aws_access_key_id='rustfsadmin', aws_secret_access_key='rustfsadmin', region_name='us-east-1').create_bucket(Bucket='nyc-raw')"

cd exo1_data_retrieval
sbt test                                  # 12 tests, sans RustFS
export AWS_ACCESS_KEY_ID=rustfsadmin      # identifiants du docker-compose
export AWS_SECRET_ACCESS_KEY=rustfsadmin
sbt run
```

Le bucket peut aussi se créer depuis la console RustFS : <http://localhost:9001>.

Résultat attendu :

```text
Transfert vers s3://nyc-raw/yellow_tripdata_2026-01.parquet ...
Upload vérifié : 64165080 octets ; SHA-256 : 8b3933fe6f0d7b6d8826613c0dd724edc680ff7c49e2bd4c7635c05102728637
```

Le programme refuse d'écraser un objet qui existe déjà : pour relancer, supprimer
l'objet dans RustFS ou choisir une autre clé avec `S3_KEY`.

## Configuration

| Variable | Défaut |
|---|---|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | obligatoires |
| `SOURCE_URL` | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet` |
| `S3_ENDPOINT` | `http://localhost:9000` |
| `S3_BUCKET` | `nyc-raw` |
| `S3_KEY` | nom du fichier de `SOURCE_URL` |
| `S3_REGION` | `us-east-1` |

Pour un autre mois, on change seulement `SOURCE_URL` (par exemple
`.../yellow_tripdata_2026-02.parquet`). C'est ce que fait le DAG Airflow de l'exercice 6.
