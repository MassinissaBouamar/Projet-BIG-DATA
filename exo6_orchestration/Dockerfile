# Exercice 6 : image Airflow capable de lancer les jobs Scala/Spark.
ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION

# Java (17 ou 21 selon la version de Debian) : execute les jars de l'exo 1
# et le job Spark de l'exo 2 (Spark 4.2 accepte Java 17 et 21).
USER root
# Le script Debian qui remplit le magasin de certificats Java a besoin de
# `which`, absent de cette image : sans lui il ne trouve pas Java, laisse le
# magasin vide et toute connexion HTTPS echoue ("trustAnchors"). On fournit
# un `which` minimal le temps de l'installation, puis on verifie le magasin.
RUN printf '#!/bin/sh\ncommand -v "$@"\n' > /usr/local/bin/which \
    && chmod +x /usr/local/bin/which \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        default-jre-headless ca-certificates-java \
    && rm -f /etc/ssl/certs/java/cacerts \
    && update-ca-certificates -f \
    && test -s /etc/ssl/certs/java/cacerts \
    && rm /usr/local/bin/which \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# boto3 (RustFS / S3) et psycopg2 (PostgreSQL) pour les taches Python,
# pytest pour les tests du DAG.
USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" boto3 psycopg2-binary pytest
