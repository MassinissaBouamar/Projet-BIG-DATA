"""Exercice 6 : orchestration mensuelle de l'integration de donnees NYC Taxi.

Le DAG automatise la partie integration du projet (exercices 1, 2 et 3) :

1. ``choisir_mois`` : mois a traiter (parametre ``mois``, sinon le mois
   publie il y a ``DELAI_PUBLICATION`` mois, delai de publication NYC TLC).
2. ``verifier_publication`` : le fichier du mois existe-t-il sur le site
   NYC ? Sinon, le run est ignore (skip) au lieu d'echouer.
3. ``preparer_entrepot`` : scripts SQL de l'exercice 3 (idempotents).
4. ``verifier_datalake`` : le fichier brut est-il deja dans RustFS ?
5. ``collecte`` (exercice 1) : telechargement direct vers RustFS.
6. ``pipeline_unifie`` (exercice 2) : branche 1 (Parquet nettoye dans
   RustFS) et branche 2 (chargement du Data Warehouse PostgreSQL).
7. ``controle_qualite`` : comptages du lot charge, publies en XCom.
"""
import os
import re
import urllib.error
import urllib.request
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowSkipException

URL_SOURCE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{mois}.parquet"
)
DELAI_PUBLICATION = 2
FORMAT_MOIS = re.compile(r"^20\d{2}-(0[1-9]|1[0-2])$")

PROJET = Path(os.environ.get("PROJET_DIR", "/opt/projet"))
LIB_EXO1 = PROJET / "exo1_data_retrieval" / "target" / "job" / "lib"
LIB_EXO2 = PROJET / "exo2_data_ingestion" / "target" / "job" / "lib"
DOSSIER_SQL = PROJET / "exo3_sql_olap"
SCRIPTS_SQL = ("creation.sql", "insertion.sql", "import_zones.sql")

# Options Java deja utilisees par `sbt run` (build.sbt de l'exercice 2).
OPTIONS_JAVA_SPARK = (
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED "
    "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
)
MOIS_XCOM = "{{ ti.xcom_pull(task_ids='choisir_mois') }}"
URL_XCOM = "{{ ti.xcom_pull(task_ids='verifier_publication') }}"


def mois_cible(mois_demande, reference, delai=DELAI_PUBLICATION):
    """Determine le mois a traiter.

    Parameters
    ----------
    mois_demande : str or None
        Mois saisi au declenchement (AAAA-MM) ; vide pour le calcul auto.
    reference : datetime.datetime
        Date du run planifie.
    delai : int
        Nombre de mois entre un mois et sa publication par NYC TLC.
        (Default value = DELAI_PUBLICATION)

    Returns
    -------
    str
        Mois au format AAAA-MM.

    Raises
    ------
    ValueError
        Si le mois demande n'est pas au format AAAA-MM.

    """
    mois = (mois_demande or "").strip()
    if not mois:
        mois = pendulum.instance(reference).subtract(months=delai)
        mois = mois.format("YYYY-MM")
    if not FORMAT_MOIS.match(mois):
        raise ValueError(f"Mois invalide : {mois!r} (format AAAA-MM).")
    return mois


def nom_fichier(mois):
    """Nom du fichier NYC d'un mois, aussi utilise comme cle RustFS.

    Parameters
    ----------
    mois : str
        Mois au format AAAA-MM.

    Returns
    -------
    str
        Par exemple ``yellow_tripdata_2026-01.parquet``.

    """
    return f"yellow_tripdata_{mois}.parquet"


def connexion_entrepot():
    """Ouvre une connexion psycopg2 vers le Data Warehouse.

    Returns
    -------
    psycopg2.extensions.connection
        Connexion en autocommit (les scripts gerent leurs transactions).

    """
    import psycopg2

    connexion = psycopg2.connect(
        host=os.environ.get("PG_HOST", "postgres"),
        port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("PG_DB", "nyc_dw"),
        user=os.environ.get("PG_USER", "nyc"),
        password=os.environ["PG_PASSWORD"],
    )
    connexion.autocommit = True
    return connexion


def commande_java(lib, classe, arguments="", options=""):
    """Construit la commande bash qui lance un job empaquete par sbt.

    Parameters
    ----------
    lib : pathlib.Path
        Dossier ``target/job/lib`` produit par ``sbt packageJob``.
    classe : str
        Classe principale Scala.
    arguments : str
        Arguments du programme. (Default value = "")
    options : str
        Options de la JVM. (Default value = "")

    Returns
    -------
    str
        Commande bash ; echoue avec un message clair si le job
        n'a pas ete empaquete.

    """
    return (
        f'if [ ! -d "{lib}" ]; then '
        f'echo "Job absent : lancer sbt packageJob dans {lib.parents[2]}"; '
        "exit 1; fi; "
        f'exec java {options} -cp "{lib}/*" {classe} {arguments}'
    )


@dag(
    dag_id="nyc_integration_mensuelle",
    description="Integration mensuelle NYC Yellow Taxi : RustFS -> Spark "
                "-> PostgreSQL",
    schedule="0 6 5 * *",  # le 5 de chaque mois a 6 h
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,  # le pipeline utilise une table de staging partagee
    default_args={
        "owner": "cytech",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    params={
        "mois": Param(
            None,
            type=["null", "string"],
            pattern=r"^20\d{2}-(0[1-9]|1[0-2])$",
            title="Mois a traiter (AAAA-MM)",
            description="Laisser vide pour le dernier mois publie "
                        f"(mois du run - {DELAI_PUBLICATION}).",
        ),
    },
    tags=["cytech", "exo6", "integration"],
    doc_md=__doc__,
)
def nyc_integration_mensuelle():
    """Definit l'enchainement des taches de l'integration mensuelle."""

    @task
    def choisir_mois(**context):
        """Mois a traiter, a partir du parametre ou de la date du run.

        Parameters
        ----------
        **context : dict
            Contexte Airflow du run.

        Returns
        -------
        str
            Mois au format AAAA-MM (partage en XCom).

        """
        reference = (
            context.get("data_interval_end")
            or context.get("logical_date")
            or pendulum.now("UTC")
        )
        mois = mois_cible(context["params"].get("mois"), reference)
        print(f"Mois traite : {mois}")
        return mois

    @task
    def verifier_publication(mois):
        """Verifie que NYC TLC a publie le fichier du mois.

        Parameters
        ----------
        mois : str
            Mois au format AAAA-MM.

        Returns
        -------
        str
            URL du fichier source.

        Raises
        ------
        AirflowSkipException
            Si le fichier n'est pas (encore) publie : le run est ignore.

        """
        url = URL_SOURCE.format(mois=mois)
        requete = urllib.request.Request(url, method="HEAD")
        try:
            with urllib.request.urlopen(requete, timeout=30) as reponse:
                taille = int(reponse.headers.get("Content-Length", 0))
        except urllib.error.HTTPError as erreur:
            if erreur.code in (403, 404):
                raise AirflowSkipException(
                    f"{nom_fichier(mois)} n'est pas encore publie par NYC."
                ) from erreur
            raise
        print(f"Source disponible : {url} ({taille / 1e6:.1f} Mo)")
        return url

    @task
    def preparer_entrepot():
        """Execute les scripts SQL de l'exercice 3 (idempotents).

        Returns
        -------
        dict
            Nombre de lignes des dimensions principales.

        """
        connexion = connexion_entrepot()
        try:
            with connexion.cursor() as curseur:
                for script in SCRIPTS_SQL:
                    print(f"Execution de {script}")
                    curseur.execute((DOSSIER_SQL / script).read_text())
                curseur.execute(
                    "SELECT (SELECT COUNT(*) FROM dw.dim_location), "
                    "(SELECT COUNT(*) FROM dw.dim_date)"
                )
                zones, dates = curseur.fetchone()
        finally:
            connexion.close()
        print(f"Dimensions pretes : {zones} zones, {dates} dates")
        return {"zones": zones, "dates": dates}

    @task.branch
    def verifier_datalake(mois):
        """Cree le bucket si besoin et choisit la tache suivante.

        Parameters
        ----------
        mois : str
            Mois au format AAAA-MM.

        Returns
        -------
        str
            ``collecte`` si le fichier brut manque dans RustFS, sinon
            ``pipeline_unifie`` (l'exercice 1 refuse d'ecraser un objet).

        """
        import boto3
        from botocore.exceptions import ClientError

        bucket = os.environ.get("S3_BUCKET", "nyc-raw")
        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ.get("S3_ENDPOINT", "http://rustfs:9000"),
            aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            region_name="us-east-1",
        )
        try:
            s3.head_bucket(Bucket=bucket)
        except ClientError:
            print(f"Creation du bucket {bucket}")
            s3.create_bucket(Bucket=bucket)
        try:
            s3.head_object(Bucket=bucket, Key=nom_fichier(mois))
        except ClientError:
            print(f"{nom_fichier(mois)} absent du Data Lake : collecte")
            return "collecte"
        print(f"{nom_fichier(mois)} deja dans le Data Lake")
        return "pipeline_unifie"

    collecte = BashOperator(
        task_id="collecte",
        bash_command=commande_java(
            LIB_EXO1, "cytech.retrieval.Main",
            options="-Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8",
        ),
        env={
            "SOURCE_URL": URL_XCOM,
            "S3_KEY": "yellow_tripdata_" + MOIS_XCOM + ".parquet",
        },
        append_env=True,
        retries=2,
        doc_md="Exercice 1 : telechargement du Parquet du mois vers RustFS.",
    )

    pipeline = BashOperator(
        task_id="pipeline_unifie",
        bash_command=commande_java(
            LIB_EXO2, "cytech.ingestion.UnifiedPipeline",
            arguments="--month=" + MOIS_XCOM,
            options=OPTIONS_JAVA_SPARK,
        ),
        trigger_rule="none_failed_min_one_success",
        retries=0,
        execution_timeout=timedelta(hours=2),
        doc_md="Exercice 2 : job Spark unique a deux branches "
               "(Parquet RustFS + Data Warehouse PostgreSQL).",
    )

    @task
    def controle_qualite(mois):
        """Compte les courses chargees pour le mois, par statut qualite.

        Parameters
        ----------
        mois : str
            Mois au format AAAA-MM.

        Returns
        -------
        dict
            Metriques du lot (visibles dans l'onglet XCom d'Airflow).

        Raises
        ------
        ValueError
            Si aucune course n'a ete chargee pour ce mois.

        """
        connexion = connexion_entrepot()
        try:
            with connexion.cursor() as curseur:
                curseur.execute(
                    "SELECT quality_status, COUNT(*), "
                    "ROUND(AVG(total_amount), 2) "
                    "FROM dw.fact_trip WHERE source_file = %s "
                    "GROUP BY quality_status ORDER BY quality_status",
                    (nom_fichier(mois),),
                )
                lignes = curseur.fetchall()
        finally:
            connexion.close()
        metriques = {statut: int(nb) for statut, nb, _ in lignes}
        metriques["total"] = sum(metriques.values())
        for statut, nb, prix in lignes:
            print(f"{statut:<11} {nb:>10} courses, prix moyen {prix} $")
        if metriques["total"] == 0:
            raise ValueError(f"Aucune course chargee pour {mois}.")
        return metriques

    mois = choisir_mois()
    url = verifier_publication(mois)
    entrepot = preparer_entrepot()
    branche = verifier_datalake(mois)
    controle = controle_qualite(mois)

    url >> entrepot >> branche
    branche >> [collecte, pipeline]
    collecte >> pipeline >> controle


nyc_integration_mensuelle()
