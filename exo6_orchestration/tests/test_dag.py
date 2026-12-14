"""Tests du DAG d'orchestration (sans RustFS ni PostgreSQL)."""
from pathlib import Path

import pendulum
import pytest
from airflow.dag_processing.dagbag import DagBag

from nyc_integration import commande_java, mois_cible, nom_fichier

DOSSIER_DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    """Charge le DAG comme le fait le scheduler Airflow."""
    sac = DagBag(dag_folder=str(DOSSIER_DAGS))
    assert sac.import_errors == {}
    return sac.get_dag("nyc_integration_mensuelle")


def test_enchainement_des_taches(dag):
    """Les exercices 1, 2 et 3 sont enchaines dans le bon ordre."""
    attendu = {
        "choisir_mois": {"verifier_publication", "verifier_datalake",
                         "controle_qualite"},
        "verifier_publication": {"preparer_entrepot"},
        "preparer_entrepot": {"verifier_datalake"},
        "verifier_datalake": {"collecte", "pipeline_unifie"},
        "collecte": {"pipeline_unifie"},
        "pipeline_unifie": {"controle_qualite"},
        "controle_qualite": set(),
    }
    assert {t.task_id: set(t.downstream_task_ids) for t in dag.tasks} \
        == attendu


def test_pipeline_lance_meme_si_collecte_ignoree(dag):
    """Si le fichier est deja dans RustFS, la collecte est sautee."""
    regle = dag.get_task("pipeline_unifie").trigger_rule
    assert regle == "none_failed_min_one_success"


def test_un_seul_run_a_la_fois(dag):
    """La table de staging partagee interdit deux runs simultanes."""
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_mois_automatique_tient_compte_du_delai_de_publication():
    """Le run du 5 decembre traite octobre (publication NYC a M+2)."""
    run = pendulum.datetime(2026, 12, 5, 6, tz="Europe/Paris")
    assert mois_cible("", run) == "2026-10"
    assert mois_cible(None, pendulum.datetime(2027, 1, 5)) == "2026-11"


def test_mois_saisi_prioritaire_et_valide():
    """Un mois saisi est utilise tel quel s'il est bien forme."""
    assert mois_cible(" 2026-02 ", pendulum.now()) == "2026-02"
    for mauvais in ("2026-13", "2026-1", "fevrier"):
        with pytest.raises(ValueError):
            mois_cible(mauvais, pendulum.now())


def test_commande_java():
    """La commande verifie la presence du job avant de lancer Java."""
    lib = Path("/opt/projet/exo2_data_ingestion/target/job/lib")
    commande = commande_java(lib, "cytech.ingestion.UnifiedPipeline",
                             arguments="--month=2026-01")
    assert f'-cp "{lib}/*" cytech.ingestion.UnifiedPipeline' in commande
    assert "--month=2026-01" in commande
    assert "sbt packageJob dans /opt/projet/exo2_data_ingestion" in commande
    assert nom_fichier("2026-01") == "yellow_tripdata_2026-01.parquet"
