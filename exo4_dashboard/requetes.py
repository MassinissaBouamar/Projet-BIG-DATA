"""Requetes SQL du dashboard sur le Data Warehouse PostgreSQL (exercice 3).

Toutes les agregations sont faites par PostgreSQL : seules les lignes
resultats (quelques dizaines au plus) remontent dans pandas.
"""
import os
from datetime import date
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import URL

RACINE_PROJET = Path(__file__).resolve().parent.parent
load_dotenv(RACINE_PROJET / ".env")

STATUTS_QUALITE = ("VALIDE", "A_VERIFIER")

JOURS_SEMAINE = {
    1: "Lundi", 2: "Mardi", 3: "Mercredi", 4: "Jeudi",
    5: "Vendredi", 6: "Samedi", 7: "Dimanche",
}

# Le pourboire n'est enregistre que pour les paiements par carte.
CARTE = "f.payment_type = 1 AND f.fare_amount > 0"

# Courses retenues pour les distances et vitesses : le fichier NYC contient
# des distances aberrantes (milliers de miles) qui faussent les moyennes.
PLAUSIBLE = (
    "f.trip_distance BETWEEN 0.1 AND 100"
    " AND f.trip_duration_seconds BETWEEN 60 AND 14400"
    " AND f.trip_distance * 3600.0 / f.trip_duration_seconds <= 80"
)

# Jointures communes : zone et arrondissement de depart, pour les filtres.
FROM_BASE = """
FROM dw.fact_trip AS f
JOIN dw.dim_location AS lp ON lp.location_id = f.pickup_location_id
JOIN dw.dim_borough AS bp ON bp.borough_id = lp.borough_id
"""


def creer_engine():
    """Cree la connexion SQLAlchemy vers le Data Warehouse.

    Les parametres sont lus dans les variables d'environnement, ou dans le
    fichier ``.env`` a la racine du projet (le meme que docker compose).

    Returns
    -------
    sqlalchemy.engine.Engine
        Moteur de connexion PostgreSQL.

    """
    url = URL.create(
        "postgresql+psycopg",
        username=os.getenv("POSTGRES_USER", "nyc"),
        password=os.getenv("POSTGRES_PASSWORD", "nyc_dw"),
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB", "nyc_dw"),
    )
    return create_engine(url, pool_pre_ping=True)


def cle_date(jour):
    """Convertit une date en cle de ``dw.dim_date`` (format AAAAMMJJ).

    Parameters
    ----------
    jour : datetime.date
        Date a convertir.

    Returns
    -------
    int
        Cle de date, par exemple 20260115.

    """
    return jour.year * 10000 + jour.month * 100 + jour.day


def date_depuis_cle(cle):
    """Convertit une cle AAAAMMJJ de ``dw.dim_date`` en date.

    Parameters
    ----------
    cle : int or None
        Cle de date, par exemple 20260115.

    Returns
    -------
    datetime.date or None
        Date correspondante, ou None si la cle est absente.

    """
    if cle is None:
        return None
    return date(cle // 10000, cle // 100 % 100, cle % 100)


def construire_filtre(date_debut, date_fin, statuts, arrondissements):
    """Construit la clause WHERE commune a toutes les requetes.

    Parameters
    ----------
    date_debut : datetime.date
        Premier jour de prise en charge inclus.
    date_fin : datetime.date
        Dernier jour de prise en charge inclus.
    statuts : tuple of str
        Statuts qualite retenus (``VALIDE`` et/ou ``A_VERIFIER``).
    arrondissements : tuple of str
        Arrondissements de depart retenus ; vide pour tous.

    Returns
    -------
    tuple
        Clause SQL (str), parametres (dict) et noms des parametres
        a developper en liste (list of str).

    Raises
    ------
    ValueError
        Si la periode est inversee ou si un statut est inconnu.

    """
    if date_debut > date_fin:
        raise ValueError("La date de debut doit preceder la date de fin.")
    inconnus = set(statuts) - set(STATUTS_QUALITE)
    if inconnus:
        raise ValueError(f"Statuts qualite inconnus : {sorted(inconnus)}")

    clause = (
        "WHERE f.pickup_date_key BETWEEN :debut AND :fin\n"
        "  AND f.quality_status IN :statuts"
    )
    params = {
        "debut": cle_date(date_debut),
        "fin": cle_date(date_fin),
        "statuts": list(statuts),
    }
    listes = ["statuts"]
    if arrondissements:
        clause += "\n  AND bp.borough_name IN :arrondissements"
        params["arrondissements"] = list(arrondissements)
        listes.append("arrondissements")
    return clause, params, listes


def executer(engine, select, filtre, jointures="", suite=""):
    """Execute une requete d'agregation filtree et renvoie un DataFrame.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    select : str
        Partie SELECT de la requete.
    filtre : tuple
        Resultat de :func:`construire_filtre`.
    jointures : str
        Jointures supplementaires vers les dimensions. (Default value = "")
    suite : str
        GROUP BY, ORDER BY, LIMIT... (Default value = "")

    Returns
    -------
    pandas.DataFrame
        Resultat de la requete ; vide si aucun statut n'est retenu.

    """
    clause, params, listes = filtre
    if not params["statuts"]:
        return pd.DataFrame()
    select = select.replace("{P}", PLAUSIBLE)
    sql = f"{select}\n{FROM_BASE}{jointures}\n{clause}\n{suite}"
    requete = text(sql).bindparams(
        *[bindparam(nom, expanding=True) for nom in listes]
    )
    with engine.connect() as connexion:
        return pd.read_sql(requete, connexion, params=params)


def bornes_et_arrondissements(engine):
    """Renvoie la periode couverte par les faits et les arrondissements.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.

    Returns
    -------
    tuple
        Date min (datetime.date ou None), date max (datetime.date ou None)
        et liste des arrondissements (list of str).

    """
    with engine.connect() as connexion:
        # MIN/MAX sur la cle indexee : lecture de l'index seulement.
        cle_min, cle_max = connexion.execute(text(
            "SELECT MIN(pickup_date_key), MAX(pickup_date_key) "
            "FROM dw.fact_trip"
        )).one()
        noms = connexion.execute(text(
            "SELECT borough_name FROM dw.dim_borough ORDER BY borough_name"
        )).scalars().all()
    return date_depuis_cle(cle_min), date_depuis_cle(cle_max), list(noms)


def kpis(engine, filtre):
    """Indicateurs globaux de la periode filtree.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Une ligne : courses, chiffre d'affaires, panier moyen, distance,
        duree et taux de pourboire (paiements carte).

    """
    return executer(engine, """
SELECT COUNT(*) AS courses,
       SUM(f.total_amount) AS chiffre_affaires,
       AVG(f.total_amount) AS prix_moyen,
       AVG(f.trip_distance) FILTER (WHERE {P}) AS distance_moyenne,
       AVG(f.trip_duration_seconds) FILTER (WHERE {P}) / 60.0
         AS duree_moyenne_min,
       SUM(f.tip_amount) FILTER (WHERE {CARTE})
         / NULLIF(SUM(f.fare_amount) FILTER (WHERE {CARTE}), 0)
         AS taux_pourboire_carte""".replace("{CARTE}", CARTE), filtre)


def courses_par_jour(engine, filtre):
    """Nombre de courses et chiffre d'affaires par jour.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``jour``, ``courses``, ``chiffre_affaires``, ``week_end``.

    """
    return executer(engine, """
SELECT d.calendar_date AS jour, d.is_weekend AS week_end,
       COUNT(*) AS courses, SUM(f.total_amount) AS chiffre_affaires""", filtre,
                    jointures="""
JOIN dw.dim_date AS d ON d.date_key = f.pickup_date_key""",
                    suite="GROUP BY d.calendar_date, d.is_weekend "
                    "ORDER BY jour")


def heatmap_jour_heure(engine, filtre):
    """Nombre de courses par jour de la semaine et heure de depart.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``jour_semaine`` (1 = lundi), ``heure``, ``courses``.

    """
    return executer(engine, """
SELECT d.iso_weekday AS jour_semaine, f.pickup_hour AS heure,
       COUNT(*) AS courses""", filtre,
                    jointures="""
JOIN dw.dim_date AS d ON d.date_key = f.pickup_date_key""",
                    suite="GROUP BY d.iso_weekday, f.pickup_hour")


def par_heure(engine, filtre):
    """Volume, prix et vitesse moyenne par heure de depart.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Une ligne par heure avec la periode de la journee.

    """
    return executer(engine, """
SELECT h.hour_id AS heure, h.hour_label AS libelle,
       h.day_period AS periode, COUNT(*) AS courses,
       AVG(f.total_amount) AS prix_moyen,
       SUM(f.trip_distance) FILTER (WHERE {P})
         / NULLIF(SUM(f.trip_duration_seconds) FILTER (WHERE {P}) / 3600.0, 0)
         AS vitesse_mph""", filtre,
                    jointures="""
JOIN dw.dim_hour AS h ON h.hour_id = f.pickup_hour""",
                    suite="GROUP BY h.hour_id, h.hour_label, h.day_period "
                    "ORDER BY h.hour_id")


def par_arrondissement(engine, filtre):
    """Courses et prix moyen par arrondissement de depart.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``arrondissement``, ``courses``, ``prix_moyen``,
        ``distance_moyenne``.

    """
    return executer(engine, """
SELECT bp.borough_name AS arrondissement, COUNT(*) AS courses,
       AVG(f.total_amount) AS prix_moyen,
       AVG(f.trip_distance) FILTER (WHERE {P}) AS distance_moyenne""", filtre,
                    suite="GROUP BY bp.borough_name ORDER BY courses DESC")


def top_zones(engine, filtre, sens="depart", limite=10):
    """Zones les plus frequentes au depart ou a l'arrivee.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.
    sens : str
        ``depart`` ou ``arrivee``. (Default value = "depart")
    limite : int
        Nombre de zones renvoyees. (Default value = 10)

    Returns
    -------
    pandas.DataFrame
        Colonnes ``zone``, ``arrondissement``, ``courses``.

    """
    if sens not in ("depart", "arrivee"):
        raise ValueError("sens doit valoir 'depart' ou 'arrivee'.")
    jointures = ""
    if sens == "depart":
        zone, arrondissement = "lp.zone_name", "bp.borough_name"
    else:
        zone, arrondissement = "ld.zone_name", "bd.borough_name"
        jointures = """
JOIN dw.dim_location AS ld ON ld.location_id = f.dropoff_location_id
JOIN dw.dim_borough AS bd ON bd.borough_id = ld.borough_id"""
    select = f"""
SELECT {zone} AS zone, {arrondissement} AS arrondissement,
       COUNT(*) AS courses"""
    return executer(engine, select, filtre, jointures=jointures,
                    suite=f"GROUP BY {zone}, {arrondissement} "
                    f"ORDER BY courses DESC LIMIT {int(limite)}")


def top_trajets(engine, filtre, limite=10):
    """Couples zone de depart / zone d'arrivee les plus frequents.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.
    limite : int
        Nombre de trajets renvoyes. (Default value = 10)

    Returns
    -------
    pandas.DataFrame
        Colonnes ``depart``, ``arrivee``, ``courses``, ``prix_moyen``,
        ``distance_moyenne``.

    """
    return executer(engine, """
SELECT lp.zone_name AS depart, ld.zone_name AS arrivee, COUNT(*) AS courses,
       AVG(f.total_amount) AS prix_moyen,
       AVG(f.trip_distance) FILTER (WHERE {P}) AS distance_moyenne""", filtre,
                    jointures="""
JOIN dw.dim_location AS ld ON ld.location_id = f.dropoff_location_id""",
                    suite="GROUP BY lp.zone_name, ld.zone_name "
                    f"ORDER BY courses DESC LIMIT {int(limite)}")


def par_paiement(engine, filtre):
    """Repartition des courses et montants par moyen de paiement.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``paiement``, ``courses``, ``chiffre_affaires``,
        ``pourboire_moyen``.

    """
    return executer(engine, """
SELECT p.payment_label AS paiement, COUNT(*) AS courses,
       SUM(f.total_amount) AS chiffre_affaires,
       AVG(f.tip_amount) AS pourboire_moyen""", filtre,
                    jointures="""
JOIN dw.dim_payment AS p ON p.payment_type = f.payment_type""",
                    suite="GROUP BY p.payment_label ORDER BY courses DESC")


def par_tarif(engine, filtre):
    """Courses et prix moyen par code tarifaire (RatecodeID).

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``tarif``, ``courses``, ``prix_moyen``,
        ``distance_moyenne``.

    """
    return executer(engine, """
SELECT r.ratecode_label AS tarif, COUNT(*) AS courses,
       AVG(f.total_amount) AS prix_moyen,
       AVG(f.trip_distance) FILTER (WHERE {P}) AS distance_moyenne""", filtre,
                    jointures="""
JOIN dw.dim_ratecode AS r ON r.ratecode_id = f.ratecode_id""",
                    suite="GROUP BY r.ratecode_label ORDER BY courses DESC")


def distribution_prix(engine, filtre, pas=5, plafond=100):
    """Histogramme du montant paye, calcule par PostgreSQL.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.
    pas : int
        Largeur d'une classe en dollars. (Default value = 5)
    plafond : int
        Les montants au-dela sont regroupes dans une derniere classe.
        (Default value = 100)

    Returns
    -------
    pandas.DataFrame
        Colonnes ``classe`` (borne basse en $) et ``courses``.

    """
    pas, plafond = int(pas), int(plafond)
    return executer(engine, f"""
SELECT LEAST(GREATEST(FLOOR(f.total_amount / {pas}) * {pas}, 0),
             {plafond}) AS classe,
       COUNT(*) AS courses""", filtre, suite="GROUP BY 1 ORDER BY 1")


def qualite(engine, filtre):
    """Repartition des courses par statut qualite.

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``statut`` et ``courses``.

    """
    return executer(engine, """
SELECT f.quality_status AS statut, COUNT(*) AS courses""", filtre,
                    suite="GROUP BY f.quality_status ORDER BY courses DESC")


def alertes(engine, filtre):
    """Nombre de courses concernees par chaque alerte qualite.

    Une course peut porter plusieurs alertes, separees par `` | `` dans
    ``quality_alerts`` (voir QualityRules.scala, exercice 2).

    Parameters
    ----------
    engine : sqlalchemy.engine.Engine
        Connexion au Data Warehouse.
    filtre : tuple
        Resultat de :func:`construire_filtre`.

    Returns
    -------
    pandas.DataFrame
        Colonnes ``alerte`` et ``courses``.

    """
    return executer(engine, """
SELECT a.alerte, COUNT(*) AS courses""", filtre,
                    jointures="""
JOIN LATERAL unnest(string_to_array(f.quality_alerts, ' | ')) AS a(alerte)
  ON a.alerte <> ''""", suite="GROUP BY a.alerte ORDER BY courses DESC")
