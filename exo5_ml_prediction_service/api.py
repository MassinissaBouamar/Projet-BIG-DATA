"""API de prediction du prix d'une course de taxi jaune (exercice 5).

Lancement : ``uv run uvicorn api:app --port 8000``
Exemple :
http://localhost:8000/predict?depart=JFK%20Airport&arrivee=161&distance=17&duree=50
Documentation interactive : http://localhost:8000/docs
"""
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path

import joblib
import pandas as pd
from fastapi import FastAPI, HTTPException, Query, Request

from predict import predire
from zones import ZoneAmbigue, ZoneIntrouvable, charger_zones, trouver_zone

CHEMIN_MODELE = os.getenv(
    "MODELE_PATH", str(Path(__file__).resolve().parent / "modele.joblib")
)


@asynccontextmanager
async def demarrage(app):
    """Charge le modele et les zones une seule fois, au lancement.

    Parameters
    ----------
    app : fastapi.FastAPI
        L'application.

    Yields
    ------
    None
        L'API tourne pendant ce temps.

    """
    app.state.zones = charger_zones()
    # si train.py n'a pas encore ete lance, l'API demarre quand meme et
    # /predict repond 503 avec un message clair
    if Path(CHEMIN_MODELE).exists():
        app.state.modele = joblib.load(CHEMIN_MODELE)
    else:
        app.state.modele = None
    yield


app = FastAPI(
    title="NYC Taxi - prix d'une course",
    description="Predit le prix paye (total_amount) d'une course de taxi "
                "jaune a New York, avec le modele entraine par train.py.",
    version="1.0.0",
    lifespan=demarrage,
)


def lire_zone(request, texte, role):
    """Convertit le nom ou le numero d'une zone en identifiant.

    Parameters
    ----------
    request : fastapi.Request
        La requete, pour acceder aux zones chargees.
    texte : str
        Le nom ou le numero de la zone.
    role : str
        "depart" ou "arrivee", pour le message d'erreur.

    Returns
    -------
    dict
        L'identifiant, le nom et l'arrondissement de la zone.

    Raises
    ------
    fastapi.HTTPException
        404 si la zone n'existe pas, 400 si le nom est ambigu.

    """
    try:
        return trouver_zone(request.app.state.zones, texte)
    except ZoneIntrouvable as erreur:
        raise HTTPException(404, f"{role} : {erreur}")
    except ZoneAmbigue as erreur:
        raise HTTPException(400, f"{role} : {erreur}")


@app.get("/health")
def health(request: Request):
    """Indique si l'API est prete a predire.

    Parameters
    ----------
    request : fastapi.Request
        La requete.

    Returns
    -------
    dict
        "ok" et si le modele est charge.

    """
    return {"status": "ok",
            "modele_charge": request.app.state.modele is not None}


@app.get("/predict")
def predict(
    request: Request,
    depart: str = Query(..., description="Zone de depart, nom ou numero",
                        examples=["JFK Airport"]),
    arrivee: str = Query(..., description="Zone d'arrivee, nom ou numero",
                         examples=["Midtown Center"]),
    distance: float = Query(..., gt=0, le=100,
                            description="Distance en miles"),
    duree: float = Query(..., ge=1, le=180, description="Duree en minutes"),
    date: datetime = Query(None,
                           description="Date et heure de depart, "
                                       "maintenant par defaut",
                           examples=["2026-01-15T08:30:00"]),
):
    """Predit le prix d'une course.

    Les bornes de distance et de duree sont celles du nettoyage fait
    avant l'entrainement (preparation.nettoyer) : en dehors, le modele
    n'a jamais vu de courses.

    Parameters
    ----------
    request : fastapi.Request
        La requete.
    depart : str
        Zone de depart.
    arrivee : str
        Zone d'arrivee.
    distance : float
        Distance en miles.
    duree : float
        Duree en minutes.
    date : datetime.datetime
        Date et heure de depart.

    Returns
    -------
    dict
        Le prix estime en dollars et le detail de la course.

    Raises
    ------
    fastapi.HTTPException
        503 si le modele n'a pas ete entraine.

    """
    modele = request.app.state.modele
    if modele is None:
        raise HTTPException(
            503, "Modele absent : lancer d'abord uv run python train.py")

    zone_depart = lire_zone(request, depart, "depart")
    zone_arrivee = lire_zone(request, arrivee, "arrivee")
    debut = date or datetime.now()

    course = pd.DataFrame({
        "tpep_pickup_datetime": [debut],
        "tpep_dropoff_datetime": [debut + timedelta(minutes=duree)],
        "trip_distance": [distance],
        "PULocationID": [zone_depart["id"]],
        "DOLocationID": [zone_arrivee["id"]],
    })
    prix = float(predire(modele, course)[0])

    return {
        "prix": round(prix, 2),
        "devise": "USD",
        "depart": zone_depart,
        "arrivee": zone_arrivee,
        "distance_miles": distance,
        "duree_min": duree,
        "date_depart": debut.isoformat(timespec="minutes"),
    }
