import numpy as np
import pytest
from fastapi.testclient import TestClient

import api
from preparation import FEATURES


class FauxModele:
    """Remplace la foret aleatoire : renvoie toujours 42 $ et garde X."""

    def predict(self, X):
        self.X = X
        return np.array([42.0] * len(X))


@pytest.fixture
def client(monkeypatch):
    # pas besoin du vrai modele (70 Mo) : on le remplace par FauxModele
    monkeypatch.setattr(api, "CHEMIN_MODELE", "/inexistant/modele.joblib")
    # le with lance le demarrage (chargement des zones)
    with TestClient(api.app) as client:
        api.app.state.modele = FauxModele()
        yield client


PARAMS = {"depart": "JFK Airport", "arrivee": "Midtown Center",
          "distance": 17.5, "duree": 50, "date": "2026-01-15T08:30:00"}


def test_health(client):
    reponse = client.get("/health")
    assert reponse.status_code == 200
    assert reponse.json() == {"status": "ok", "modele_charge": True}


def test_predict_ok(client):
    reponse = client.get("/predict", params=PARAMS)
    assert reponse.status_code == 200
    corps = reponse.json()
    assert corps["prix"] == 42.0
    assert corps["depart"]["id"] == 132
    assert corps["arrivee"]["id"] == 161
    assert corps["date_depart"] == "2026-01-15T08:30"


def test_predict_envoie_les_bonnes_features(client):
    client.get("/predict", params=PARAMS)
    X = api.app.state.modele.X
    assert list(X.columns) == FEATURES
    ligne = X.iloc[0]
    assert ligne["trip_distance"] == 17.5
    assert ligne["duree_min"] == 50
    assert ligne["PULocationID"] == 132
    assert ligne["DOLocationID"] == 161
    assert ligne["heure"] == 8
    # le 15 janvier 2026 est un jeudi
    assert ligne["jour_semaine"] == 3


def test_predict_avec_numeros_de_zone(client):
    params = dict(PARAMS, depart="132", arrivee="161")
    assert client.get("/predict", params=params).status_code == 200


def test_predict_sans_date(client):
    params = {k: v for k, v in PARAMS.items() if k != "date"}
    assert client.get("/predict", params=params).status_code == 200


def test_zone_inconnue_404(client):
    reponse = client.get("/predict", params=dict(PARAMS, depart="Paris"))
    assert reponse.status_code == 404
    assert "depart" in reponse.json()["detail"]


def test_zone_ambigue_400(client):
    reponse = client.get("/predict", params=dict(PARAMS, arrivee="Corona"))
    assert reponse.status_code == 400


@pytest.mark.parametrize("champ, valeur", [
    ("distance", 0), ("distance", -3), ("distance", 150),
    ("duree", 0.5), ("duree", 300), ("distance", "abc"),
])
def test_valeurs_hors_bornes_422(client, champ, valeur):
    reponse = client.get("/predict", params=dict(PARAMS, **{champ: valeur}))
    assert reponse.status_code == 422


def test_parametre_manquant_422(client):
    params = {k: v for k, v in PARAMS.items() if k != "distance"}
    assert client.get("/predict", params=params).status_code == 422


def test_sans_modele_503(client):
    api.app.state.modele = None
    reponse = client.get("/predict", params=PARAMS)
    assert reponse.status_code == 503
    assert client.get("/health").json()["modele_charge"] is False
