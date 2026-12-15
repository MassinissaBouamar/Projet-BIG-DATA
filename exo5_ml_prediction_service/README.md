# Exercice 5 : prédiction du prix d'une course

On entraîne un modèle de machine learning qui prédit le prix payé (`total_amount`) d'une course de taxi jaune à New York.

Les données viennent du parquet nettoyé par l'exercice 2 (branche 1), stocké dans RustFS :
`s3://nyc-raw/processed/yellow_2026_01/`

## Fichiers

```text
exo5_ml_prediction_service/
├── preparation.py      # chargement depuis RustFS, features et nettoyage
├── train.py            # entraînement et évaluation (RMSE)
├── predict.py          # prédiction avec le modèle sauvegardé
├── api.py              # API FastAPI : GET /predict renvoie le prix
├── zones.py            # nom de zone -> LocationID (taxi_zone_lookup.csv)
├── app.py              # front-end Streamlit
└── tests/
    ├── test_donnees.py # tests sur les données d'entraînement et d'inférence
    ├── test_zones.py   # recherche des zones
    └── test_api.py     # tests de l'API (faux modèle, pas besoin de modele.joblib)
```

## Prérequis

- uv
- RustFS lancé : `docker compose up -d rustfs` depuis la racine du projet
- Les exercices 1 et 2 exécutés, pour avoir le parquet nettoyé dans RustFS

## Lancement

Depuis le dossier `exo5_ml_prediction_service` :

```bash
uv sync
uv run python train.py      # entraîne le modèle et crée modele.joblib
uv run python predict.py    # prédit le prix de deux courses d'exemple
uv run streamlit run app.py --server.port 8502  # front-end sur http://localhost:8502
```

Le fichier `modele.joblib` (environ 70 Mo) n'est pas versionné, il faut lancer `train.py` avant `predict.py`, `api.py` ou `app.py`.

## API

```bash
uv run uvicorn api:app --port 8000
```

```bash
curl "http://localhost:8000/predict?depart=Midtown%20Center&arrivee=JFK%20Airport&distance=17.5&duree=50&date=2026-01-15T08:30:00"
```

```json
{"prix": 92.75, "devise": "USD",
 "depart": {"id": 161, "zone": "Midtown Center", "arrondissement": "Manhattan"},
 "arrivee": {"id": 132, "zone": "JFK Airport", "arrondissement": "Queens"},
 "distance_miles": 17.5, "duree_min": 50.0, "date_depart": "2026-01-15T08:30"}
```

| Paramètre | Obligatoire | Valeurs |
|---|---|---|
| `depart`, `arrivee` | oui | nom de zone de `taxi_zone_lookup.csv` (sans tenir compte des majuscules) ou numéro 1 à 265 |
| `distance` | oui | miles, entre 0 (exclu) et 100 |
| `duree` | oui | minutes, entre 1 et 180 |
| `date` | non | date et heure de départ (`2026-01-15T08:30:00`), maintenant par défaut |

Les bornes de distance et de durée sont celles du nettoyage avant l'entraînement : le modèle n'a jamais vu de courses en dehors.

| Code | Cas |
|---|---|
| 200 | prix estimé |
| 400 | nom de zone ambigu (ex. `Corona` = zones 56 et 57) : donner le numéro |
| 404 | zone inconnue |
| 422 | paramètre manquant ou hors bornes |
| 503 | `modele.joblib` absent : lancer `train.py` |

`GET /health` indique si le modèle est chargé. La documentation interactive est sur http://localhost:8000/docs.

## Tests et qualité du code

```bash
uv run pytest                # 29 tests
uv run flake8 preparation.py train.py predict.py api.py zones.py app.py tests/
```

La documentation des fonctions a été générée avec `pyment` au format NumpyDoc.

## Modèle

Features utilisées : distance, durée de la course, zone de départ, zone d'arrivée, heure et jour de la semaine.
Les colonnes de montant (`fare_amount`, `tip_amount`, ...) ne sont pas utilisées car elles font partie du prix à prédire.

Nettoyage : on garde les courses avec un montant entre 0 et 300 $, une distance entre 0 et 100 miles et une durée entre 1 et 180 minutes (3 504 809 courses sur 3 724 888).
L'entraînement est fait sur un échantillon de 400 000 courses (80 % train, 20 % test).

| Modèle | RMSE |
|---|---|
| Régression linéaire | 9.98 |
| Forêt aléatoire | 7.68 |

On garde la forêt aléatoire.
