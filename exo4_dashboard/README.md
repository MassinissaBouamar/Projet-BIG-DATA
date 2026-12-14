# Exercice 4 — Tableau de bord (Streamlit)

Dashboard Streamlit connecté au Data Warehouse PostgreSQL de l'exercice 3 (`nyc_dw`, schéma `dw`).
Toutes les agrégations sont faites en SQL par PostgreSQL : seuls les résultats (quelques dizaines de lignes) remontent dans Python, ce qui garde le dashboard rapide sur les ~3,5 M de courses de janvier 2026.

## Fichiers

```text
exo4_dashboard/
├── app.py                # interface Streamlit (filtres, KPI, graphiques)
├── requetes.py           # connexion PostgreSQL et requêtes SQL d'agrégation
├── tests/
│   └── test_requetes.py  # tests des filtres SQL (sans base)
├── .streamlit/config.toml
└── pyproject.toml        # projet uv
```

## Contenu du dashboard

- **Filtres** (barre latérale) : période de prise en charge, statut qualité (`VALIDE` / `A_VERIFIER`), arrondissement de départ.
- **KPI** : nombre de courses, chiffre d'affaires, prix moyen, distance moyenne, durée moyenne, taux de pourboire (paiements carte).
- **Évolution temporelle** : courses par jour (semaine / week-end), carte de chaleur jour × heure, prix moyen et vitesse moyenne par heure.
- **Géographie** : courses par arrondissement, prix vs distance par arrondissement, top 10 des zones de départ et d'arrivée, trajets les plus fréquents.
- **Paiements et tarifs** : répartition des moyens de paiement, pourboire moyen, prix moyen par code tarifaire, distribution du montant payé.
- **Qualité des données** : part `VALIDE` / `A_VERIFIER` et nombre de courses par alerte (issues de `QualityRules.scala`).

Les requêtes s'appuient sur le modèle en flocon : `fact_trip` → `dim_date`, `dim_hour`, `dim_payment`, `dim_ratecode`, `dim_location` → `dim_borough`.

## Prérequis

- [uv](https://docs.astral.sh/uv/)
- PostgreSQL lancé et rempli :
  1. `.env` à la racine du projet (copie de `exo3_sql_olap/.env.example`) ;
  2. `docker compose up -d postgres` ;
  3. scripts de l'exercice 3 (`creation.sql`, `insertion.sql`, `import_zones.sql`) ;
  4. `UnifiedPipeline` (exercice 2) pour charger `dw.fact_trip`.

La connexion lit `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` dans le `.env` à la racine (le même que docker compose). `POSTGRES_HOST` (défaut `localhost`) et `POSTGRES_PORT` (défaut `5432`) sont optionnels.

## Lancement

Depuis `exo4_dashboard` :

```bash
uv sync
uv run streamlit run app.py
```

Le dashboard s'ouvre sur <http://localhost:8501>. Les résultats sont mis en cache 10 minutes ; le bouton **Rafraîchir les données** vide le cache après une nouvelle ingestion.

## Tests et qualité du code

```bash
uv run pytest
uv run flake8 app.py requetes.py tests/
```

Les fonctions sont documentées au format NumpyDoc. Les valeurs des filtres sont toujours passées en paramètres SQL (jamais concaténées dans la requête).

## Dépannage

- **`permission denied` sur `/var/run/docker.sock`** : l'utilisateur n'est pas dans le groupe `docker`. Préfixer les commandes par `sudo` ou lancer `sudo usermod -aG docker $USER` puis se reconnecter.
- **Streamlit demande un e-mail au premier lancement** : laisser vide et appuyer sur Entrée.
- **Les chiffres ne bougent pas après une nouvelle ingestion** : les requêtes sont en cache 10 minutes, cliquer sur **Rafraîchir les données**.
- **`Connexion a PostgreSQL impossible`** : vérifier que le conteneur tourne (`docker compose ps`) et que le mot de passe du `.env` à la racine est celui utilisé à la création de la base.
