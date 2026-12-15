# Exercice 3 : Data Warehouse NYC Yellow Taxi (PostgreSQL)

## Objectif

Un modèle décisionnel en flocon pour les courses de taxi chargées par la
branche 2 de l'exercice 2. `dw.fact_trip` contient les mesures d'une course,
les dimensions donnent les libellés pour les analyses. Le flocon vient de la
géographie : `dim_location` pointe vers `dim_borough` et `dim_service_zone`.

Grain : une course brute donne une ligne de fait. Le fichier NYC n'a pas
d'identifiant de course, `trip_id` est donc une clé technique générée par
PostgreSQL.

Valeurs manquantes : `dim_vendor`, `dim_ratecode` et `dim_payment` ont un membre
`-1`, et `dim_location` une zone `0`, pour charger quand même les courses dont un
code est absent ou inconnu. Les dates et heures se rattachent à `dim_date` et
`dim_hour`.

## Fichiers

- `creation.sql` : schémas `dw` et `staging`, dimensions, table de faits, clés et index.
- `insertion.sql` : données de référence (codes officiels, dates 2020-2035, heures, valeurs inconnues).
- `import_zones.sql` : chargement de `taxi_zone_lookup.csv` (référentiel officiel NYC TLC, déjà dans le dossier) dans les dimensions géographiques.
- `verification.sql` : contrôles après création.
- `verification_unifie.sql` : contrôles après le chargement de l'exercice 2.
- `.env.example` : exemple de configuration locale. Sans `.env`, le `docker-compose.yml` prend ses valeurs par défaut.

Les scripts peuvent être relancés sans rien casser (`IF NOT EXISTS`, `ON CONFLICT`).

## Lancement

Depuis la racine du dépôt. Ce dossier est monté dans le conteneur sous `/sql`.

```bash
docker compose up -d --wait postgres   # attend que PostgreSQL soit prêt
for f in creation insertion import_zones verification; do
  docker compose exec -T postgres psql -U nyc -d nyc_dw -v ON_ERROR_STOP=1 -f /sql/$f.sql
done
```

On obtient 266 zones (les 265 du référentiel plus la zone `0`) et 5 844 dates.
`dw.fact_trip` reste vide jusqu'au lancement de l'exercice 2. Ensuite :

```bash
docker compose exec -T postgres psql -U nyc -d nyc_dw -f /sql/verification_unifie.sql
```

## Exemples de requêtes

```sql
-- Courses et montant total par type de paiement
SELECT p.payment_label, COUNT(*) AS nb_courses, SUM(f.total_amount) AS total_usd
FROM dw.fact_trip AS f
JOIN dw.dim_payment AS p ON p.payment_type = f.payment_type
GROUP BY p.payment_label
ORDER BY nb_courses DESC;

-- Zones de départ et arrondissements les plus fréquents
SELECT b.borough_name, l.zone_name, COUNT(*) AS nb_courses
FROM dw.fact_trip AS f
JOIN dw.dim_location AS l ON l.location_id = f.pickup_location_id
JOIN dw.dim_borough AS b ON b.borough_id = l.borough_id
GROUP BY b.borough_name, l.zone_name
ORDER BY nb_courses DESC LIMIT 10;
```

## Choix de conception

Ils sont justifiés dans le rapport (`docs/rapport.md`, partie 4) :

- flocon pour normaliser les zones et leurs regroupements ;
- montants négatifs conservés pour les litiges et les remboursements ;
- `quality_status` pour garder les courses `A_VERIFIER` sans les confondre avec les courses valides ;
- calendrier et heures en dimensions pour les analyses OLAP ;
- clés sentinelles pour les codes manquants ;
- dates TLC gardées en heure locale de New York, sans conversion en UTC.

Sources : [dictionnaire NYC TLC Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
et [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
