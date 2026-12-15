# Rapport : projet Data Engineering pour l'Intelligence Artificielle

CY Tech, données NYC Yellow Taxi de janvier 2026

Membres du groupe : Massinisa Bouammar, Yu Xinyu, Matthieu Brault, Evan Allouch, Charf-Eddine Chakroun, Jalis Klingler

Dépôt GitHub : <https://github.com/MassinissaBouamar/Projet-BIG-DATA>

---

## 1. Objectif et architecture

Le but est de monter une architecture Big Data « type CAC 40 » sur les courses des taxis jaunes de New York (NYC TLC). On collecte les fichiers bruts dans un Data Lake, on les contrôle, on les charge dans un Data Warehouse pensé pour l'analyse, on les visualise, et on entraîne un modèle qui prédit le prix d'une course.

```text
NYC TLC (fichiers Parquet mensuels)
            |
            v   Exo 1 : collecte Scala (HTTP -> S3)
   RustFS  (Data Lake)   s3://nyc-raw/yellow_tripdata_2026-01.parquet
            |
            v   Exo 2 : un seul job Scala / Spark
      QualityRules (validation)
            |
     +------+--------------------------+
     |                                 |
     v Branche 1                       v Branche 2
 Parquet nettoyé + quarantaine     Transformation en mémoire
 dans RustFS                       -> PostgreSQL (Data Warehouse, Exo 3)
     |                                 |
     v Exo 5                           v Exo 4
 Modèle ML (Python) + API          Dashboard Streamlit

 Exo 6 : Airflow orchestre chaque mois Exo 1 -> Exo 3 -> Exo 2 -> contrôle
```

Toute l'infrastructure (RustFS, PostgreSQL 17, cluster Spark, Airflow) est dans le `docker-compose.yml` et tourne en local.

---

## 2. Exercice 1 : collecte des données

Code : `exo1_data_retrieval/`, en Scala.

Le programme télécharge le Parquet du mois sur le site de NYC TLC et l'envoie directement dans le bucket `nyc-raw` de RustFS par l'API S3 (SDK AWS), sans l'écrire sur le disque local. C'est la question 3 de l'exercice ; les questions 1 et 2 (téléchargement dans `data/raw` puis upload à la main) nous ont servi d'étape intermédiaire.

- L'upload se fait en plusieurs blocs (multipart). À la fin, l'objet est relu en entier et comparé à la source : même taille, même empreinte SHA-256.
- Le programme refuse d'écraser un objet déjà présent. Un fichier brut du Data Lake ne doit pas bouger.
- URL source, bucket, clé et identifiants sont lus dans des variables d'environnement, il n'y a aucun secret dans le code.
- 12 tests unitaires (`RetrieverSpec.scala`, S3 simulé avec Mockito) couvrent le transfert et les cas d'erreur.

Pourquoi un Data Lake ? À ce stade on ne sait pas encore ce que les données vont rapporter. On les garde donc telles quelles, pour pas cher, dans un stockage objet compatible S3, sans leur imposer de schéma.

---

## 3. Exercice 2 : nettoyage et ingestion multi-branche

Code : `exo2_data_ingestion/`, en Scala 2.13 avec Spark 4.2. `UnifiedPipeline.scala` est un seul job Spark : il lit le Parquet brut une fois et alimente les deux branches.

### 3.1 Contrat qualité (`QualityRules.scala`)

Les règles viennent du dictionnaire de données officiel de NYC TLC. Chaque course reçoit un statut :

| Statut | Signification | Exemples de règles |
|---|---|---|
| `REJETE` | Donnée inexploitable, mise en quarantaine | date de départ ou d'arrivée manquante, arrivée avant le départ, distance négative ou manquante, montant manquant |
| `A_VERIFIER` | Donnée conservée mais suspecte (alertes listées) | distance nulle, montant négatif (remboursement, litige), fournisseur, code tarifaire ou moyen de paiement hors référentiel, nombre de passagers ≤ 0 ou > 6, zone invalide ou inconnue (264), composante tarifaire négative ou hors barème, durée nulle ou > 24 h, distance > 200 miles |
| `VALIDE` | Aucune anomalie | — |

Il y a 33 règles en tout, 6 bloquantes et 27 alertes. Elles sont détaillées une par une, avec leur justification, dans `exo2_data_ingestion/README.md`.

Avant de valider quoi que ce soit, le job convertit le DataFrame brut en `Dataset[TripRecord]`. `TripRecord` est une case class qui reprend les 20 colonnes du dictionnaire TLC, toutes en `Option` puisque la TLC publie des valeurs manquantes partout. Si une colonne obligatoire manque, le job s'arrête dès la lecture au lieu de planter dix minutes plus loin. C'est l'intérêt du Dataset typé vu en cours par rapport au DataFrame.

### 3.2 Branche 1 : Parquet pour le Machine Learning

- Les courses conservées (`VALIDE` et `A_VERIFIER`), avec leurs indicateurs qualité, vont dans `s3://nyc-raw/processed/yellow_2026_01/`.
- Les courses rejetées, avec leurs motifs, vont dans `s3://nyc-raw/quarantine/yellow_2026_01/`.

### 3.3 Branche 2 : ingestion dans PostgreSQL

Le même DataFrame (mis en cache sur disque pour ne pas relire la source) est transformé en mémoire vers les 22 colonnes de la table de faits : clés de date `AAAAMMJJ`, heures, clés étrangères, durée en secondes, etc. Le chargement passe par JDBC en deux temps :

1. écriture dans une table de staging (`staging.fact_trip_load`) ;
2. une seule transaction SQL qui remplace le lot du mois dans `dw.fact_trip`.

Relancer le job ne crée donc pas de doublons, il remplace le mois. Si le chargement échoue, la table finale ne bouge pas. Un verrou PostgreSQL (`pg_try_advisory_lock`) empêche deux exécutions en même temps, et l'option `--dry-run` calcule tout sans rien écrire.

### 3.4 Résultats sur janvier 2026

| Indicateur | Courses |
|---|---:|
| Lignes brutes lues | 3 724 889 |
| `VALIDE` | 2 390 535 |
| `A_VERIFIER` | 1 334 353 |
| `REJETE` (quarantaine) | 1 |
| Écrites en Parquet (branche 1) | 3 724 888 |
| Chargées dans `dw.fact_trip` (branche 2) | 3 724 888 |

Le job vérifie à chaque exécution qu'aucune ligne ne se perd : brut = conservé + rejeté, puis relecture des Parquet écrits, puis comptage en staging et dans la table finale avant le `COMMIT`. Les comptages par alerte ont aussi été recoupés avec une requête DuckDB indépendante sur le fichier brut, et on retrouve les mêmes chiffres.

### 3.5 Tests et choix de conception

Le code est découpé en fonctions qui ne touchent ni RustFS ni PostgreSQL, pour pouvoir les tester sur des courses fabriquées à la main :

| Fonction | Rôle | Tests |
|---|---|---:|
| `TripSchema.conform` | DataFrame brut vers `Dataset[TripRecord]` | 9 |
| `QualityRules.classify` | applique les 33 règles | 38 |
| `FactTransform.toFacts` | course validée vers ligne de `dw.fact_trip` | 9 |
| `UnifiedPipeline.resolveMonth` | choix du mois (exercice 6) | 4 |

Les 60 tests passent avec `sbt test`, sans infrastructure. Chaque règle est testée sur un cas qui la déclenche et sur sa valeur limite (par exemple 6 passagers acceptés, 7 signalés ; 24 h acceptées, 30 h signalées). Pour vérifier que les tests servent vraiment à quelque chose, on a volontairement cassé deux règles : les tests correspondants ont échoué.

Quelques choix qu'on a dû trancher :

- **Rejeter ou alerter.** On ne rejette que ce qui rend la course inexploitable : sans date on ne peut ni la dater ni calculer sa durée, une arrivée avant le départ est impossible, et sans montant il n'y a plus de cible pour le modèle. Tout le reste est une alerte. Un montant négatif, par exemple, correspond souvent à un vrai remboursement : supprimer ces lignes fausserait le chiffre d'affaires. On garde la course, on la marque, et le dashboard permet de la filtrer.
- **Ni suppression ni imputation.** Le cours présente `na.drop` et `na.fill` pour traiter les valeurs manquantes. On ne s'en sert pas sur les données : 1,1 million de courses n'ont pas de nombre de passagers, les supprimer ferait perdre presque un tiers du mois, et inventer une valeur fausserait les analyses. La donnée publiée par la TLC reste telle quelle et l'anomalie est tracée dans `alertes_qualite`. Côté Data Warehouse, un code inconnu pointe vers le membre « inconnu » de la dimension (`-1`, ou `0` pour les zones).
- **Véracité.** C'est le V du Big Data qui nous concerne le plus ici. Le fichier de janvier contient des durées nulles, des distances de plus de 200 miles, des taxes hors barème, des pourboires déclarés sur des paiements en espèces alors que le dictionnaire dit qu'ils ne sont pas enregistrés. Chaque incohérence a son code d'alerte, ce qui permet de la compter et de choisir plus tard ce qu'on en fait.
- **Ce qu'on ne contrôle pas.** Pour environ 1,43 million de courses, `total_amount` ne vaut pas la somme des 9 composantes du prix. Les écarts reviennent souvent aux mêmes valeurs (+2,50 $, −3,25 $) et le dictionnaire ne les explique pas. Une règle là-dessus signalerait plus d'un tiers des courses sans distinguer une vraie erreur, donc on ne l'a pas mise.

---

## 4. Exercice 3 : Data Warehouse et modèle multidimensionnel

Code : `exo3_sql_olap/`, sur PostgreSQL 17.

- `creation.sql` : schémas `dw` et `staging`, tables, clés primaires et étrangères, contraintes `CHECK`, index ;
- `insertion.sql` : données de référence (fournisseurs, moyens de paiement, codes tarifaires, calendrier 2020-2035, 24 heures, valeurs « inconnues ») ;
- `import_zones.sql` : chargement du référentiel officiel des 265 zones de taxi (`taxi_zone_lookup.csv`) ;
- `verification.sql` et `verification_unifie.sql` : contrôles après création et après chargement.

Tous les scripts peuvent être relancés sans rien casser (`CREATE TABLE IF NOT EXISTS`, `ON CONFLICT DO NOTHING`).

### 4.1 Le modèle

```text
                 dim_date        dim_hour
                     \             /
 dim_vendor ---- fact_trip ---- dim_payment
                  /       \
       dim_ratecode     dim_location (départ / arrivée)
                          /          \
                 dim_borough    dim_service_zone
```

- Table de faits `fact_trip`, au grain d'une ligne par course. Mesures : distance, durée, prix de base, pourboire, montant total, nombre de passagers, statut qualité.
- Dimensions : date, heure, fournisseur, moyen de paiement, code tarifaire, lieu (utilisé deux fois, pour le départ et l'arrivée), arrondissement, zone de service.

### 4.2 Pourquoi un modèle en flocon ?

La table source est orientée OLTP : elle sert à enregistrer une course, pas à l'analyser. On l'a transformée en modèle OLAP en flocon.

- La géographie est normalisée. Une zone appartient à un arrondissement (Manhattan, Queens…) et à une zone de service (Yellow Zone, Boro Zone, Airports). En étoile, ces libellés seraient recopiés dans `dim_location` pour chacune des 265 zones. Le flocon les sort dans `dim_borough` et `dim_service_zone` : pas de redondance, et un arrondissement n'a qu'un seul nom.
- La hiérarchie zone → arrondissement est explicite, ce qui permet de descendre ou remonter d'un niveau dans les analyses (drill-down, roll-up).
- Le coût reste faible. Seule la géographie est en flocon ; les autres dimensions restent en étoile avec une seule jointure, donc les requêtes du dashboard restent simples et rapides.
- Pas de constellation : on n'a qu'un seul processus métier, les courses, donc une seule table de faits.

### 4.3 Autres choix

- Clés sentinelles (`-1` pour les codes, `0` pour les zones) : une course avec un code manquant ou inconnu est quand même chargée, rattachée à une valeur « Unknown », au lieu d'être perdue.
- Dimensions date et heure : on filtre facilement par jour de la semaine, week-end, moment de la journée, semaine ISO.
- Clé technique `trip_id` : le jeu de données NYC n'a pas d'identifiant de course, PostgreSQL en génère un.
- Colonnes `source_file` et `source_month` : on sait d'où vient chaque ligne et on peut remplacer un mois entier proprement.
- Les dates TLC restent en heure locale de New York.

---

## 5. Exercice 4 : visualisation des données

Code : `exo4_dashboard/`, en Python avec Streamlit. Le tableau de bord est branché directement sur PostgreSQL.

- Toutes les agrégations sont faites en SQL par PostgreSQL. Seules quelques dizaines de lignes remontent dans Python, donc le dashboard reste rapide sur 3,7 millions de courses.
- Les valeurs des filtres passent toujours en paramètres SQL, jamais par concaténation, ce qui évite les injections SQL.
- Les résultats sont gardés en cache 10 minutes, avec un bouton pour rafraîchir après une nouvelle ingestion.
- 5 tests unitaires sur la construction des filtres (`tests/test_requetes.py`).

Filtres disponibles : période, statut qualité (`VALIDE` ou `A_VERIFIER`), arrondissement de départ. Les captures montrent tout janvier 2026, avec les deux statuts et tous les arrondissements.

### 5.1 Indicateurs clés et évolution journalière

![KPI et courses par jour](images/01-kpi-courses-par-jour.png)

| Indicateur | Valeur |
|---|---:|
| Courses | 3 724 888 |
| Chiffre d'affaires | 108,69 M$ |
| Prix moyen | 29,18 $ |
| Distance moyenne | 3,53 miles |
| Durée moyenne | 17,2 min |
| Taux de pourboire (carte) | 21,2 % |

On compte entre 100 000 et 150 000 courses par jour, et l'activité augmente au fil du mois. Deux jours tranchent : le 25 et le 26 janvier, avec environ 45 000 puis 70 000 courses seulement. Une chute aussi forte et aussi courte fait penser à un événement exceptionnel (la météo, par exemple), mais le jeu de données seul ne permet pas de le dire. On voit aussi quelques courses le 31 décembre : elles ont commencé avant minuit et figurent dans le fichier de janvier.

### 5.2 Affluence par jour et par heure

![Affluence, prix et vitesse par heure](images/02-affluence-heures.png)

- En semaine, la carte de chaleur montre un pic entre 17 h et 19 h, à la sortie des bureaux, surtout le jeudi et le vendredi.
- Le samedi et le dimanche, il y a beaucoup de courses la nuit entre minuit et 2 h, alors qu'en semaine cette tranche est presque vide.
- La vitesse moyenne tombe à environ 11 mph entre 8 h et 18 h à cause des embouteillages, et remonte à près de 19 mph vers 4-5 h du matin.
- Le prix moyen est le plus haut vers 5 h (environ 34 $) : à cette heure-là, une bonne partie des courses sont longues, souvent vers les aéroports.

### 5.3 Géographie

![Courses par arrondissement](images/03-arrondissements.png)

- Manhattan concentre l'immense majorité des départs (plus de 3 millions), loin devant le Queens et Brooklyn.
- Le graphique prix moyen / distance moyenne montre que les courses de Manhattan sont courtes et peu chères (environ 2,5 miles et 22 $), et celles du Queens longues et chères (environ 11 miles et 60 $) à cause des aéroports. Les courses vers ou depuis EWR (aéroport de Newark) dépassent 100 $ en moyenne.

![Top 10 des zones](images/04-top-zones.png)

- Parmi les 10 zones de départ les plus fréquentes, JFK Airport est la seule hors de Manhattan. Toutes les zones d'arrivée du top 10 sont à Manhattan.
- Upper East Side North et South sont les zones les plus actives, au départ comme à l'arrivée.

![Trajets les plus fréquents](images/05-trajets-frequents.png)

Les trajets les plus fréquents sont de petits trajets dans Manhattan. Le premier, Upper East Side South → Upper East Side North, compte 24 197 courses, pour environ 1 mile et 16 $ en moyenne.

### 5.4 Paiements et tarifs

![Moyens de paiement et pourboires](images/06-paiements.png)

- La carte bancaire représente 60,4 % des courses, le paiement Flex Fare 29,2 %, les espèces 8,4 %, les litiges 1,5 % et les courses gratuites 0,4 %.
- Le pourboire moyen dépasse 4 $ par course payée par carte, mais il est presque nul en espèces : les pourboires en liquide ne sont pas enregistrés dans les données. C'est pour ça que le taux de pourboire ne porte que sur les paiements par carte.

![Tarifs et distribution des montants](images/07-tarifs-montants.png)

- Le prix moyen dépend beaucoup du code tarifaire : environ 120 $ pour Nassau / Westchester, 95 $ pour le forfait JFK, 85 $ pour Newark, contre 24 $ pour le tarif standard.
- La distribution du montant payé est asymétrique : la plupart des courses coûtent entre 10 et 30 $ (pic entre 15 et 20 $), avec une longue traîne de courses chères. Le petit pic à « 100 $ et plus » correspond aux courses vers les aéroports et hors de la ville.

### 5.5 Qualité des données

![Qualité des données](images/08-qualite.png)

- 64,2 % des courses sont `VALIDE` et 35,8 % sont `A_VERIFIER`.
- Les trois alertes principales (`PASSAGERS_MANQUANTS`, `FLAG_MANQUANT`, `TARIF_MANQUANT`) touchent chacune environ 1,1 million de courses, un nombre très proche de celui des courses payées en Flex Fare (29,2 %). Ce sont probablement les mêmes courses, pour lesquelles le nombre de passagers, le code tarifaire et `store_and_fwd_flag` ne sont pas renseignés dans le fichier source. Ce sont des champs manquants, pas des courses fausses, ce qui conforte notre choix de les garder en les marquant.
- Les alertes `DISTANCE_NULLE` (environ 126 000 courses), `TARIF_NON_RENSEIGNE` (code 99, environ 111 000), `DUREE_NULLE` (environ 45 000), `COMPOSANTE_NEGATIVE` et `MONTANT_NEGATIF` (environ 40 000 chacune, des remboursements ou des annulations) et `PASSAGERS_ZERO` (environ 15 000) sont beaucoup plus rares. Les autres touchent moins de 10 000 courses chacune.

---

## 6. Exercice 5 : modèle de Machine Learning

Code : `exo5_ml_prediction_service/`, en Python avec scikit-learn.

- Données : le Parquet nettoyé de la branche 1, lu directement depuis RustFS.
- Cible : `total_amount`, le prix payé par le client.
- Features : distance, durée de la course, zone de départ, zone d'arrivée, heure et jour de la semaine.
- Les autres colonnes de montant (`fare_amount`, `tip_amount`…) sont exclues : elles font partie du prix à prédire, ce serait une fuite de données.
- Nettoyage : montant entre 0 et 300 $, distance entre 0 et 100 miles, durée entre 1 et 180 minutes, soit 3 504 809 courses gardées.
- Entraînement sur un échantillon de 400 000 courses (80 % entraînement, 20 % test).

### Résultats

| Modèle | RMSE (en $) |
|---|---:|
| Régression linéaire (référence) | 9,98 |
| Forêt aléatoire (50 arbres, profondeur 15) | **7,68** |

On garde le RMSE demandé par le sujet. Il est dans la même unité que la cible, des dollars, donc facile à lire : on se trompe en moyenne de 7 à 8 $. Il pénalise aussi fortement les grosses erreurs, ce qu'on veut pour une estimation de prix. L'objectif (RMSE < 10) est atteint et on retient la forêt aléatoire.

### À propos de la durée de course

La durée réelle n'est connue qu'à la fin de la course. Dans notre application, la durée donnée à l'inférence est donc une durée estimée au moment de la réservation par un calcul d'itinéraire (Google Maps, Waze), comme le font les applications de VTC pour afficher un prix à l'avance. À l'entraînement, on utilise la durée réelle comme approximation de cette estimation. Une piste serait d'entraîner une variante sans cette variable pour mesurer ce qu'elle apporte.

### Qualité du code

- Des scripts Python, pas de notebook : `train.py` (entraînement), `predict.py` (inférence), `preparation.py` (chargement, features, nettoyage).
- Documentation générée avec pyment au format NumpyDoc.
- Norme PEP 8 vérifiée avec flake8.
- Tests unitaires (`pytest`) sur les données d'entrée, à l'entraînement et à l'inférence : calcul des features, suppression des valeurs aberrantes, colonnes attendues, absence de la cible en entrée, erreur si une colonne manque.
- Front-end Streamlit (`app.py`) pour saisir une course et obtenir son prix.

### API de prédiction (FastAPI)

Le modèle est aussi exposé par une API (`api.py`), comme dans le schéma d'architecture du cours :

```text
GET http://localhost:8000/predict?depart=Midtown%20Center&arrivee=JFK%20Airport&distance=17.5&duree=50&date=2026-01-15T08:30:00
-> HTTP 200 {"prix": 92.75, "devise": "USD", "depart": {"id": 161, ...}, "arrivee": {"id": 132, ...}, ...}
```

- On donne les zones par leur nom (`JFK Airport`) ou leur numéro. L'API les convertit avec le même `taxi_zone_lookup.csv` que l'exercice 3.
- Les entrées sont vérifiées avant d'arriver au modèle. Distance entre 0 et 100 miles et durée entre 1 et 180 minutes, les bornes du nettoyage avant entraînement, sinon HTTP 422. Zone inconnue : 404. Nom ambigu (`Corona` désigne deux zones) : 400. Modèle pas encore entraîné : 503.
- Le modèle est chargé une seule fois, au démarrage, et pas à chaque requête.
- 15 tests (`tests/test_api.py`) avec le `TestClient` de FastAPI et un faux modèle : ils tournent sans `modele.joblib` et vérifient aussi que le modèle reçoit les bonnes features. Avec le vrai modèle, l'API donne les mêmes prix que `predict.py`.

L'exercice compte 29 tests en tout.

---

## 7. Exercice 6 (optionnel) : orchestration avec Airflow

Code : `exo6_orchestration/`. Le DAG `nyc_integration_mensuelle` automatise toute la partie intégration de données.

```text
choisir_mois -> verifier_publication -> preparer_entrepot -> verifier_datalake
   -> collecte (si besoin) -> pipeline_unifie -> controle_qualite
```

- Il tourne le 5 de chaque mois à 6 h (heure de Paris), et on peut le lancer à la main pour n'importe quel mois (`AAAA-MM`).
- Si NYC n'a pas encore publié le fichier du mois, le run est sauté au lieu d'échouer.
- La collecte est sautée quand le fichier est déjà dans le Data Lake.
- Un seul run à la fois, parce que la table de staging est partagée, et rejouer un mois ne crée pas de doublons.
- La supervision se fait dans l'interface Airflow : statut et durée de chaque tâche, diagramme de Gantt, logs, et comptages publiés en XCom.

On a choisi Airflow plutôt qu'Argo Workflows parce qu'il s'ajoute directement au `docker-compose.yml`, alors qu'Argo demande un cluster Kubernetes. Et les DAG s'écrivent en Python, comme les exercices 4 et 5.

Pour ça, le pipeline Spark a été paramétré par mois (`--month=AAAA-MM`), et les courses incompatibles avec le contrat du Data Warehouse partent en quarantaine (motif `HORS_CONTRAT_DW`) au lieu de bloquer tout le mois.

On a testé le DAG de bout en bout sur une installation neuve : les 6 tests passent dans le conteneur, et un run sur janvier 2026 se termine avec toutes ses tâches en succès, avec les mêmes comptages qu'en lançant le job à la main.

---

## 8. Difficultés rencontrées

- Versions : Scala a dû passer de 2.13.17 à 2.13.18 pour être compatible avec les dépendances de Spark 4.2.
- Java 17 / 21 et Spark : il a fallu ajouter des options à la JVM (`--add-opens`, `--add-exports`) et lancer Spark dans une JVM séparée de sbt.
- Spark sous Windows : l'écriture de fichiers échouait avec `HADOOP_HOME and hadoop.home.dir are unset`. Il a fallu installer `winutils.exe` et `hadoop.dll`, puis définir `HADOOP_HOME`. On a fini par faire tourner le projet sous Linux.
- Docker sous Windows : Docker Desktop demande la fonctionnalité « Virtual Machine Platform » (WSL 2), à activer en administrateur.
- Volume : 3,7 millions de lignes par mois. Les agrégations sont faites dans PostgreSQL et le modèle est entraîné sur un échantillon. Faire tourner Spark, PostgreSQL et Airflow en même temps demande aussi pas mal d'espace disque.

---

## 9. Limites et améliorations possibles

- Spark tourne en mode local (`local[2]`). L'étape suivante serait d'utiliser le cluster Spark du `docker-compose.yml` (variable `SPARK_MASTER`).
- Le modèle n'est entraîné que sur janvier 2026. Avec l'orchestration mensuelle, on pourrait le réentraîner sur plusieurs mois.
- Le modèle utilise une durée de course. Il faudrait la remplacer par une vraie estimation d'itinéraire, ou comparer avec un modèle sans durée.
- Les identifiants RustFS du module ML sont écrits dans le code. Il faudrait les lire dans des variables d'environnement, comme dans le reste du projet.
- Gouvernance : DataHub permettrait de suivre le lignage des données (RustFS → Spark → PostgreSQL → dashboard).

---

## 10. Lancer le projet

Voir le `README.md` à la racine du dépôt et le README de chaque exercice.
