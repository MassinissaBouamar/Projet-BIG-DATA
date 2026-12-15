# Rapport — Projet Data Engineering pour l'Intelligence Artificielle

**CY Tech — NYC Yellow Taxi (janvier 2026)**

Membres du groupe : Massinisa Bouammar, Yu Xinyu, Matthieu Brault, Evan Allouch, Charf-Eddine Chakroun

Dépôt GitHub : <https://github.com/MassinissaBouamar/Projet-BIG-DATA>

---

## 1. Objectif et architecture

L'objectif est de reproduire une architecture Big Data « type CAC 40 » sur les données des taxis jaunes de New York (NYC TLC) : collecter les données brutes dans un Data Lake, les contrôler, les intégrer dans un Data Warehouse modélisé pour l'analyse, les visualiser, puis entraîner un modèle de Machine Learning qui prédit le prix d'une course.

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
 Modèle ML (Python)                Dashboard Streamlit

 Exo 6 : Airflow orchestre chaque mois Exo 1 -> Exo 3 -> Exo 2 -> contrôle
```

Toute l'infrastructure (RustFS, PostgreSQL 17, cluster Spark, Airflow) est décrite dans le `docker-compose.yml` et se lance en local.

---

## 2. Exercice 1 — Collecte des données

**Réalisation** (`exo1_data_retrieval/`, Scala) :

- Le programme télécharge le fichier Parquet du mois sur le site NYC TLC et l'envoie **directement** dans le bucket `nyc-raw` de RustFS via l'API S3 (SDK AWS), sans passer par le disque local. C'est la question 3 de l'exercice ; les questions 1 et 2 (téléchargement dans `data/raw` puis upload manuel) ont servi d'étape intermédiaire.
- L'upload se fait en multipart, avec vérification de l'intégrité (empreinte **SHA-256** et taille en octets).
- Par sécurité, le programme **refuse d'écraser** un objet déjà présent dans le bucket : un fichier brut du Data Lake est immuable.
- La configuration (URL source, bucket, clé, identifiants) est lue dans des variables d'environnement : aucun secret dans le code.
- Des tests unitaires (`RetrieverSpec.scala`, avec Mockito) vérifient la logique de transfert.

**Pourquoi un Data Lake ?** À ce stade, on ne sait pas encore quelle valeur les données vont produire. On les stocke donc telles quelles, à faible coût, dans un stockage objet (RustFS, compatible S3), sans imposer de schéma.

---

## 3. Exercice 2 — Nettoyage et ingestion multi-branche

**Réalisation** (`exo2_data_ingestion/`, Scala 2.13 / Spark 4.2) : le programme `UnifiedPipeline.scala` est **un seul job Spark** qui lit une seule fois le Parquet brut et alimente deux branches.

### 3.1 Contrat qualité (`QualityRules.scala`)

Les règles s'appuient sur le dictionnaire de données officiel de NYC TLC. Chaque course reçoit un statut :

| Statut | Signification | Exemples de règles |
|---|---|---|
| `REJETE` | Donnée inexploitable, mise en quarantaine | date de départ ou d'arrivée manquante, arrivée avant le départ, distance négative ou manquante, montant manquant |
| `A_VERIFIER` | Donnée conservée mais suspecte (alertes listées) | distance nulle, montant négatif (remboursement / litige), fournisseur, code tarifaire ou moyen de paiement hors référentiel, nombre de passagers ≤ 0 ou > 6, zone invalide ou inconnue (264), composante tarifaire négative ou hors barème, durée nulle ou > 24 h, distance > 200 miles |
| `VALIDE` | Aucune anomalie | — |

Au total 33 règles (6 bloquantes, 27 alertes), détaillées une par une dans `exo2_data_ingestion/README.md`. Avant de valider, le job convertit le DataFrame brut en `Dataset[TripRecord]` (une case class des 20 colonnes TLC, en `Option`) : si une colonne obligatoire manque, il s'arrête dès la lecture.

Le choix de **ne pas supprimer** les lignes `A_VERIFIER` est volontaire : un montant négatif, par exemple, correspond souvent à un remboursement réel. Supprimer ces lignes fausserait le chiffre d'affaires. On les garde, mais on les marque, et le dashboard permet de les filtrer.

### 3.2 Branche 1 — Parquet pour le Machine Learning

- Données conservées (`VALIDE` + `A_VERIFIER`) avec leurs indicateurs qualité → `s3://nyc-raw/processed/yellow_2026_01/`
- Données rejetées avec leurs motifs → `s3://nyc-raw/quarantine/yellow_2026_01/`

### 3.3 Branche 2 — Ingestion dans PostgreSQL

À partir du même DataFrame (mis en cache sur disque pour ne pas relire la source), les courses sont transformées en mémoire vers les 22 colonnes de la table de faits (clés de date `AAAAMMJJ`, heures, clés étrangères, durée en secondes…), puis chargées en JDBC :

1. écriture dans une table de **staging** (`staging.fact_trip_load`) ;
2. **une seule transaction SQL** qui remplace le lot du mois dans `dw.fact_trip`.

Conséquences :

- **Idempotence** : relancer le job ne crée pas de doublons, il remplace le lot du mois.
- **Atomicité** : si le chargement échoue, la table finale reste inchangée.
- Un **verrou PostgreSQL** (`pg_try_advisory_lock`) empêche deux exécutions simultanées.
- Une option `--dry-run` permet de tout calculer sans rien écrire.

### 3.4 Résultats sur janvier 2026

| Indicateur | Courses |
|---|---:|
| Lignes brutes lues | 3 724 889 |
| `VALIDE` | 2 390 535 |
| `A_VERIFIER` | 1 334 353 |
| `REJETE` (quarantaine) | 1 |
| Écrites en Parquet (branche 1) | 3 724 888 |
| Chargées dans `dw.fact_trip` (branche 2) | 3 724 888 |

Des contrôles automatiques vérifient qu'aucune ligne n'est perdue (brut = conservé + rejeté).

---

## 4. Exercice 3 — Data Warehouse et modèle multidimensionnel

**Réalisation** (`exo3_sql_olap/`, PostgreSQL 17) :

- `creation.sql` : schémas `dw` et `staging`, tables, clés primaires et étrangères, contraintes `CHECK`, index ;
- `insertion.sql` : données de référence (fournisseurs, moyens de paiement, codes tarifaires, calendrier 2020-2035, 24 heures, valeurs « inconnues ») ;
- `import_zones.sql` : chargement du référentiel officiel des 265 zones de taxi (`taxi_zone_lookup.csv`) ;
- `verification.sql` : contrôles après création.

Tous les scripts sont **ré-exécutables** sans détruire les données (`CREATE TABLE IF NOT EXISTS`, `ON CONFLICT DO NOTHING`).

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

- **Table de faits `fact_trip`** — grain : une ligne = une course. Mesures : distance, durée, prix de base, pourboire, montant total, nombre de passagers, statut qualité.
- **Dimensions** : date, heure, fournisseur, moyen de paiement, code tarifaire, lieu (utilisé deux fois : départ et arrivée), arrondissement, zone de service.

### 4.2 Pourquoi un modèle en flocon ?

La table source est orientée **OLTP** : elle est pensée pour enregistrer une course, pas pour l'analyser. Nous l'avons transformée en modèle **OLAP en flocon** :

- **Normalisation de la géographie** : une zone appartient à un arrondissement (Manhattan, Queens…) et à une zone de service (Yellow Zone, Boro Zone, Airports). Dans un schéma en étoile, ces libellés seraient répétés dans `dim_location` pour chacune des 265 zones. Le flocon sépare `dim_borough` et `dim_service_zone`, ce qui évite la redondance et garantit qu'un arrondissement n'a qu'un seul nom.
- **Hiérarchies explicites** : zone → arrondissement permet de faire des analyses à plusieurs niveaux (drill-down / roll-up).
- **Coût limité** : le flocon ne concerne que la géographie. Les autres dimensions restent en étoile (une seule jointure), donc les requêtes du dashboard restent simples et rapides.
- **Pourquoi pas une constellation ?** Nous n'avons qu'un seul processus métier (les courses), donc une seule table de faits suffit.

### 4.3 Autres choix de conception

- **Clés sentinelles** (`-1` pour les codes, `0` pour les zones) : une course avec un code manquant ou inconnu peut quand même être chargée, rattachée à une valeur « Unknown », au lieu d'être perdue.
- **Dimensions date et heure** : elles permettent de filtrer facilement par jour de semaine, week-end, période de la journée, semaine ISO, etc.
- **Clé technique `trip_id`** : le jeu de données NYC n'a pas d'identifiant de course unique ; PostgreSQL en génère un.
- **Colonnes `source_file` / `source_month`** : elles permettent de savoir d'où vient chaque ligne et de remplacer un mois entier proprement.
- Les dates TLC sont conservées en **heure locale de New York**.

---

## 5. Exercice 4 — Visualisation des données

**Réalisation** (`exo4_dashboard/`, Python / Streamlit) : un tableau de bord connecté **directement à PostgreSQL**.

- **Toutes les agrégations sont faites en SQL** par PostgreSQL : seules quelques dizaines de lignes remontent dans Python, ce qui garde le dashboard rapide sur 3,7 millions de courses.
- Les valeurs des filtres sont **toujours passées en paramètres SQL** (pas de concaténation), ce qui protège des injections SQL.
- Les résultats sont mis en cache 10 minutes, avec un bouton pour rafraîchir après une nouvelle ingestion.
- Tests unitaires sur la construction des filtres (`tests/test_requetes.py`).

**Filtres** : période, statut qualité (`VALIDE` / `A_VERIFIER`), arrondissement de départ. Les captures ci-dessous montrent tout janvier 2026, avec les deux statuts et tous les arrondissements.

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

On compte entre 100 000 et 150 000 courses par jour, avec une activité qui augmente au fil du mois. Deux jours se distinguent nettement : le **25 et le 26 janvier**, avec environ 45 000 puis 70 000 courses seulement. Une baisse aussi forte et aussi courte fait penser à un événement exceptionnel (météo, par exemple), que le jeu de données seul ne permet pas d'identifier. On voit aussi quelques courses le 31 décembre : ce sont des courses commencées avant minuit et présentes dans le fichier de janvier.

### 5.2 Affluence par jour et par heure

![Affluence, prix et vitesse par heure](images/02-affluence-heures.png)

- La carte de chaleur montre un **pic en semaine entre 17 h et 19 h** (sortie des bureaux), surtout le jeudi et le vendredi.
- Le samedi et le dimanche, l'activité est forte **la nuit, entre minuit et 2 h** (sorties), alors qu'elle est très faible à cette heure-là en semaine.
- La **vitesse moyenne** tombe à environ 11 mph entre 8 h et 18 h, à cause des embouteillages, et remonte à près de 19 mph vers 4-5 h du matin.
- Le **prix moyen** est le plus élevé vers 5 h (environ 34 $) : à cette heure-là, une grande partie des courses sont des trajets longs, notamment vers les aéroports.

### 5.3 Géographie

![Courses par arrondissement](images/03-arrondissements.png)

- **Manhattan** concentre l'immense majorité des départs (plus de 3 millions), loin devant le Queens et Brooklyn.
- Le graphique « prix moyen / distance moyenne » montre que les courses de Manhattan sont **courtes et peu chères** (environ 2,5 miles et 22 $), alors que celles du Queens sont **longues et chères** (environ 11 miles et 60 $), à cause des aéroports. Les courses vers ou depuis EWR (aéroport de Newark) dépassent 100 $ en moyenne.

![Top 10 des zones](images/04-top-zones.png)

- Parmi les 10 zones de départ les plus fréquentes, **JFK Airport** est la seule hors de Manhattan. Toutes les zones d'arrivée du top 10 sont à Manhattan.
- Upper East Side North et South sont les zones les plus actives, au départ comme à l'arrivée.

![Trajets les plus fréquents](images/05-trajets-frequents.png)

Les trajets les plus fréquents sont des **trajets courts à l'intérieur de Manhattan**. Le premier, Upper East Side South → Upper East Side North, représente 24 197 courses, pour environ 1 mile et 16 $ en moyenne.

### 5.4 Paiements et tarifs

![Moyens de paiement et pourboires](images/06-paiements.png)

- La **carte bancaire** représente 60,4 % des courses, le paiement **Flex Fare** 29,2 %, les espèces 8,4 %, les litiges 1,5 % et les courses gratuites 0,4 %.
- Le pourboire moyen dépasse 4 $ par course payée par carte, mais il est quasi nul pour les espèces : les pourboires en liquide ne sont **pas enregistrés** dans les données. C'est pourquoi le KPI « taux de pourboire » ne porte que sur les paiements par carte.

![Tarifs et distribution des montants](images/07-tarifs-montants.png)

- Le prix moyen dépend fortement du **code tarifaire** : environ 120 $ pour Nassau / Westchester, environ 95 $ pour le forfait JFK, environ 85 $ pour Newark, contre environ 24 $ pour le tarif standard.
- La distribution du montant payé est **asymétrique** : la plupart des courses coûtent entre 10 et 30 $ (pic entre 15 et 20 $), avec une longue traîne de courses chères. Le léger pic à « 100 $ et plus » correspond aux courses vers les aéroports et hors de la ville.

### 5.5 Qualité des données

![Qualité des données](images/08-qualite.png)

- **64,2 %** des courses sont `VALIDE` et **35,8 %** sont `A_VERIFIER`.
- Les trois alertes principales (`PASSAGERS_MANQUANTS`, `FLAG_MANQUANT`, `TARIF_MANQUANT`) touchent chacune environ 1,1 million de courses. Ce nombre est très proche de celui des courses payées en **Flex Fare** (29,2 %). Il s'agit donc probablement des mêmes courses, pour lesquelles le nombre de passagers, le code tarifaire et l'indicateur `store_and_fwd_flag` ne sont pas renseignés dans le fichier source. Ce sont des champs manquants, pas des courses fausses : cela confirme notre choix de les **garder et de les marquer** plutôt que de les supprimer.
- Les alertes `DISTANCE_NULLE` (environ 126 000 courses), `TARIF_NON_RENSEIGNE` (code 99, environ 111 000), `DUREE_NULLE` (environ 45 000), `COMPOSANTE_NEGATIVE` et `MONTANT_NEGATIF` (environ 40 000 chacune, des remboursements ou des annulations) et `PASSAGERS_ZERO` (environ 15 000) sont beaucoup plus rares. Les autres alertes touchent moins de 10 000 courses chacune.

---

## 6. Exercice 5 — Modèle de Machine Learning

**Réalisation** (`exo5_ml_prediction_service/`, Python / scikit-learn).

- **Données** : le Parquet nettoyé de la branche 1, lu directement depuis RustFS.
- **Cible** : `total_amount`, le prix payé par le client.
- **Features** : distance, durée de la course, zone de départ, zone d'arrivée, heure et jour de la semaine.
- Les autres colonnes de montant (`fare_amount`, `tip_amount`…) sont **exclues**, car elles font partie du prix à prédire (fuite de données).
- **Nettoyage** : montant entre 0 et 300 $, distance entre 0 et 100 miles, durée entre 1 et 180 minutes, soit 3 504 809 courses conservées.
- **Entraînement** sur un échantillon de 400 000 courses (80 % entraînement, 20 % test).

### Résultats

| Modèle | RMSE (en $) |
|---|---:|
| Régression linéaire (référence) | 9,98 |
| **Forêt aléatoire** (50 arbres, profondeur 15) | **7,68** |

**Choix de la métrique** : nous avons gardé le **RMSE** demandé par le sujet. Il s'exprime dans la même unité que la cible (des dollars), ce qui le rend facile à interpréter : en moyenne, l'erreur est de l'ordre de 7-8 $. Il pénalise aussi fortement les grosses erreurs, ce qui est souhaitable pour une estimation de prix. L'objectif (RMSE < 10) est atteint ; nous retenons la forêt aléatoire.

### À propos de la durée de course

La durée réelle n'est connue qu'**à la fin** de la course. Dans notre application, la durée utilisée lors de l'inférence doit donc être comprise comme une **durée estimée**, fournie au moment de la réservation par un calcul d'itinéraire (GPS, type Google Maps ou Waze), comme le font les applications de VTC pour afficher un prix à l'avance. Pendant l'entraînement, nous utilisons la durée réelle comme approximation de cette estimation. Une piste d'amélioration serait d'entraîner une variante du modèle sans cette variable, pour mesurer sa contribution.

### Qualité du code

- **Scripts Python**, pas de notebook : `train.py` (entraînement), `predict.py` (inférence), `preparation.py` (chargement, features, nettoyage).
- Documentation générée avec **pyment** au format **NumpyDoc**.
- Respect de la norme **PEP 8**, vérifié avec **flake8**.
- **Tests unitaires** (`pytest`) sur les données d'entrée, à l'entraînement **et** à l'inférence : calcul des features, suppression des valeurs aberrantes, colonnes attendues, absence de la cible en entrée, erreur si une colonne manque.
- **Front-end Streamlit** (`app.py`) pour saisir une course et obtenir le prix estimé.

### API de prédiction (FastAPI)

Le modèle est aussi exposé par une API (`api.py`), comme dans le schéma d'architecture du cours :

```text
GET http://localhost:8000/predict?depart=Midtown%20Center&arrivee=JFK%20Airport&distance=17.5&duree=50&date=2026-01-15T08:30:00
-> HTTP 200 {"prix": 92.75, "devise": "USD", "depart": {"id": 161, ...}, "arrivee": {"id": 132, ...}, ...}
```

- Les zones se donnent par leur **nom** (`JFK Airport`) ou leur numéro : l'API les convertit avec le même référentiel `taxi_zone_lookup.csv` que l'exercice 3.
- Les entrées sont **validées** avant d'arriver au modèle : distance entre 0 et 100 miles et durée entre 1 et 180 minutes (les bornes du nettoyage avant entraînement), sinon HTTP 422 ; zone inconnue → 404 ; nom ambigu (`Corona` correspond à deux zones) → 400 ; modèle pas encore entraîné → 503.
- Le modèle est chargé une seule fois au démarrage, pas à chaque requête.
- 15 tests (`tests/test_api.py`) avec le `TestClient` de FastAPI et un faux modèle : ils tournent sans `modele.joblib` et vérifient aussi que les features envoyées au modèle sont les bonnes.

---

## 7. Exercice 6 (optionnel) — Orchestration avec Airflow

**Réalisation** (`exo6_orchestration/`) : un DAG Airflow, `nyc_integration_mensuelle`, automatise toute la partie intégration de données.

```text
choisir_mois -> verifier_publication -> preparer_entrepot -> verifier_datalake
   -> collecte (si besoin) -> pipeline_unifie -> controle_qualite
```

- Planifié **le 5 de chaque mois à 6 h** (heure de Paris), avec possibilité de le lancer à la main pour n'importe quel mois (`AAAA-MM`).
- Si le fichier du mois n'est pas encore publié par NYC, le run est **sauté** au lieu d'échouer.
- La collecte est sautée si le fichier est déjà dans le Data Lake.
- Un seul run à la fois (table de staging partagée), et rejouer un mois ne crée pas de doublons.
- La supervision se fait dans l'interface Airflow : statut et durée de chaque tâche, diagramme de Gantt, logs, et comptages publiés en XCom.

**Pourquoi Airflow plutôt qu'Argo Workflows ?** Airflow s'ajoute directement au `docker-compose.yml` existant, alors qu'Argo nécessite un cluster Kubernetes. Les DAG sont écrits en Python, comme les exercices 4 et 5.

Pour cela, le pipeline Spark a été **paramétré par mois** (`--month=AAAA-MM`), et les courses incompatibles avec le contrat du Data Warehouse partent en quarantaine (motif `HORS_CONTRAT_DW`) au lieu de bloquer tout le mois.

---

## 8. Difficultés rencontrées

- **Versions** : Scala a dû passer de 2.13.17 à **2.13.18** pour être compatible avec les dépendances de Spark 4.2.
- **Java 17 / 21 et Spark** : il a fallu ajouter des options de la JVM (`--add-opens`, `--add-exports`) et exécuter Spark dans une JVM séparée de sbt.
- **Spark sous Windows** : l'écriture de fichiers échouait avec l'erreur `HADOOP_HOME and hadoop.home.dir are unset`. Il a fallu installer `winutils.exe` et `hadoop.dll`, puis définir la variable `HADOOP_HOME`.
- **Docker sous Windows** : Docker Desktop nécessite la fonctionnalité Windows « Virtual Machine Platform » (WSL 2), à activer avec les droits administrateur.
- **Volume** : 3,7 millions de lignes par mois. Les agrégations sont faites dans PostgreSQL, et le Machine Learning est entraîné sur un échantillon.

---

## 9. Limites et améliorations possibles

- Spark tourne en mode local (`local[2]`) ; l'étape suivante serait d'utiliser le cluster Spark du `docker-compose.yml` (variable `SPARK_MASTER`).
- Le modèle n'est entraîné que sur janvier 2026 ; avec l'orchestration mensuelle, il pourrait être réentraîné sur plusieurs mois.
- Le modèle ML utilise une durée de course : il faudrait la remplacer par une vraie estimation d'itinéraire, ou comparer avec un modèle sans durée.
- Les identifiants RustFS du module ML sont écrits dans le code ; il faudrait les lire dans des variables d'environnement, comme dans le reste du projet.
- Gouvernance des données : DataHub pourrait être ajouté pour suivre le lignage des données (RustFS → Spark → PostgreSQL → dashboard).

---

## 10. Lancer le projet

Voir le `README.md` à la racine du dépôt et le README de chaque dossier d'exercice.
