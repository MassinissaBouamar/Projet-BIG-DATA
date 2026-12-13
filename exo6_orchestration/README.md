# Exercice 6 (optionnel) — Orchestration avec Airflow

Le DAG `nyc_integration_mensuelle` automatise toute la partie **intégration de données** du projet : collecte (exo 1), préparation du Data Warehouse (exo 3), job Spark à deux branches (exo 2) et contrôle du lot chargé. Il tourne **chaque mois** et peut aussi être lancé à la main pour n'importe quel mois.

## Pourquoi Airflow plutôt qu'Argo Workflows

- Il s'ajoute au `docker-compose.yml` existant, sans cluster Kubernetes (Argo est natif Kubernetes).
- Les DAG sont écrits en Python, comme les exercices 4 et 5.
- L'interface web fournit directement la supervision demandée : statut et durée de chaque tâche, historique des runs, diagramme de Gantt, logs, métriques publiées en XCom.

## Le DAG

```text
choisir_mois → verifier_publication → preparer_entrepot → verifier_datalake ─┬→ collecte ─┐
                                                                            └────────────┴→ pipeline_unifie → controle_qualite
```

| Tâche | Rôle |
|---|---|
| `choisir_mois` | Mois saisi au lancement (`AAAA-MM`), sinon mois du run − 2 (délai de publication NYC TLC). |
| `verifier_publication` | Requête HEAD sur le site NYC. Si le fichier n'est pas encore publié, le run est **ignoré** (skip) au lieu d'échouer. |
| `preparer_entrepot` | Exécute `creation.sql`, `insertion.sql`, `import_zones.sql` (exo 3). Scripts idempotents : on peut les rejouer. |
| `verifier_datalake` | Crée le bucket `nyc-raw` si besoin. Si le Parquet brut est déjà dans RustFS, saute la collecte (l'exo 1 refuse d'écraser un objet). |
| `collecte` | Exo 1 : téléchargement du Parquet du mois directement dans RustFS. 2 nouvelles tentatives en cas d'erreur réseau. |
| `pipeline_unifie` | Exo 2 : `UnifiedPipeline --month=AAAA-MM` (Parquet nettoyé + quarantaine dans RustFS, puis chargement transactionnel de `dw.fact_trip`). |
| `controle_qualite` | Compte les courses chargées par statut qualité ; échoue si le lot est vide. Les métriques sont visibles dans l'onglet XCom. |

Planification : le **5 de chaque mois à 6 h** (heure de Paris), `catchup` désactivé et **un seul run à la fois** (la table de staging de l'exo 2 est partagée).

## Changements dans les exercices 1 et 2

- `UnifiedPipeline` accepte `--month=AAAA-MM` (ou la variable `PIPELINE_MONTH`). Sans option, il traite toujours janvier 2026 : les commandes des README existants restent valables. Les sorties RustFS deviennent `processed/yellow_AAAA_MM` et `quarantine/yellow_AAAA_MM`. Tests : `UnifiedPipelineSpec`.
- Les courses qui ne respectent pas les contraintes du Data Warehouse (dates hors `dim_date`, durée négative, montants non représentables) ne bloquent plus tout le mois : elles partent en quarantaine avec le motif `HORS_CONTRAT_DW` et le reste est chargé. Exemple : 1 course sur 4 366 094 en octobre 2026. Sur janvier 2026, rien ne change.
- `SPARK_MASTER` (optionnel) remplace `local[2]`, pour viser plus tard le cluster Spark du docker-compose.
- Nouvelle tâche sbt `packageJob` dans les deux projets : copie le jar et ses dépendances dans `target/job/lib`. Airflow lance ensuite `java -cp "target/job/lib/*" …`, sans sbt dans le conteneur.
- L'exo 1 était déjà paramétrable (`SOURCE_URL`, `S3_KEY`) : pas de changement de code.

## Lancement

Depuis la racine du projet (ajouter `sudo` devant `docker` si besoin) :

```bash
# 1. Empaqueter les jobs Scala (à refaire après chaque modification du code Scala)
(cd exo1_data_retrieval && sbt packageJob)
(cd exo2_data_ingestion && sbt test packageJob)

# 2. Construire l'image et démarrer Airflow (et les services dont il dépend)
docker compose up -d --build airflow
docker compose logs -f airflow     # suivre le démarrage (1 à 2 min), puis Ctrl+C
```

Interface : <http://localhost:8088> (pas de mot de passe en local, le port 8080 est déjà pris par `spark-master`).

1. Activer le DAG `nyc_integration_mensuelle` (interrupteur).
2. **Trigger** → saisir un mois, par exemple `2026-02`, ou laisser vide pour le dernier mois publié.
3. Suivre le run dans **Grid** / **Graph**, les durées dans **Gantt**, les logs de chaque tâche, et les comptages dans l'onglet **XCom** de `controle_qualite`.

Rejouer un mois déjà chargé ne crée pas de doublons : le pipeline remplace le lot de ce fichier dans une transaction.

## Tests

```bash
docker compose exec airflow python -m pytest -p no:cacheprovider /opt/airflow/tests
```

Ils vérifient que le DAG se charge sans erreur, l'ordre des tâches, la règle de déclenchement du pipeline quand la collecte est sautée, et le calcul du mois.

## Limites

- Le job Spark tourne en `local[2]` dans le conteneur Airflow. Le passage au cluster (`SPARK_MASTER=spark://spark-master:7077`) demanderait de rendre les jars accessibles aux workers et de leur donner l'accès à RustFS.
- Pas d'alerte e-mail configurée : la supervision se fait dans l'interface Airflow.
- Identifiants de développement uniquement (RustFS, base Airflow) : à remplacer avant toute exposition.
