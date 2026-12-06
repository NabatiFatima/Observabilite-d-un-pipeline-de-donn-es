# Observabilité d'un pipeline de données

Pipeline de données météo (NOAA) orchestré avec **Apache Airflow**, instrumenté avec des métriques **Prometheus**, supervisé par un tableau de bord **Grafana** et protégé par **10 alertes**. Un script permet de **simuler des incidents** pour prouver que le système d'alerte fonctionne.

## Architecture

```
Airflow (DAG weather_pipeline)
   │  envoie ses métriques
   ▼
Pushgateway  ◄── scripts/simulate_pipeline_incidents.py (faux incidents)
   │  lu toutes les 15 s
   ▼
Prometheus  ──►  Alertes (Inactive → Pending → Firing)
   │
   ▼
Grafana (tableau de bord « Santé du pipeline météo »)
```

Six conteneurs Docker : PostgreSQL (base d'Airflow), Airflow (webserver et scheduler), Pushgateway, Prometheus, Grafana.

## Le pipeline

DAG `weather_pipeline`, 4 tâches :

| Tâche | Rôle |
|---|---|
| `download_noaa` | Télécharge les données des stations |
| `extract` | Extrait les fichiers téléchargés |
| `transform` | Nettoie et transforme les données |
| `load` | Charge le résultat final |

Chaque tâche publie ses métriques (stations en échec, durée, lignes chargées, horodatage du dernier chargement) dans le Pushgateway.

## Prérequis

- Docker Desktop
- Python 3.10+ (uniquement pour le script d'incidents)

## Démarrage

```powershell
docker compose up -d
```

Attendre 2 à 3 minutes (Airflow initialise sa base au premier démarrage).

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Pushgateway | http://localhost:9091 | — |

> Si `localhost` ne répond pas (`ERR_EMPTY_RESPONSE`), utiliser `127.0.0.1`.

Dans Airflow, activer puis déclencher (**Trigger**) le DAG `weather_pipeline`. Après environ une minute, les 4 tâches sont vertes et les métriques apparaissent dans le Pushgateway.

Arrêt : `docker compose down`.

## Tableau de bord Grafana

Dossier **Projet 42**, tableau **« Santé du pipeline météo »** (période conseillée : *Last 6 hours*). Il présente notamment l'état général (« Pipeline OK ? »), les stations en échec, la durée des tâches, le volume chargé et la fraîcheur des données.

## Alertes

Groupe `weather_pipeline` dans Prometheus (http://localhost:9090/alerts), 10 règles réparties sur cinq critères : erreurs, durée, fraîcheur, volumes, disponibilité.

| Alerte | Critère | Condition (résumé) |
|---|---|---|
| `WeatherDownloadStationsFailed` | Erreurs | Des stations n'ont pas pu être téléchargées |
| `WeatherDownloadMostlyFailed` | Erreurs | Plus de 50 % des stations en échec |
| `WeatherTaskFailed` | Erreurs | Une tâche est en échec |
| `WeatherTaskSlow` | Durée | Durée d'une tâche supérieure à 30 s |
| `WeatherPipelineStale` | Fraîcheur | Dernier chargement de plus de 36 h (attente de 5 min) |
| `WeatherNoRowsLoaded` | Volumes | Aucune ligne chargée |
| `WeatherPushgatewayDown` | Disponibilité | Pushgateway injoignable |
| `WeatherPipelineNeverRan` | Disponibilité | Aucune métrique reçue depuis 10 min |

Les règles complètes (seuils, durées `for`, gravité) sont dans la configuration de Prometheus.

États d'une alerte : **Inactive** (vert), **Pending** (orange, problème vu, vérification de sa durée), **Firing** (rouge, alerte déclenchée).

## Simulation d'incidents

Le script `scripts/simulate_pipeline_incidents.py` envoie de fausses métriques au Pushgateway : Prometheus croit à une panne et déclenche l'alerte correspondante, sans casser le vrai pipeline.

### Utilisation

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install prometheus-client
$env:PUSHGATEWAY_URL="localhost:9091"
python scripts\simulate_pipeline_incidents.py list      # liste des scénarios
python scripts\simulate_pipeline_incidents.py partial   # joue un scénario
```

`PUSHGATEWAY_URL` n'est valable que pour la fenêtre de terminal en cours.

### Scénarios

| Scénario | Effet simulé | Alerte attendue |
|---|---|---|
| `partial` | 5 stations sur 20 en échec | `WeatherDownloadStationsFailed` |
| `slow` | Transformation de 60 s (limite 30 s) | `WeatherTaskSlow` |
| `stale` | Dernier chargement il y a 40 h (limite 36 h) | `WeatherPipelineStale` |
| `no_rows` | Aucune ligne chargée | `WeatherNoRowsLoaded` |
| `task_failed` | Transformation en échec | `WeatherTaskFailed` |
| `mostly` | Majorité des stations en échec | `WeatherDownloadMostlyFailed` |
| `corrupt` | Données corrompues | voir le script |
| `volume_drop` | Chute du volume chargé | voir le script (nécessite de l'historique) |

Un neuvième incident est **réel** : `docker compose stop pushgateway` déclenche `WeatherPushgatewayDown`. Relancer ensuite avec `docker compose start pushgateway` puis déclencher le DAG (l'arrêt efface les métriques).

### Retour à la normale

Entre deux incidents, cliquer sur **Trigger** dans Airflow et attendre les 4 tâches vertes : le vrai pipeline réécrit toutes les métriques et l'alerte repasse à Inactive.

### Résultats des tests (5 critères couverts)

| Critère | Incident | Alerte | Lancement | Pending | Firing | Inactive |
|---|---|---|---|---|---|---|
| Erreurs | `partial` | `WeatherDownloadStationsFailed` | 09:33 | 09:33 | 09:34 | 09:37 |
| Durée | `slow` | `WeatherTaskSlow` | 09:38 | 09:39 | 09:40 | 09:47 |
| Fraîcheur | `stale` | `WeatherPipelineStale` | 09:48 | 09:49 | 09:55 | 09:57 |
| Volumes | `no_rows` | `WeatherNoRowsLoaded` | 09:57 | 09:58 | 10:03 | 10:05 |
| Disponibilité | arrêt du Pushgateway | `WeatherPushgatewayDown` | 10:06 | 10:06 | 10:07 | 10:15 |

Heures lues à la minute près (heure locale Windows).

## Limites

- Quatre incidents simulent l'**effet** de la panne (la métrique), pas la panne elle-même. Seul l'arrêt du Pushgateway est une vraie coupure.
- L'horloge de Docker Desktop avait environ 1 h d'écart avec Windows : les valeurs « Active Since » négatives ou des durées comme 148 049 s ne sont pas des mesures fiables.
- Scénarios non joués : `task_failed`, `corrupt`, `mostly`, `volume_drop`.

## Structure du dépôt

```
.
├── docker-compose.yml
├── scripts/
│   └── simulate_pipeline_incidents.py
└── ...   (DAG Airflow, configuration Prometheus et Grafana : à compléter)
```

## Auteures

- Fatima Nabati : pipeline et métriques, alertes, tableau de bord
- Omayma El-Assri : simulation d'incidents , tests d'alertes

ENSA Al Hoceima.
