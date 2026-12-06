"""Gestion des métriques techniques du pipeline météo."""

import logging
import os
import time

from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

logger = logging.getLogger(__name__)

# Adresse du service Pushgateway dans Docker Compose
PUSHGATEWAY_URL = os.getenv(
    "PUSHGATEWAY_URL",
    "http://pushgateway:9091"
)

# Tâches autorisées pour éviter des groupes inattendus
ALLOWED_TASKS = {
    "download",
    "extract",
    "transform",
    "load",
}

# Métriques supplémentaires autorisées
METRIC_DESCRIPTIONS = {
    "weather_rows_extracted": "Nombre de lignes extraites",
    "weather_rows_transformed": "Nombre de lignes après transformation",
    "weather_rows_loaded": "Nombre de lignes chargées",
    "weather_rows_rejected": "Nombre de lignes rejetées",
    "weather_download_stations_success": "Nombre de stations téléchargées avec succès",
    "weather_download_stations_failed": "Nombre de stations dont le téléchargement a échoué",
    "weather_rows_input": "Nombre de lignes en entrée de transformation",
    "weather_duplicates": "Nombre de doublons détectés",
    "weather_invalid_dates": "Nombre de dates invalides",
    "weather_missing_values": "Nombre de valeurs manquantes",
    "weather_out_of_range": "Nombre de valeurs hors limites",
    "weather_rows_relevant": "Nombre de lignes utiles (TMAX, TMIN, PRCP, SNOW) avant nettoyage",
}

# Métriques avec une valeur par station (label "station").
# Valeur attendue : dictionnaire {code_station: nombre}.
STATION_METRIC_DESCRIPTIONS = {
    "weather_station_rows": "Nombre de jours propres par station",
    "weather_station_last_observation_timestamp_seconds":
        "Horodatage Unix de la dernière observation de chaque station",
}


def publish_task_metrics(task_name, duration_seconds, success, extra_metrics=None):
    """
    Envoie les métriques d'une tâche Airflow vers Pushgateway.

    Les métriques sont conservées dans un groupe stable par tâche.
    Une nouvelle exécution remplace les anciennes valeurs de ce groupe.
    """

    if task_name not in ALLOWED_TASKS:
        logger.warning("Tâche inconnue, métriques non envoyées : %s", task_name)
        return

    try:
        registry = CollectorRegistry()

        # Durée d'exécution de la tâche
        duration = Gauge(
            "weather_task_duration_seconds",
            "Durée d'exécution de la tâche Airflow en secondes",
            registry=registry,
        )
        duration.set(max(0, float(duration_seconds)))

        # État de la dernière exécution : 1 = succès, 0 = échec
        task_success = Gauge(
            "weather_task_success",
            "Résultat de la dernière exécution de la tâche (1 succès, 0 échec)",
            registry=registry,
        )
        task_success.set(1 if success else 0)

        # Horodatage de la dernière exécution
        last_run = Gauge(
            "weather_task_last_run_timestamp_seconds",
            "Horodatage Unix de la dernière exécution de la tâche",
            registry=registry,
        )
        last_run.set(time.time())

        # Métriques spécifiques à chaque tâche
        for metric_name, value in (extra_metrics or {}).items():
            # Métrique par station : une série par code de station
            if metric_name in STATION_METRIC_DESCRIPTIONS:
                station_metric = Gauge(
                    metric_name,
                    STATION_METRIC_DESCRIPTIONS[metric_name],
                    ["station"],
                    registry=registry,
                )
                for station, station_value in value.items():
                    station_metric.labels(station=station).set(float(station_value))
                continue

            description = METRIC_DESCRIPTIONS.get(metric_name)

            if description is None:
                logger.warning("Métrique inconnue ignorée : %s", metric_name)
                continue

            metric = Gauge(
                metric_name,
                description,
                registry=registry,
            )
            metric.set(float(value))

        # Un groupe stable par tâche : pas de run_id dans le grouping_key
        push_to_gateway(
            PUSHGATEWAY_URL,
            job="weather_pipeline",
            grouping_key={"task": task_name},
            registry=registry,
            timeout=5,
        )

        logger.info(
            "Métriques envoyées pour la tâche %s (succès=%s)",
            task_name,
            success,
        )

    except Exception:
        # Une panne de monitoring ne doit pas faire échouer le pipeline ETL.
        logger.exception(
            "Impossible d'envoyer les métriques de la tâche %s",
            task_name,
        )