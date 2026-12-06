r"""Incidents SIMULÉS sur le pipeline : on pousse au Pushgateway de fausses valeurs de métriques
pour déclencher les alertes de Fatima (monitoring/alerts.yml), sans modifier aucun de ses fichiers.

Limite : cela simule l'EFFET d'une panne (la métrique), pas la panne elle-même.
Retour à la normale : relancer le DAG weather_pipeline dans Airflow (~50 s) ; il réécrit toutes les valeurs.

Usage (Pushgateway en local) :
    $env:PUSHGATEWAY_URL="localhost:9091"
    python scripts\simulate_pipeline_incidents.py list
    python scripts\simulate_pipeline_incidents.py partial
    python scripts\simulate_pipeline_incidents.py partial --dry-run     # affiche sans envoyer
"""
import argparse
import os
import sys
import time

# (tâche, {métrique: valeur}, alerte attendue)
SCENARIOS = {
    "partial":     ("download", {"weather_download_stations_failed": 5, "weather_download_stations_success": 15},
                    "WeatherDownloadStationsFailed"),
    "mostly":      ("download", {"weather_download_stations_failed": 15, "weather_download_stations_success": 5},
                    "WeatherDownloadStationsFailed + WeatherDownloadMostlyFailed"),
    "task_failed": ("transform", {"weather_task_success": 0}, "WeatherTaskFailed"),
    "slow":        ("transform", {"weather_task_duration_seconds": 60}, "WeatherTaskSlow (seuil 30 s)"),
    "corrupt":     ("transform", {"weather_rows_rejected": 33102, "weather_rows_relevant": 650110},
                    "WeatherHighRejectionRate (5,1 %)"),
    "volume_drop": ("extract", {"weather_rows_extracted": 96065}, "WeatherVolumeDrop (délai 5 min)"),
    "no_rows":     ("load", {"weather_rows_loaded": 0}, "WeatherNoRowsLoaded"),
    # dernier chargement simulé il y a 40 h (valeur calculée à l'envoi)
    "stale":       ("load", {"weather_task_last_run_timestamp_seconds": None},
                    "WeatherPipelineStale (délai 5 min)"),
}

# Mêmes descriptions que src/metrics.py de Fatima (le Pushgateway exige des définitions cohérentes)
HELP = {
    "weather_download_stations_failed": "Nombre de stations dont le téléchargement a échoué",
    "weather_download_stations_success": "Nombre de stations téléchargées avec succès",
    "weather_task_success": "Résultat de la dernière exécution de la tâche (1 succès, 0 échec)",
    "weather_task_duration_seconds": "Durée d'exécution de la tâche Airflow en secondes",
    "weather_rows_rejected": "Nombre de lignes rejetées",
    "weather_rows_relevant": "Nombre de lignes utiles (TMAX, TMIN, PRCP, SNOW) avant nettoyage",
    "weather_rows_extracted": "Nombre de lignes extraites",
    "weather_rows_loaded": "Nombre de lignes chargées",
    "weather_task_last_run_timestamp_seconds": "Horodatage Unix de la dernière exécution de la tâche",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=["list", *SCENARIOS])
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    if a.scenario == "list":
        for name, (task, metrics, alert) in SCENARIOS.items():
            print(f"{name:12} tâche={task:9} -> {alert}")
        return
    task, metrics, alert = SCENARIOS[a.scenario]
    metrics = {k: (time.time() - 40 * 3600 if v is None else v) for k, v in metrics.items()}
    print(f"Scénario {a.scenario} : tâche={task} {metrics}\nAlerte attendue : {alert}")
    if a.dry_run:
        return
    from prometheus_client import CollectorRegistry, Gauge, pushadd_to_gateway
    reg = CollectorRegistry()
    for name, value in metrics.items():
        Gauge(name, HELP[name], registry=reg).set(value)
    url = os.getenv("PUSHGATEWAY_URL", "localhost:9091")
    try:
        # pushadd : ne remplace que ces métriques, les autres du groupe restent intactes
        pushadd_to_gateway(url, job="weather_pipeline", grouping_key={"task": task}, registry=reg, timeout=5)
    except Exception as e:
        sys.exit(f"Envoi impossible vers {url} : {e}")
    print("Envoyé. Surveiller http://localhost:9090/alerts. Retour à la normale : relancer le DAG dans Airflow.")


if __name__ == "__main__":
    main()