"""Fonctions des tâches Airflow du pipeline météo NOAA."""

import logging
import json
from functools import wraps
from time import perf_counter

import pandas as pd

from config import BASE_DIR, RAW_DIR, PROCESSED_DIR, STATIONS
from prepare_dataset import download_noaa
import etl

from metrics import publish_task_metrics

logger = logging.getLogger(__name__)

STAGING_DIR = BASE_DIR / "data" / "staging"
EXTRACTED_FILE = STAGING_DIR / "extracted.csv.gz"
TRANSFORMED_FILE = STAGING_DIR / "transformed.csv"
STATS_FILE = STAGING_DIR / "stats.json"


def monitor_task(task_name):
    """
    Décorateur qui mesure la durée d'une tâche,
    son statut et ses statistiques.
    """

    def decorator(func):

        @wraps(func)
        def wrapper(*args, **kwargs):
            start_time = perf_counter()

            try:
                result = func(*args, **kwargs)

                duration = perf_counter() - start_time

                extra_metrics = {}

                # Métriques du téléchargement
                if task_name == "download":
                    extra_metrics = {
                        "weather_download_stations_success":
                            len(result["successful"]),
                        "weather_download_stations_failed":
                            len(result["failed"]),
                    }

                # Métriques de l'extraction
                elif task_name == "extract":
                    extra_metrics = {
                        "weather_rows_extracted":
                            result["rows_extracted"],
                    }

                # Métriques de la transformation
                elif task_name == "transform":
                    stats = result["stats"]

                    input_rows = stats.get("input_rows", 0)

                    # Lignes réellement rejetées par le nettoyage. On ne compte pas
                    # les éléments NOAA non utilisés (vent, pression...), qui sont
                    # simplement ignorés : sinon ~70 % des lignes sembleraient rejetées.
                    rejected = (
                        stats.get("quality_rejected", 0)
                        + stats.get("missing_values", 0)
                        + stats.get("out_of_range", 0)
                        + stats.get("duplicates", 0)
                        + stats.get("invalid_dates", 0)
                        + stats.get("invalid_temperature_pairs", 0)
                    )

                    extra_metrics = {
                        "weather_rows_transformed":
                            result["rows_transformed"],
                        "weather_rows_rejected":
                            rejected,
                        "weather_rows_relevant":
                            input_rows - stats.get("invalid_elements", 0),
                        "weather_rows_input":
                            input_rows,
                        "weather_duplicates":
                            stats.get("duplicates", 0),
                        "weather_invalid_dates":
                            stats.get("invalid_dates", 0),
                        "weather_missing_values":
                            stats.get("missing_values", 0),
                        "weather_out_of_range":
                            stats.get("out_of_range", 0),
                        "weather_station_rows":
                            result["station_rows"],
                        "weather_station_last_observation_timestamp_seconds":
                            result["station_last_observation"],
                    }

                # Métriques du chargement
                elif task_name == "load":
                    extra_metrics = {
                        "weather_rows_loaded":
                            result["rows_loaded"],
                    }

                publish_task_metrics(
                    task_name=task_name,
                    duration_seconds=duration,
                    success=True,
                    extra_metrics=extra_metrics,
                )

                return result

            except Exception:
                duration = perf_counter() - start_time

                publish_task_metrics(
                    task_name=task_name,
                    duration_seconds=duration,
                    success=False,
                )

                raise

        return wrapper

    return decorator


@monitor_task("download")
def task_download():
    logger.info("Début du téléchargement NOAA")

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    successful = []
    failed = []

    for station in STATIONS:
        output_file = RAW_DIR / f"{station}.csv.gz"

        try:
            # force=True : chaque exécution du DAG rafraîchit réellement les données
            download_noaa(station, output_file, force=True)

            if not output_file.exists() or output_file.stat().st_size == 0:
                raise RuntimeError("Fichier téléchargé vide ou absent")

            successful.append(station)
            logger.info("Téléchargement réussi : %s", station)

        except Exception:
            failed.append(station)
            logger.exception("Échec du téléchargement : %s", station)

    if not successful:
        raise RuntimeError("Aucune station NOAA téléchargée avec succès")

    logger.info(
        "Téléchargement terminé : %s réussies, %s échouées",
        len(successful),
        len(failed),
    )

    return {
        "successful": successful,
        "failed": failed,
    }


@monitor_task("extract")
def task_extract():
    logger.info("Début de l'extraction")

    STAGING_DIR.mkdir(parents=True, exist_ok=True)

    raw = etl.extract()

    if raw.empty:
        raise ValueError("Aucune observation extraite")

    raw.to_csv(
        EXTRACTED_FILE,
        index=False,
        compression="gzip",
    )

    logger.info("%s observations extraites", len(raw))

    return {
        "rows_extracted": int(len(raw)),
        "file": str(EXTRACTED_FILE),
    }


@monitor_task("transform")
def task_transform():
    logger.info("Début de la transformation")

    if not EXTRACTED_FILE.exists():
        raise FileNotFoundError(
            f"Fichier extrait introuvable : {EXTRACTED_FILE}"
        )

    raw = pd.read_csv(
        EXTRACTED_FILE,
        compression="gzip",
        dtype=str,
    )

    clean, stats = etl.transform(raw)

    clean.to_csv(
        TRANSFORMED_FILE,
        index=False,
        date_format="%Y-%m-%d",
    )

    STATS_FILE.write_text(
        json.dumps(stats, indent=4),
        encoding="utf-8",
    )

    logger.info("Transformation terminée : %s", stats)

    # Volume et fraîcheur des données par station
    by_station = clean.groupby("station")
    epoch = pd.Timestamp("1970-01-01")

    return {
        "rows_transformed": int(len(clean)),
        "stats": stats,
        "station_rows": {k: int(v) for k, v in by_station.size().items()},
        "station_last_observation": {
            k: float((v - epoch).total_seconds())
            for k, v in by_station["date"].max().items()
        },
    }


@monitor_task("load")
def task_load():
    logger.info("Début du chargement")

    if not TRANSFORMED_FILE.exists():
        raise FileNotFoundError(
            f"Fichier transformé introuvable : {TRANSFORMED_FILE}"
        )

    clean = pd.read_csv(
        TRANSFORMED_FILE,
        parse_dates=["date"],
    )

    if clean.empty:
        raise ValueError("Le dataset transformé est vide")

    output = etl.load(clean)

    logger.info("Chargement terminé : %s", output)

    return {
        "output_file": str(output),
        "rows_loaded": int(len(clean)),
    }