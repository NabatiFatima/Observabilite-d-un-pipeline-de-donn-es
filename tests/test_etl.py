import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))

import pandas as pd
from prometheus_client import generate_latest

import etl
import metrics
import tasks

COLS = etl.COLUMNS
CASA = "MO000060156"  # Nouasseur -> ville Casablanca


def _raw(rows):
    return pd.DataFrame(rows, columns=COLS, dtype=str).fillna("")


RAW_ROWS = [
    [CASA, "20200101", "TMAX", "200", "", "", "W", ""],     # 20.0 °C
    [CASA, "20200101", "TMIN", "100", "", "", "W", ""],     # 10.0 °C
    [CASA, "20200102", "TMAX", "-9999", "", "", "W", ""],   # valeur manquante
    [CASA, "20200103", "TMAX", "250", "", "G", "W", ""],    # flag qualité NOAA
    [CASA, "20200101", "TMAX", "200", "", "", "W", ""],     # doublon
    [CASA, "20200104", "TMAX", "9000", "", "", "W", ""],    # 900 °C : aberrant
    [CASA, "20200101", "WSFG", "50", "", "", "W", ""],      # élément ignoré (vent)
]


def test_transform_stats_et_conversion():
    clean, st = etl.transform(_raw(RAW_ROWS))
    assert st["input_rows"] == 7
    assert st["invalid_elements"] == 1
    assert st["quality_rejected"] == 1
    assert st["missing_values"] == 1
    assert st["out_of_range"] == 1
    assert st["duplicates"] == 1
    row = clean.iloc[0]
    assert row["TMAX"] == 20.0 and row["TMIN"] == 10.0


def test_transform_ajoute_ville():
    clean, _ = etl.transform(_raw(RAW_ROWS))
    assert {"station", "station_name", "city"} <= set(clean.columns)
    assert clean.iloc[0]["city"] == "Casablanca"


def _setup_staging(tmp_path, monkeypatch):
    stg = tmp_path / "stg"
    stg.mkdir()
    _raw(RAW_ROWS).to_csv(stg / "e.csv.gz", index=False, compression="gzip")
    monkeypatch.setattr(tasks, "STAGING_DIR", stg)
    monkeypatch.setattr(tasks, "EXTRACTED_FILE", stg / "e.csv.gz")
    monkeypatch.setattr(tasks, "TRANSFORMED_FILE", stg / "t.csv")
    monkeypatch.setattr(tasks, "STATS_FILE", stg / "s.json")


def test_metriques_transform(tmp_path, monkeypatch):
    _setup_staging(tmp_path, monkeypatch)
    sent = {}
    monkeypatch.setattr(
        tasks, "publish_task_metrics",
        lambda **kw: sent.update(kw),
    )
    tasks.task_transform()
    extra = sent["extra_metrics"]
    assert sent["success"] is True
    # rejetées = qualité 1 + manquante 1 + aberrante 1 + doublon 1 ; le vent n'est pas compté
    assert extra["weather_rows_rejected"] == 4
    assert extra["weather_rows_relevant"] == 6
    assert extra["weather_station_rows"] == {CASA: 1}
    assert extra["weather_station_last_observation_timestamp_seconds"][CASA] == 1577836800.0


def test_tache_en_echec_publie_success_0(monkeypatch):
    sent = {}
    monkeypatch.setattr(tasks, "publish_task_metrics", lambda **kw: sent.update(kw))

    @tasks.monitor_task("extract")
    def boom():
        raise ValueError("panne simulée")

    try:
        boom()
    except ValueError:
        pass
    assert sent["success"] is False and sent["task_name"] == "extract"


def test_publication_metriques_format(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        metrics, "push_to_gateway",
        lambda url, job, grouping_key, registry, timeout: captured.update(
            job=job, key=grouping_key, text=generate_latest(registry).decode()),
    )
    metrics.publish_task_metrics(
        "transform", 1.5, True,
        {"weather_rows_rejected": 4, "weather_station_rows": {"A": 10, "B": 20}},
    )
    assert captured["job"] == "weather_pipeline" and captured["key"] == {"task": "transform"}
    assert "weather_task_success 1.0" in captured["text"]
    assert "weather_rows_rejected 4.0" in captured["text"]
    assert 'weather_station_rows{station="B"} 20.0' in captured["text"]


def test_panne_pushgateway_ne_casse_pas_le_pipeline(monkeypatch):
    def refuse(*a, **k):
        raise ConnectionError("pushgateway injoignable")
    monkeypatch.setattr(metrics, "push_to_gateway", refuse)
    metrics.publish_task_metrics("load", 0.5, True, {"weather_rows_loaded": 1})  # ne lève pas


def test_download_force_le_retelechargement_et_publie_echec(tmp_path, monkeypatch):
    """Réseau coupé : la tâche échoue, publie success=0 et garde les anciens fichiers."""
    calls, sent = [], {}
    def fake_download(station, dest, force=False):
        calls.append(force)
        raise ConnectionError("réseau coupé")
    monkeypatch.setattr(tasks, "download_noaa", fake_download)
    monkeypatch.setattr(tasks, "RAW_DIR", tmp_path)
    monkeypatch.setattr(tasks, "STATIONS", {"MO000060156": "NOUASSEUR"})
    monkeypatch.setattr(tasks, "publish_task_metrics", lambda **kw: sent.update(kw))
    try:
        tasks.task_download()
    except RuntimeError:
        pass
    assert calls == [True]                 # force=True
    assert sent["success"] is False and sent["task_name"] == "download"
