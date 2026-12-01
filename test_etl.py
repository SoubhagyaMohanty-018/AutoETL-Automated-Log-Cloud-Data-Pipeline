"""Unit and integration tests for AutoETL."""

from __future__ import annotations

import gzip
import json
import logging
import os
import sys
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from botocore.exceptions import ClientError
from sqlalchemy import inspect

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from etl.loader import (
    LogAnomaly,
    get_engine,
    init_db,
    load_anomalies,
    query_anomalies,
    resolve_database_uri,
)
from etl.parser import PARSED_COLUMNS, parse_logs
from etl.s3_backup import backup_daily_summaries, generate_daily_summaries
from main import run_pipeline

SAMPLE_LOG = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "sample_logs", "server.log")
)


# ---------------------------------------------------------------------------
# Regex Parsing & Anomaly Filtering Tests
# ---------------------------------------------------------------------------


def test_parse_sample_logs_filters_anomalies_and_normalizes_timestamps():
    df = parse_logs(SAMPLE_LOG)

    assert list(df.columns) == PARSED_COLUMNS
    # sample_logs/server.log has 6 anomalies: 3 WARN (incl. 1 WARNING) + 3 ERROR
    assert len(df) == 6
    assert set(df["level"].unique()) == {"WARN", "ERROR"}
    assert "INFO" not in set(df["level"])
    assert "DEBUG" not in set(df["level"])

    # Verify timestamps are timezone-aware UTC datetimes sorted chronologically
    assert pd.api.types.is_datetime64_any_dtype(df["event_time"])
    assert str(df["event_time"].dt.tz) == "UTC"
    assert df["event_time"].is_monotonic_increasing
    assert (df["source_file"] == "server.log").all()


def test_parse_logs_directory_discovery_and_malformed_handling(tmp_path):
    log_dir = tmp_path / "logs"
    sub_dir = log_dir / "nested"
    sub_dir.mkdir(parents=True)

    (log_dir / "a.log").write_text(
        "\n".join(
            [
                "2026-12-01 01:00:00,100 INFO [web] - Healthy",
                "2026-12-01 01:05:00,200 ERROR [web] - Unhandled 500",
                "corrupted line without valid format",
            ]
        ),
        encoding="utf-8",
    )
    (sub_dir / "b.log").write_text(
        "2026-12-01T02:00:00Z WARNING [worker] - Queue lag detected\n",
        encoding="utf-8",
    )
    (log_dir / "ignored.txt").write_text(
        "2026-12-01 03:00:00 ERROR [ignored] - Should not be read\n",
        encoding="utf-8",
    )

    df = parse_logs(str(log_dir))
    assert len(df) == 2
    assert list(df["source_file"]) == ["a.log", "b.log"]
    assert list(df["level"]) == ["ERROR", "WARN"]


def test_parse_logs_empty_when_only_info_lines(tmp_path):
    log_file = tmp_path / "clean.log"
    log_file.write_text(
        "2026-12-01 09:00:00,000 INFO [app] - Everything nominal\n",
        encoding="utf-8",
    )
    df = parse_logs(str(log_file))
    assert df.empty
    assert list(df.columns) == PARSED_COLUMNS


def test_parse_logs_missing_path_raises():
    with pytest.raises(FileNotFoundError):
        parse_logs("/nonexistent/path/server.log")


# ---------------------------------------------------------------------------
# Database Loader, Indexes, Fallback & ACID Transaction Tests
# ---------------------------------------------------------------------------


def test_database_uri_resolution_mysql_and_sqlite_fallback(monkeypatch, tmp_path):
    monkeypatch.delenv("MYSQL_URI", raising=False)
    sqlite_target = str(tmp_path / "fallback.db")
    uri, backend = resolve_database_uri(sqlite_path=sqlite_target)
    assert backend == "sqlite"
    assert uri.startswith("sqlite:///")

    mysql_uri, mysql_backend = resolve_database_uri(
        mysql_uri="mysql://etl:secret@db.internal:3306/logs"
    )
    assert mysql_backend == "mysql"
    assert mysql_uri == "mysql+pymysql://etl:secret@db.internal:3306/logs"


def test_loader_creates_indexes_and_inserts_with_acid_transaction(tmp_path):
    db_file = tmp_path / "etl_test.db"
    engine = get_engine(sqlite_path=str(db_file))
    init_db(engine)

    # Verify required indexes on level and event_time exist
    inspector = inspect(engine)
    indexes = inspector.get_indexes("log_anomalies")
    indexed_columns = {
        col for idx in indexes for col in idx.get("column_names", [])
    }
    assert {"level", "event_time"}.issubset(indexed_columns)

    df = parse_logs(SAMPLE_LOG)
    inserted = load_anomalies(df, engine=engine)
    assert inserted == 6

    # Historical lookup filtered by level and time window
    errors_dec1 = query_anomalies(
        engine=engine,
        level="ERROR",
        start_time=datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 12, 1, 23, 59, 59, tzinfo=timezone.utc),
    )
    assert len(errors_dec1) == 2
    assert all(row["level"] == "ERROR" for row in errors_dec1)
    engine.dispose()


def test_loader_acid_transaction_rolls_back_on_failure(tmp_path):
    db_file = tmp_path / "rollback.db"
    engine = get_engine(sqlite_path=str(db_file))
    init_db(engine)

    # Second row violates NOT NULL / bad type at ORM flush time when message=None
    df = pd.DataFrame(
        [
            {
                "event_time": pd.Timestamp("2026-12-01T10:00:00Z"),
                "level": "ERROR",
                "service": "auth",
                "message": "Valid first row",
                "source_file": "server.log",
                "line_number": 1,
            },
            {
                "event_time": pd.Timestamp("2026-12-01T10:05:00Z"),
                "level": "ERROR",
                "service": "auth",
                "message": "Second row",
                "source_file": "server.log",
                "line_number": "not-an-int",
            },
        ]
    )

    with pytest.raises(ValueError):
        load_anomalies(df, engine=engine)

    assert query_anomalies(engine) == []
    engine.dispose()


# ---------------------------------------------------------------------------
# Compressed JSON Summary & S3 Backup / Local Fallback Tests
# ---------------------------------------------------------------------------


def test_daily_json_gz_summaries_and_local_fallback(monkeypatch, tmp_path):
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_BUCKET_NAME"):
        monkeypatch.delenv(key, raising=False)

    df = parse_logs(SAMPLE_LOG)
    backup_dir = tmp_path / "backups"
    result = backup_daily_summaries(df, backup_dir=str(backup_dir))

    assert result["mode"] == "local"
    assert result["s3_uris"] == []
    assert len(result["local_files"]) == 2  # 2026-11-30 and 2026-12-01

    nov30_path = backup_dir / "anomalies_2026-11-30.json.gz"
    dec01_path = backup_dir / "anomalies_2026-12-01.json.gz"
    assert nov30_path.exists()
    assert dec01_path.exists()

    with gzip.open(dec01_path, "rt", encoding="utf-8") as gz_handle:
        summary = json.load(gz_handle)

    assert summary["date"] == "2026-12-01"
    assert summary["total_anomalies"] == 3
    assert summary["counts_by_level"] == {"ERROR": 2, "WARN": 1}
    assert len(summary["records"]) == 3


def test_s3_upload_success_and_structured_exception_logging(
    monkeypatch, tmp_path, caplog
):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIATESTKEY")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret-test-key")
    monkeypatch.setenv("S3_BUCKET_NAME", "autoetl-test-bucket")

    df = parse_logs(SAMPLE_LOG)
    backup_dir = tmp_path / "s3_stage"

    mock_s3 = MagicMock()
    with patch("etl.s3_backup.boto3.client", return_value=mock_s3) as client_factory:
        ok_result = backup_daily_summaries(df, backup_dir=str(backup_dir))

    client_factory.assert_called_once_with("s3", region_name=None)
    assert ok_result["mode"] == "s3"
    assert len(ok_result["s3_uris"]) == 2
    assert mock_s3.upload_file.call_count == 2

    # Now simulate an S3 ClientError and verify structured exception logging
    failing_s3 = MagicMock()
    failing_s3.upload_file.side_effect = ClientError(
        error_response={"Error": {"Code": "AccessDenied", "Message": "Forbidden"}},
        operation_name="PutObject",
    )

    with caplog.at_level(logging.ERROR, logger="autoetl.s3_backup"):
        with patch("etl.s3_backup.boto3.client", return_value=failing_s3):
            fail_result = backup_daily_summaries(df, backup_dir=str(backup_dir))

    assert fail_result["mode"] == "s3_partial"
    assert len(fail_result["failed_files"]) == 2
    assert any("S3 upload failed" in rec.message for rec in caplog.records)


def test_end_to_end_pipeline_smoke(monkeypatch, tmp_path):
    for key in (
        "MYSQL_URI",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "S3_BUCKET_NAME",
    ):
        monkeypatch.delenv(key, raising=False)

    db_file = tmp_path / "pipeline.db"
    backup_dir = tmp_path / "pipeline_backups"

    summary = run_pipeline(
        log_path=SAMPLE_LOG,
        backup_dir=str(backup_dir),
        sqlite_path=str(db_file),
    )
    assert summary["anomalies_parsed"] == 6
    assert summary["records_loaded"] == 6
    assert summary["backup"]["mode"] == "local"
    assert len(summary["backup"]["local_files"]) == 2
