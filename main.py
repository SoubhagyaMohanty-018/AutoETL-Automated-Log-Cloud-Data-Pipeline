"""AutoETL – Automated Log & Cloud Data Pipeline entrypoint."""

from __future__ import annotations

import argparse
import logging
import os
from typing import Any

from etl.loader import get_engine, init_db, load_anomalies
from etl.parser import parse_logs
from etl.s3_backup import backup_daily_summaries

logger = logging.getLogger("autoetl.main")


def configure_logging(level: str | None = None) -> logging.Logger:
    """Configure structured logging for the AutoETL pipeline."""
    root_logger = logging.getLogger("autoetl")
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    root_logger.setLevel(getattr(logging, resolved_level, logging.INFO))

    if not root_logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        handler = logging.StreamHandler()
        handler.setFormatter(formatter)
        root_logger.addHandler(handler)

    return root_logger


def run_pipeline(
    log_path: str | None = None,
    backup_dir: str | None = None,
    mysql_uri: str | None = None,
    sqlite_path: str | None = None,
) -> dict[str, Any]:
    """Execute the full Extract -> Transform -> Load -> Backup pipeline."""
    default_log_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "sample_logs", "server.log"
    )
    resolved_log_path = (
        log_path
        if log_path is not None
        else os.getenv("LOG_SOURCE_PATH", default_log_path)
    )

    logger.info("Starting AutoETL pipeline (source=%s).", resolved_log_path)

    # 1. Extract & Transform: parse raw logs via re/os and filter WARN/ERROR into DataFrame
    anomalies_df = parse_logs(resolved_log_path)

    # 2. Load: ACID transactional batch insert via SQLAlchemy (MySQL or SQLite fallback)
    engine = get_engine(mysql_uri=mysql_uri, sqlite_path=sqlite_path)
    init_db(engine)
    loaded_count = load_anomalies(anomalies_df, engine=engine)
    engine.dispose()

    # 3. Backup: compressed daily .json.gz summaries -> S3 or local folder fallback
    backup_result = backup_daily_summaries(anomalies_df, backup_dir=backup_dir)

    summary = {
        "source_path": resolved_log_path,
        "anomalies_parsed": int(len(anomalies_df)),
        "records_loaded": loaded_count,
        "backup": backup_result,
    }
    logger.info(
        "AutoETL pipeline finished: parsed=%d loaded=%d backup_mode=%s.",
        summary["anomalies_parsed"],
        summary["records_loaded"],
        backup_result["mode"],
    )
    return summary


def main() -> int:
    """CLI entrypoint for running AutoETL."""
    configure_logging()
    parser = argparse.ArgumentParser(
        description="AutoETL – Automated Log & Cloud Data Pipeline"
    )
    parser.add_argument(
        "--log-path",
        default=None,
        help="Path to raw log file or directory (default: sample_logs/server.log)",
    )
    parser.add_argument(
        "--backup-dir",
        default=None,
        help="Local directory for daily .json.gz summaries (default: ./backups)",
    )
    parser.add_argument(
        "--mysql-uri",
        default=None,
        help="Optional SQLAlchemy MySQL URI (mysql+pymysql://...)",
    )
    parser.add_argument(
        "--sqlite-path",
        default=None,
        help="SQLite fallback database path (default: autoetl.db)",
    )
    args = parser.parse_args()

    run_pipeline(
        log_path=args.log_path,
        backup_dir=args.backup_dir,
        mysql_uri=args.mysql_uri,
        sqlite_path=args.sqlite_path,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
