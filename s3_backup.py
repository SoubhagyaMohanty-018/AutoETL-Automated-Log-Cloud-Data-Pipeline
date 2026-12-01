"""Daily compressed JSON summary generation and AWS S3 backup with local fallback."""

from __future__ import annotations

import gzip
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3
import pandas as pd
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger("autoetl.s3_backup")


def aws_credentials_configured(bucket_name: str | None = None) -> bool:
    """Return True when AWS access keys and an S3 bucket name are configured."""
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    resolved_bucket = (
        bucket_name if bucket_name is not None else os.getenv("S3_BUCKET_NAME", "")
    ).strip()
    return bool(access_key and secret_key and resolved_bucket)


def generate_daily_summaries(df: pd.DataFrame, output_dir: str) -> list[str]:
    """Group anomaly records by UTC date and write compressed ``.json.gz`` files."""
    if df.empty:
        logger.info("No anomaly records available for daily summary generation.")
        return []

    os.makedirs(output_dir, exist_ok=True)
    working = df.copy()
    working["event_time"] = pd.to_datetime(working["event_time"], utc=True)
    working["summary_date"] = working["event_time"].dt.strftime("%Y-%m-%d")

    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    generated_files: list[str] = []

    for summary_date, group in working.groupby("summary_date", sort=True):
        counts_by_level = {
            str(k): int(v) for k, v in group["level"].value_counts().items()
        }
        counts_by_service = {
            str(k): int(v) for k, v in group["service"].value_counts().items()
        }

        records: list[dict[str, Any]] = []
        for row in group.drop(columns=["summary_date"]).to_dict(orient="records"):
            event_ts = pd.to_datetime(row["event_time"], utc=True)
            records.append(
                {
                    "event_time": event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "level": str(row["level"]),
                    "service": str(row["service"]),
                    "message": str(row["message"]),
                    "source_file": str(row["source_file"]),
                    "line_number": int(row["line_number"]),
                }
            )

        payload = {
            "date": str(summary_date),
            "generated_at": generated_at,
            "total_anomalies": len(records),
            "counts_by_level": counts_by_level,
            "counts_by_service": counts_by_service,
            "records": records,
        }

        filename = f"anomalies_{summary_date}.json.gz"
        filepath = os.path.join(output_dir, filename)
        with gzip.open(filepath, mode="wt", encoding="utf-8") as gz_file:
            json.dump(payload, gz_file, indent=2)

        generated_files.append(filepath)
        logger.info(
            "Generated compressed daily summary %s (%d anomalies).",
            filepath,
            len(records),
        )

    return generated_files


def upload_files_to_s3(
    file_paths: list[str],
    bucket_name: str,
    s3_prefix: str = "autoetl/summaries",
    region_name: str | None = None,
) -> tuple[list[str], list[str]]:
    """Upload compressed summary files to AWS S3 using ``boto3``.

    Returns:
        Tuple of ``(uploaded_s3_uris, failed_local_paths)``.
    """
    resolved_region = (
        region_name if region_name is not None else os.getenv("AWS_REGION", "").strip()
    ) or None
    s3_client = boto3.client("s3", region_name=resolved_region)

    clean_prefix = s3_prefix.strip("/")
    uploaded_uris: list[str] = []
    failed_paths: list[str] = []

    for local_path in file_paths:
        filename = os.path.basename(local_path)
        s3_key = f"{clean_prefix}/{filename}" if clean_prefix else filename
        try:
            s3_client.upload_file(
                local_path,
                bucket_name,
                s3_key,
                ExtraArgs={"ContentType": "application/gzip"},
            )
            s3_uri = f"s3://{bucket_name}/{s3_key}"
            uploaded_uris.append(s3_uri)
            logger.info("Uploaded summary archive to %s.", s3_uri)
        except (BotoCoreError, ClientError, OSError) as exc:
            failed_paths.append(local_path)
            logger.exception(
                "S3 upload failed | bucket=%s key=%s local_path=%s error=%s",
                bucket_name,
                s3_key,
                local_path,
                exc,
            )

    return uploaded_uris, failed_paths


def backup_daily_summaries(
    df: pd.DataFrame,
    backup_dir: str | None = None,
    bucket_name: str | None = None,
    s3_prefix: str | None = None,
) -> dict[str, Any]:
    """Generate daily ``.json.gz`` summaries and upload to S3 or retain locally."""
    resolved_dir = (
        backup_dir
        if backup_dir is not None
        else os.getenv("LOCAL_BACKUP_DIR", "backups")
    ).strip()
    resolved_bucket = (
        bucket_name if bucket_name is not None else os.getenv("S3_BUCKET_NAME", "")
    ).strip()
    resolved_prefix = (
        s3_prefix
        if s3_prefix is not None
        else os.getenv("S3_PREFIX", "autoetl/summaries")
    ).strip()

    local_files = generate_daily_summaries(df, output_dir=resolved_dir)
    if not local_files:
        return {
            "mode": "none",
            "local_files": [],
            "s3_uris": [],
            "failed_files": [],
        }

    if not aws_credentials_configured(bucket_name=resolved_bucket):
        logger.info(
            "AWS credentials or S3_BUCKET_NAME not configured; "
            "using local folder fallback (%s).",
            os.path.abspath(resolved_dir),
        )
        return {
            "mode": "local",
            "local_files": local_files,
            "s3_uris": [],
            "failed_files": [],
        }

    s3_uris, failed_files = upload_files_to_s3(
        file_paths=local_files,
        bucket_name=resolved_bucket,
        s3_prefix=resolved_prefix,
    )
    return {
        "mode": "s3" if not failed_files else "s3_partial",
        "local_files": local_files,
        "s3_uris": s3_uris,
        "failed_files": failed_files,
    }
