"""Raw log ingestion, regex parsing, timestamp normalization, and anomaly filtering."""

from __future__ import annotations

import logging
import os
import re
from typing import Iterable

import pandas as pd

logger = logging.getLogger("autoetl.parser")

ANOMALY_LEVELS: tuple[str, ...] = ("WARN", "ERROR")
PARSED_COLUMNS: list[str] = [
    "event_time",
    "level",
    "service",
    "message",
    "source_file",
    "line_number",
]

LEVEL_ALIASES: dict[str, str] = {
    "WARNING": "WARN",
}

# Matches standard structured server log lines, e.g.:
#   2026-12-01 10:15:23,456 ERROR [auth-service] - Failed login attempt
#   2026-12-01T10:15:23Z WARN [db-pool] Pool saturation reached 90%
LOG_LINE_PATTERN = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"
    r"(?:[.,]\d{1,6})?(?:Z|[+-]\d{2}:?\d{2})?)\s+"
    r"\[?(?P<level>DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL)\]?\s+"
    r"\[(?P<service>[^\]]+)\]\s*(?:-\s*)?(?P<message>.+?)\s*$"
)

_COMMA_FRACTION_RE = re.compile(r",(\d+)")


def discover_log_files(log_path: str) -> list[str]:
    """Resolve a single log file or recursively collect .log files from a directory."""
    if not os.path.exists(log_path):
        raise FileNotFoundError(f"Log path does not exist: {log_path}")

    if os.path.isfile(log_path):
        return [log_path]

    discovered: list[str] = []
    for root, _, filenames in os.walk(log_path):
        for name in sorted(filenames):
            if name.endswith(".log"):
                discovered.append(os.path.join(root, name))

    if not discovered:
        logger.warning("No .log files found inside directory: %s", log_path)
    return discovered


def _normalize_timestamp_string(raw_ts: str) -> str:
    return _COMMA_FRACTION_RE.sub(r".\1", raw_ts.strip())


def parse_logs(
    log_path: str,
    anomaly_levels: Iterable[str] = ANOMALY_LEVELS,
) -> pd.DataFrame:
    """Parse log file(s) into a cleaned DataFrame filtered to anomaly levels.

    Args:
        log_path: Path to a raw log file or directory containing ``.log`` files.
        anomaly_levels: Log severity levels retained after parsing (default: WARN, ERROR).

    Returns:
        A ``pandas.DataFrame`` with columns ``PARSED_COLUMNS`` and UTC ``event_time``.
    """
    target_levels = {lvl.strip().upper() for lvl in anomaly_levels}
    files = discover_log_files(log_path)

    raw_records: list[dict[str, object]] = []
    total_lines = 0
    malformed_lines = 0

    for filepath in files:
        source_name = os.path.basename(filepath)
        with open(filepath, "r", encoding="utf-8", errors="replace") as handle:
            for line_number, line in enumerate(handle, start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                total_lines += 1
                match = LOG_LINE_PATTERN.match(stripped)
                if not match:
                    malformed_lines += 1
                    logger.debug(
                        "Skipping malformed log line %s:%d: %r",
                        source_name,
                        line_number,
                        stripped,
                    )
                    continue

                raw_level = match.group("level").upper()
                normalized_level = LEVEL_ALIASES.get(raw_level, raw_level)

                raw_records.append(
                    {
                        "event_time": _normalize_timestamp_string(
                            match.group("timestamp")
                        ),
                        "level": normalized_level,
                        "service": match.group("service").strip(),
                        "message": match.group("message").strip(),
                        "source_file": source_name,
                        "line_number": line_number,
                    }
                )

    if malformed_lines:
        logger.warning(
            "Skipped %d malformed line(s) out of %d non-empty lines.",
            malformed_lines,
            total_lines,
        )

    if not raw_records:
        return pd.DataFrame(columns=PARSED_COLUMNS)

    df = pd.DataFrame(raw_records, columns=PARSED_COLUMNS)

    # Transform timestamp strings into timezone-aware UTC datetimes
    df["event_time"] = pd.to_datetime(
        df["event_time"], format="mixed", utc=True, errors="coerce"
    )
    invalid_ts_mask = df["event_time"].isna()
    if invalid_ts_mask.any():
        logger.warning(
            "Dropping %d record(s) with unparseable timestamps.",
            int(invalid_ts_mask.sum()),
        )
        df = df.loc[~invalid_ts_mask].copy()

    # Filter strictly to anomaly severities (e.g., WARN and ERROR)
    anomalies_df = (
        df.loc[df["level"].isin(target_levels)]
        .sort_values(["event_time", "source_file", "line_number"], kind="stable")
        .reset_index(drop=True)
    )

    logger.info(
        "Parsed %d valid lines across %d file(s); retained %d anomaly record(s) (%s).",
        len(df),
        len(files),
        len(anomalies_df),
        ", ".join(sorted(target_levels)),
    )
    return anomalies_df
