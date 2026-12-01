# AutoETL – Automated Log & Cloud Data Pipeline

AutoETL is a modular Python ETL pipeline that ingests raw server log files, filters `WARN` and `ERROR` anomalies into a normalized `pandas` DataFrame, loads records atomically into MySQL (via `pymysql` + SQLAlchemy with automatic SQLite fallback), and archives daily compressed `.json.gz` summaries to AWS S3 (with local folder fallback).

## Key Features

- **Regex Log Parser & Anomaly Filter (`etl/parser.py`)**: Discovers single log files or directories via `os`, parses timestamps, severities, services, and messages using `re`, normalizes `event_time` to UTC, and filters to `WARN` and `ERROR` anomalies in a `pandas.DataFrame`.
- **ACID Relational Loader (`etl/loader.py`)**: Uses SQLAlchemy (`with session.begin():`) for atomic batch inserts into `log_anomalies`, with dedicated database indexes on `level` and `event_time` for fast historical error lookups. Automatically falls back to SQLite if `MYSQL_URI` is unset.
- **Compressed Cloud Archival (`etl/s3_backup.py`)**: Generates daily `.json.gz` summary archives using `json` and `gzip`, uploads them to AWS S3 via `boto3` with structured exception logging, and falls back to a local directory when AWS credentials are absent.

## Project Structure

```text
autoetl/
├── etl/
│   ├── __init__.py
│   ├── parser.py           # os + re + pandas log extraction & anomaly filtering
│   ├── loader.py           # SQLAlchemy ORM, indexes, ACID session.begin(), MySQL/SQLite
│   └── s3_backup.py        # Daily .json.gz summaries + boto3 S3 upload / local fallback
├── main.py                 # CLI & pipeline orchestrator
├── sample_logs/
│   └── server.log          # Sample multi-service log input
├── tests/
│   └── test_etl.py         # pytest unit & integration tests
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Quickstart

```bash
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
python main.py
```

By default (with `MYSQL_URI` and AWS credentials unset), AutoETL reads `sample_logs/server.log`, stores anomalies in `autoetl.db`, and writes daily `.json.gz` summaries into `backups/`.

### CLI Options

```bash
python main.py --log-path sample_logs/server.log --backup-dir backups
```

## Running Tests

```bash
pytest -v
```
