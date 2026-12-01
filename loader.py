"""SQLAlchemy persistence layer supporting MySQL (pymysql) with SQLite fallback."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from sqlalchemy import (
    DateTime,
    Engine,
    Index,
    Integer,
    String,
    Text,
    create_engine,
    select,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

logger = logging.getLogger("autoetl.loader")


class Base(DeclarativeBase):
    """Declarative base for AutoETL relational models."""


class LogAnomaly(Base):
    """Relational table storing cleaned WARN/ERROR log anomalies."""

    __tablename__ = "log_anomalies"
    __table_args__ = (
        Index("idx_log_anomalies_level", "level"),
        Index("idx_log_anomalies_event_time", "event_time"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    level: Mapped[str] = mapped_column(String(16), nullable=False)
    service: Mapped[str] = mapped_column(String(128), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    source_file: Mapped[str] = mapped_column(String(255), nullable=False)
    line_number: Mapped[int] = mapped_column(Integer, nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    def to_dict(self) -> dict[str, Any]:
        """Serialize ORM row to a JSON-friendly dictionary."""
        return {
            "id": self.id,
            "event_time": self.event_time.isoformat() if self.event_time else None,
            "level": self.level,
            "service": self.service,
            "message": self.message,
            "source_file": self.source_file,
            "line_number": self.line_number,
            "ingested_at": self.ingested_at.isoformat() if self.ingested_at else None,
        }


def resolve_database_uri(
    mysql_uri: str | None = None,
    sqlite_path: str | None = None,
) -> tuple[str, str]:
    """Return ``(sqlalchemy_uri, backend_name)`` using MySQL or SQLite fallback."""
    configured_mysql = (
        mysql_uri if mysql_uri is not None else os.getenv("MYSQL_URI", "")
    ).strip()

    if configured_mysql:
        if configured_mysql.startswith("mysql://"):
            configured_mysql = "mysql+pymysql://" + configured_mysql[len("mysql://") :]
        return configured_mysql, "mysql"

    resolved_sqlite = (
        sqlite_path
        if sqlite_path is not None
        else os.getenv("SQLITE_DB_PATH", "autoetl.db")
    ).strip()
    if resolved_sqlite == ":memory:":
        return "sqlite:///:memory:", "sqlite"
    return f"sqlite:///{os.path.abspath(resolved_sqlite)}", "sqlite"


def get_engine(
    mysql_uri: str | None = None,
    sqlite_path: str | None = None,
    echo: bool = False,
) -> Engine:
    """Create a SQLAlchemy Engine configured for MySQL (pymysql) or SQLite fallback."""
    uri, backend = resolve_database_uri(mysql_uri=mysql_uri, sqlite_path=sqlite_path)
    if backend == "mysql":
        logger.info("Connecting to MySQL database via pymysql.")
        return create_engine(uri, echo=echo, pool_pre_ping=True, future=True)

    logger.info("MYSQL_URI not set; falling back to SQLite database (%s).", uri)
    return create_engine(
        uri,
        echo=echo,
        connect_args={"check_same_thread": False},
        future=True,
    )


def init_db(engine: Engine) -> None:
    """Create all tables and indexes if they do not already exist."""
    Base.metadata.create_all(bind=engine)


def _to_utc_datetime(value: Any) -> datetime:
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
    elif isinstance(value, datetime):
        dt = value
    else:
        dt = pd.to_datetime(value, utc=True).to_pydatetime()

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def load_anomalies(df: pd.DataFrame, engine: Engine) -> int:
    """Insert cleaned anomaly rows into ``log_anomalies`` inside an ACID transaction.

    Uses ``with session.begin():`` so the entire batch commits atomically or rolls
    back completely on any error.
    """
    if df.empty:
        logger.info("No anomaly records to load into the database.")
        return 0

    ingested_at = datetime.now(timezone.utc)
    records = [
        LogAnomaly(
            event_time=_to_utc_datetime(row["event_time"]),
            level=str(row["level"]),
            service=str(row["service"]),
            message=str(row["message"]),
            source_file=str(row["source_file"]),
            line_number=int(row["line_number"]),
            ingested_at=ingested_at,
        )
        for row in df.to_dict(orient="records")
    ]

    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with session_factory() as session:
            with session.begin():
                session.add_all(records)
    except Exception:
        logger.exception(
            "ACID transaction failed while loading %d anomaly record(s); rolled back.",
            len(records),
        )
        raise

    logger.info(
        "Committed %d anomaly record(s) into '%s'.",
        len(records),
        LogAnomaly.__tablename__,
    )
    return len(records)


def query_anomalies(
    engine: Engine,
    level: str | None = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Query historical anomalies leveraging indexed ``level`` and ``event_time``."""
    stmt = select(LogAnomaly)
    if level is not None:
        stmt = stmt.where(LogAnomaly.level == level.strip().upper())
    if start_time is not None:
        stmt = stmt.where(LogAnomaly.event_time >= _to_utc_datetime(start_time))
    if end_time is not None:
        stmt = stmt.where(LogAnomaly.event_time <= _to_utc_datetime(end_time))

    stmt = stmt.order_by(LogAnomaly.event_time.desc(), LogAnomaly.id.desc()).limit(limit)

    with Session(engine) as session:
        rows = session.scalars(stmt).all()
        return [row.to_dict() for row in rows]
