"""Controlled connection boundary for the authoritative local work database.

The isolated candidate reads only connection settings supplied by the systemd
EnvironmentFile boundary; it never reads secrets from copied configuration.
"""
from __future__ import annotations

import os
from typing import Any

import pymysql

LOCAL_DATABASE = "work_local"
LOCAL_SCHEMA_OPT_IN = "WORK_DB_ALLOW_LOCAL"
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def db_config() -> dict[str, Any]:
    """Resolve the protected local connection and reject every non-local target."""
    values = dict(os.environ)

    def pick(primary: str, legacy: str, default: str = "") -> str:
        return str(values.get(primary) or values.get(legacy) or default)

    config: dict[str, Any] = {
        "host": pick("WORK_DB_HOST", "LEGACY_WORK_DB_HOST"),
        "port": int(pick("WORK_DB_PORT", "LEGACY_WORK_DB_PORT", "3306")),
        "user": pick("WORK_DB_USER", "LEGACY_WORK_DB_USER", ""),
        "password": pick("WORK_DB_PASSWORD", "LEGACY_WORK_DB_PASSWORD", ""),
        "database": pick("WORK_DB_DATABASE", "LEGACY_WORK_DB_DATABASE", ""),
    }
    if not config["host"]:
        config["host"] = pick("ROSTER_DB_HOST", "ROSTER_DB_HOST")
    if not config["user"]:
        config["user"] = pick("ROSTER_DB_USER", "ROSTER_DB_USER")
    if not config["password"]:
        config["password"] = pick("ROSTER_DB_PASSWORD", "ROSTER_DB_PASSWORD")
    if not config["database"]:
        config["database"] = pick("ROSTER_DB_DATABASE", "ROSTER_DB_DATABASE")
    if config["database"] != LOCAL_DATABASE:
        raise ValueError("local database required")
    if values.get(LOCAL_SCHEMA_OPT_IN) != "1" or config["host"].lower() not in LOCAL_HOSTS:
        raise ValueError("local database required")
    if not config["host"] or not config["user"]:
        raise RuntimeError("missing local work database connection settings")
    return config


def connect():
    """Open a bounded read connection for the neutral Work Adapter."""
    return pymysql.connect(
        **db_config(),
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=8,
        read_timeout=15,
        write_timeout=15,
        autocommit=True,
    )
