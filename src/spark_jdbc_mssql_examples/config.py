from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class JdbcConfig:
    url: str
    table: str
    user: str
    password: str
    driver: str
    jar_path: str | None = None


def load_jdbc_config() -> JdbcConfig:
    """Load JDBC settings from environment variables."""
    return JdbcConfig(
        url=os.environ.get(
            "MSSQL_JDBC_URL",
            "jdbc:sqlserver://localhost:1433;databaseName=flights_db;encrypt=true;trustServerCertificate=true",
        ),
        table=os.environ.get("MSSQL_TABLE", "dbo.tv_shows"),
        user=os.environ.get("MSSQL_USER", "sa"),
        password=os.environ["MSSQL_PASSWORD"],
        driver=os.environ.get("MSSQL_DRIVER", "com.microsoft.sqlserver.jdbc.SQLServerDriver"),
        jar_path=os.environ.get("MSSQL_JAR_PATH"),
    )
