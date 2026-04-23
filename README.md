# Spark JDBC MSSQL Examples

PySpark learning project that reads nested JSON-style TV show data, performs basic transformations, writes CSV report outputs, and optionally loads the transformed data into Microsoft SQL Server through JDBC.

## What This Project Shows

- PySpark JSON ingestion with an explicit schema
- Basic transformations and date parsing
- Filtering and report output generation
- Optional JDBC write into Microsoft SQL Server
- Configuration through environment variables instead of hardcoded credentials
- Local sample data for quick testing without a database

## Project Structure

```text
src/spark_jdbc_mssql_examples/
  config.py
  tv_shows_pipeline.py
data/
  tv_shows_sample.json
docs/
.env.example
requirements.txt
```

## Run Locally Without MSSQL

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=src python -m spark_jdbc_mssql_examples.tv_shows_pipeline
```

This creates CSV report folders under `output/`.

## Run With MSSQL JDBC

Create a local `.env` file from `.env.example`, then export the values:

```bash
export MSSQL_JDBC_URL="jdbc:sqlserver://localhost:1433;databaseName=flights_db;encrypt=true;trustServerCertificate=true"
export MSSQL_TABLE="dbo.tv_shows"
export MSSQL_USER="sa"
export MSSQL_PASSWORD="your_local_password"
export MSSQL_JAR_PATH="/path/to/mssql-jdbc.jar"
PYTHONPATH=src python -m spark_jdbc_mssql_examples.tv_shows_pipeline --write-jdbc
```

## Interview Summary

This project demonstrates practical Spark batch processing patterns: reading semi-structured data, applying transformations, producing analytical outputs, and preparing a JDBC write path into Microsoft SQL Server.

## Security Note

The original learning scripts used local default credentials. This portfolio version keeps the same learning goal but uses environment variables to avoid committing credentials.
