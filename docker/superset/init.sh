#!/bin/sh
set -e

superset db upgrade
superset fab create-admin \
  --username "$SUPERSET_ADMIN_USERNAME" \
  --password "$SUPERSET_ADMIN_PASSWORD" \
  --firstname Superset --lastname Admin \
  --email admin@bank.local
superset init
superset set-database-uri \
  --database_name "Gold (DuckDB)" \
  --uri "duckdb:////opt/warehouse/warehouse.duckdb?access_mode=read_only"
