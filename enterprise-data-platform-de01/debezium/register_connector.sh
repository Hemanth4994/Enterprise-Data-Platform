#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://localhost:8083}"
echo "Registering Debezium PostgreSQL CDC connector at ${CONNECT_URL}..."
curl -sS -X POST "${CONNECT_URL}/connectors"   -H "Content-Type: application/json"   --data @debezium/register_postgres_connector.json
echo ""
echo "Connector status:"
curl -sS "${CONNECT_URL}/connectors/olist-source-postgres-connector/status"
echo ""
