#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://localhost:8083}"
CONNECTOR_NAME="olist-source-postgres-connector"

if curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" >/dev/null 2>&1; then
  echo "Debezium connector '${CONNECTOR_NAME}' already registered at ${CONNECT_URL}."
else
  echo "Registering Debezium PostgreSQL CDC connector at ${CONNECT_URL}..."
  curl -sS -X POST "${CONNECT_URL}/connectors" \
    -H "Content-Type: application/json" \
    --data @debezium/register_postgres_connector.json
  echo ""
fi

echo "Connector status:"
curl -sS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status"
echo ""
