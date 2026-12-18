#!/usr/bin/env bash
# Registers (or updates) the Snowflake sink connector in local Kafka Connect.
# Reads the private key from keys/rsa_key.p8; nothing secret is stored in Git.
set -euo pipefail
cd "$(dirname "$0")/.."

ACCOUNT="${SNOWFLAKE_ACCOUNT:?Set SNOWFLAKE_ACCOUNT (see .env.example and README), then: set -a && source .env && set +a}"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
NAME="ORDERS_SNOWFLAKE_SINK"
KEY=$(grep -v -- '-----' keys/rsa_key.p8 | tr -d '\n')

curl -sS -X PUT "$CONNECT_URL/connectors/$NAME/config" \
  -H "Content-Type: application/json" \
  -d @- <<JSON
{
  "connector.class": "com.snowflake.kafka.connector.SnowflakeStreamingSinkConnector",
  "topics": "orders",
  "snowflake.topic2table.map": "orders:RAW_ORDER_EVENTS",
  "snowflake.url.name": "${ACCOUNT}.snowflakecomputing.com:443",
  "snowflake.user.name": "KAFKA_CONNECTOR_USER",
  "snowflake.role.name": "KAFKA_CONNECTOR_ROLE",
  "snowflake.private.key": "${KEY}",
  "snowflake.database.name": "ORDERS_STREAMING",
  "snowflake.schema.name": "BRONZE",
  "snowflake.enable.schematization": "false",
  "snowflake.streaming.validate.compatibility.with.classic": "false",
  "key.converter": "org.apache.kafka.connect.storage.StringConverter",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
  "tasks.max": "1"
}
JSON
echo
echo "Status:"
sleep 5
curl -sS "$CONNECT_URL/connectors/$NAME/status"
echo
