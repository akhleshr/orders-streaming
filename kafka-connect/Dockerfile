# Kafka Connect with the Snowflake connector (v4, Snowpipe Streaming).
FROM confluentinc/cp-kafka-connect:7.8.2
# Confluent Hub package includes what key-pair sign-in needs.
RUN confluent-hub install --no-prompt snowflakeinc/snowflake-kafka-connector:latest
