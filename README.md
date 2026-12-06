# FinGuard_Stream — Kafka consumer (Databricks side)

Kafka streaming project: reads credit-card and flight events from Confluent Cloud Kafka (cluster_0) into Databricks using PySpark batch reads on serverless compute. Credentials are pulled from a Databricks secret scope — nothing sensitive is stored in this repo.

## Files

1. notebooks/01_kafka_credit_card.py — Reads topic `Credit_card_transactions` (6 partitions) from Confluent Cloud. Connects with SASL_SSL/PLAIN, credentials from `dbutils.secrets` scope `finguard`. Parses messages with from_json, inspects counts/partitions/offsets.

2. notebooks/02_kafka_flights.py — Same flow for topic `flight_events`: reads, authenticates, parses flight status/delay events with from_json.

3. kafka.md — End-to-end Kafka setup steps: Confluent cluster_0 creation, both topics, API key/secret handling, client notebook code flow, gotchas fixed (subscribe option, kafkashaded JAAS f-string), and a reference object map.

4. scope-secret-apkey-readme.md — Databricks secret scope `finguard` guide: CLI commands to add, verify, and rotate the Confluent API key/secret; includes the verified Windows CLI setup (v1.30.0, winget, profile dbc-cce953ec-20db).

## Producer

The producer application that sends the event streams into Kafka is maintained separately — refer to the `finguard-kafka` repository.
