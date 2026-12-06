# Kafka Setup — Confluent Cloud to Databricks (FinGuard_Stream)

End-to-end steps followed to stream Confluent Cloud Kafka topics into Databricks with PySpark (batch reads) on serverless compute.

## 1. Confluent Cloud — create the cluster

1. Sign up / log in at https://confluent.cloud (free tier works).
2. Create a cluster:
   * Cluster name: **`cluster_0`**
   * Cloud/region: **GCP us-east1**
   * Cluster type: Basic (single-tenant-free/basic)
3. After creation, note the **Bootstrap server** from *Cluster settings → Integration → Clients*:

```
pkc-619z3.us-east1.gcp.confluent.cloud:9092
```

## 2. Create the two topics

In *cluster_0 → Topics → Create topic*:

| Topic | Partitions | Used by notebook | Notebook `json_schema` (from_json) |
| --- | --- | --- | --- |
| `Credit_card_transactions` | 6 | `01_kafka_credit_card` | `id` (string), `amount` (double) — note: `id` parsed as null in the run; actual TXN ids (e.g. `TXN270497`) are in the Kafka message **key**, so the payload key name differs from `id` |
| `flight_events` | 6 | `02_kafka_flights` | `flight_id` (string), `status` (string), `delay_minutes` (int), `timestamp` (string) — all parse successfully |

Messages were produced to these topics from an external client (e.g. Confluent UI *Messages → Produce message*, or a Python producer using `confluent_kafka`).

## 3. Create the API key & secret (client credentials)

1. In Confluent Cloud: *cluster_0 → API keys → Create key* (Global access works; cluster-scoped also fine).
2. Note the **API key** and **API secret** (secret shown only once).
3. These credentials are used for **SASL_SSL + PLAIN** authentication from the Databricks client.

> ⚠️ Credentials are **never hardcoded** in the notebooks. They live in a Databricks secret scope:

```python
api_key    = dbutils.secrets.get(scope='finguard', key='confluent_api_key')
api_secret = dbutils.secrets.get(scope='finguard', key='confluent_api_secret')
```

See [scope-secret-apkey-readme.md](./scope-secret-apkey-readme.md) for scope creation / verification / rotation commands.

## 4. Client program (notebooks) — how the credentials are used

Both notebooks (`01_kafka_credit_card`, `02_kafka_flights`) follow the same flow:

### Cell 2 — connection variables (secret-backed)

```python
bootstrap_servers = 'pkc-619z3.us-east1.gcp.confluent.cloud:9092'
topic = 'Credit_card_transactions'   # 'flight_events' in 02_kafka_flights

api_key    = dbutils.secrets.get(scope='finguard', key='confluent_api_key')
api_secret = dbutils.secrets.get(scope='finguard', key='confluent_api_secret')
```

### Cell 3 — JAAS config string (must be an f-string!)

```python
# NB: on Databricks the JAAS module is kafkashaded (shaded Kafka classes), and the
# string MUST be an f-string with password= (singular), else Confluent auth fails.
jaas_config = (
    f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{api_key}" '
    f'password="{api_secret}";'
)
```

### Cell 4 — Kafka reader

```python
kafka_df = (
    spark.read
    .format('kafka')
    .option('kafka.bootstrap.servers', bootstrap_servers)
    .option('subscribe', topic)          # NOT 'subscriber'!
    .option('kafka.security.protocol', 'SASL_SSL')
    .option('kafka.sasl.mechanism', 'PLAIN')
    .option('kafka.sasl.jaas.config', jaas_config)
    .option('startingOffsets', 'earliest')
    .option('endingOffsets', 'latest')
    .load()
)
```

### Cell 5+ — inspect and parse

* `kafka_df.count()` — total messages (e.g. 63 for `Credit_card_transactions`, 6 for `flight_events` at setup time).
* Parse the binary `value` column to JSON string, then `from_json` with an explicit schema → `parsed_batch` DataFrame.

## 5. Gotchas fixed (2026-12-03 / 06)

| Symptom | Fix |
| --- | --- |
| `subscribe` rejected on serverless | Option must be **`subscribe`**, not `subscriber` — shared/serverless rejects unknown options |
| Confluent auth failed (`Failed to create new KafkaAdminClient`) | JAAS string must be an **f-string**; a plain string passes literal `{api_key}` placeholders. Also `password=` singular |
| Credentials hardcoded in notebooks | Moved to `dbutils.secrets` lookup (scope `finguard`) — GitHub-safe |

## 6. Compute

* Serverless compute — no cluster config needed. Kafka connection is outbound SASL_SSL on port 9092.

## Reference object map

* Bootstrap: `pkc-619z3.us-east1.gcp.confluent.cloud:9092` (cluster_0, GCP us-east1)
* Topics: `Credit_card_transactions`, `flight_events` (6 partitions each)
* Credentials: scope `finguard` → `confluent_api_key` / `confluent_api_secret`
* Notebooks: `01_kafka_credit_card`, `02_kafka_flights`
* Secrets setup guide: [scope-secret-apkey-readme.md](./scope-secret-apkey-readme.md)
