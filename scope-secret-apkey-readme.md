# Confluent Kafka credentials — Databricks secret scope setup

The notebooks in this repo pull Confluent Cloud credentials from a Databricks secret scope named `finguard` (never hardcoded):

```python
api_key = dbutils.secrets.get(scope='finguard', key='confluent_api_key')
api_secret = dbutils.secrets.get(scope='finguard', key='confluent_api_secret')
```

## 1. Add (create scope + set secrets)

Replace `<...>` placeholders entirely with your real values.

```bash
# create the scope (once)
databricks secrets create-scope finguard

# set secrets (values visible in shell history)
databricks secrets put-secret finguard confluent_api_key --string-value '<CONFLUENT_API_KEY>'
databricks secrets put-secret finguard confluent_api_secret --string-value '<CONFLUENT_API_SECRET>'

# safer: omit --string-value to be prompted interactively (no shell history)
databricks secrets put-secret finguard confluent_api_key
databricks secrets put-secret finguard confluent_api_secret
```

## 2. Verify

```bash
# list keys in the scope (values are never shown)
databricks secrets list-secrets finguard

# check access control
databricks secrets get-acl finguard <your_email>
```

Or in a notebook cell:

```python
# returns a redacted {{finguard/confluent_api_key}} string if the lookup succeeds
dbutils.secrets.get(scope='finguard', key='confluent_api_key')
```

## 3. Rotate the key

1. Create a new API key in Confluent Cloud, delete the old one.
2. Re-run:

```bash
databricks secrets put-secret finguard confluent_api_key --string-value '<NEW_CONFLUENT_API_KEY>'
databricks secrets put-secret finguard confluent_api_secret --string-value '<NEW_CONFLUENT_API_SECRET>'
```

## 4. Working Windows setup (verified 06 Dec 2026)

Install via winget (Databricks CLI v1.30.0), then authenticate — the profile name defaults to the workspace name:

```cmd
winget install Databricks.DatabricksCLI

databricks auth login https://dbc-cce953ec-20db.cloud.databricks.com
```

Press Enter at the profile prompt (saved as `dbc-cce953ec-20db`), sign in via the browser device code, then verify:

```cmd
databricks -v
Databricks CLI v1.30.0

where databricks
C:\Users\<user>\AppData\Local\Microsoft\WinGet\Packages\Databricks.DatabricksCLI_Microsoft.Winget.Source_8wekyb3d8bbwe\databricks.exe

databricks secrets list-secrets finguard
Using workspace profile: dbc-cce953ec-20db
Key                   Last Updated Timestamp
confluent_api_key     1796530484643
confluent_api_secret  1796530499635
```

Tip: if the CLI asks for a profile when listing (multiple profiles exist), pick the one whose host is this workspace or pass it explicitly: `databricks secrets list-secrets finguard --profile dbc-cce953ec-20db`.

## Notes

- Scope used: `finguard` — keys `confluent_api_key`, `confluent_api_secret`.
- Bootstrap server (not secret): `pkc-619z3.us-east1.gcp.confluent.cloud:9092`.
- Topics: `Credit_card_transactions` (01_kafka_credit_card), `flight_events` (02_kafka_flights).
