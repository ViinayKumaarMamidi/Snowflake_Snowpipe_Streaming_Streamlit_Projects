# Developer Guide — Snowpipe Streaming (High-Performance) + Streamlit

This guide walks you through building both projects in this repo from scratch on
Windows/PowerShell. macOS/Linux equivalents are noted where they differ.

| | Project 1 | Project 2 |
| --- | --- | --- |
| Goal | Minimal, restart-safe streaming pipeline | Streaming demo plus a live Streamlit in Snowflake dashboard |
| Source | `Project_1/stream_events.py` | `Project_2/ssv2_demo.py` + `Project_2/streamlit_app.py` |
| Target table | `SS_DEMO_DB.PUBLIC.EVENTS` | `SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS` |
| Default pipe | `EVENTS-STREAMING` | `SSV2_QUICKSTART_USERS-streaming` |
| Auth identity | Your own user (key-pair) | Dedicated `SSV2_DEMO_USER` (`TYPE = SERVICE`) + `SSV2_DEMO_ROLE` |
| Key generation | Python `cryptography` (`generate_keys.py`) | OpenSSL (bundled with Git for Windows) |
| Data | 100 synthetic events with `VARIANT` payload | 1,800 Faker user/order rows over 3 minutes |
| Detailed runbook | `Project_1/Snowpipe_Streaming_RUNBOOK.md` | `Project_2/Snowpipe_Streaming2_RUNBOOK.md` |

---

## 1. Concepts you need first

- **Snowpipe Streaming** sends rows straight to Snowflake through an SDK. There are no files or stages, and no warehouse is needed for ingestion.
- **High-Performance Architecture (V2)** is the version used here. Channels write to a **PIPE**, and the pipe writes to the table. Classic Snowpipe Streaming is planned for deprecation, so don't start new work on it.
- **Default pipe**: Snowflake creates `<TABLE>-STREAMING` automatically the first time a channel is opened. You don't need `CREATE PIPE`. The separator is a **hyphen**, and the name is case-insensitive.
- **Client** (`StreamingIngestClient`): one per process, bound to one pipe.
- **Channel**: an ordered lane of rows inside the pipe. Rows are ordered only within a channel.
- **Offset token**: a string attached to each row. Snowflake stores the latest committed offset per channel, so a restarted producer can resume without duplicates.
- **Key-pair (JWT) authentication** is required. The SDK can't use a password.

```
Python producer ──append_row(row, offset)──► PIPE <TABLE>-STREAMING ──► TABLE
       ▲                                              │
       └──── get_latest_committed_offset_token() ◄────┘
                                                       ▲
                     Streamlit in Snowflake dashboard ─┘ (Project 2 only, SELECT every 2s)
```

---

## 2. Prerequisites (both projects)

| Requirement | How to check / get it |
| --- | --- |
| Snowflake account | Account identifier in `ORG-ACCOUNT` form: `SELECT CURRENT_ORGANIZATION_NAME() \|\| '-' \|\| CURRENT_ACCOUNT_NAME();` |
| A role that can create databases, users, roles and grants | `ACCOUNTADMIN`, or `SYSADMIN` + `SECURITYADMIN`/`USERADMIN` |
| A warehouse (Project 2 dashboard only) | e.g. `COMPUTE_WH`; check with `SELECT CURRENT_WAREHOUSE();` |
| Python 3.9+ | `python --version` (validated with 3.14) |
| Network | Outbound HTTPS (443) to `<ORG-ACCOUNT>.snowflakecomputing.com` |
| A SQL client | Snowsight worksheet, VS Code Snowflake extension, or SnowSQL |
| OpenSSL (Project 2 only) | `Get-Command openssl`, or Git for Windows' `C:\Program Files\Git\usr\bin\openssl.exe`. You can also use Project 1's `generate_keys.py` instead. |
| Snowflake CLI `snow` (optional) | Not required. `PUT` is used to upload the Streamlit file. |

Python packages:

| Package | Used by |
| --- | --- |
| `snowpipe-streaming` (imports as `snowflake.ingest.streaming`; validated with v1.9.4) | Both |
| `cryptography` | Project 1 (key generation) |
| `faker` | Project 2 (synthetic data) |

Values to collect before you start:

| Value | Example used in this repo |
| --- | --- |
| Account identifier | `NTFFGXF-DMC00725` |
| Your Snowflake user (Project 1) | `VIINAYKUMAARMAMIDI` |
| Warehouse (Project 2) | `COMPUTE_WH` |
| SDK URL | `https://<ORG-ACCOUNT>.snowflakecomputing.com:443` (PrivateLink: `<account>.privatelink.snowflakecomputing.com`) |

---

## 3. Project 1 — Restart-safe event stream

### 3.1 Files

| File | Purpose |
| --- | --- |
| `generate_keys.py` | Creates `keys/rsa_key.p8` (private) and `keys/rsa_key.pub`, and prints the `ALTER USER` statement |
| `stream_events.py` | Writes `profile.json`, opens `channel_1`, resumes from the last committed offset, and streams 100 rows |
| `profile.json` | Generated at runtime by `stream_events.py`. **It contains the private key in plain text.** |
| `.gitignore` | Excludes `keys/`, `profile.json`, `.venv/` |
| `Snowpipe_Streaming_RUNBOOK.md` | Full runbook with background, monitoring and hardening |

### 3.2 Step 1 — Get your connection details

```sql
SELECT CURRENT_USER() AS user_name,
       CURRENT_ROLE() AS role_name,
       CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS account_identifier;
```

### 3.3 Step 2 — Create the Python environment

```powershell
cd .\Project_1
python -m venv .venv
.\.venv\Scripts\python -m pip install snowpipe-streaming cryptography
```

macOS/Linux: `python3 -m venv .venv; ./.venv/bin/pip install snowpipe-streaming cryptography`

### 3.4 Step 3 — Generate keys and register the public key

```powershell
.\.venv\Scripts\python generate_keys.py
```

Before you register the key, check whether your user already has one. If you overwrite it, other apps that use that key will stop working.

```sql
DESC USER <YOUR_USER>
  ->> SELECT "property", "value" FROM $1 WHERE "property" LIKE 'RSA_PUBLIC_KEY%FP';
```

- Both values are `null`: set `RSA_PUBLIC_KEY`.
- `RSA_PUBLIC_KEY_FP` is already set: set `RSA_PUBLIC_KEY_2` instead.

```sql
ALTER USER <YOUR_USER> SET RSA_PUBLIC_KEY='<body printed by generate_keys.py>';
-- Verify: should show a SHA256:... fingerprint
DESC USER <YOUR_USER> ->> SELECT "property","value" FROM $1 WHERE "property"='RSA_PUBLIC_KEY_FP';
```

### 3.5 Step 4 — Create Snowflake objects

```sql
CREATE DATABASE IF NOT EXISTS SS_DEMO_DB;
CREATE SCHEMA   IF NOT EXISTS SS_DEMO_DB.PUBLIC;
CREATE TABLE IF NOT EXISTS SS_DEMO_DB.PUBLIC.EVENTS (
    ID            NUMBER,
    EVENT_TYPE    VARCHAR,
    PAYLOAD       VARIANT,
    TS            TIMESTAMP_NTZ,
    CHANNEL_ID    VARCHAR,   -- which channel wrote the row
    STREAM_OFFSET NUMBER     -- offset token, for gap/duplicate checks
);
```

Optional least-privilege role (recommended beyond a demo):

```sql
CREATE ROLE IF NOT EXISTS STREAMING_ROLE;
GRANT USAGE  ON DATABASE SS_DEMO_DB               TO ROLE STREAMING_ROLE;
GRANT USAGE  ON SCHEMA   SS_DEMO_DB.PUBLIC        TO ROLE STREAMING_ROLE;
GRANT INSERT ON TABLE    SS_DEMO_DB.PUBLIC.EVENTS TO ROLE STREAMING_ROLE;
GRANT ROLE STREAMING_ROLE TO USER <YOUR_USER>;
ALTER USER <YOUR_USER> SET DEFAULT_ROLE = STREAMING_ROLE;
```

### 3.6 Step 5 — Configure and run the producer

Edit the constants at the top of `stream_events.py`:

```python
ACCOUNT = "<ORG-ACCOUNT>"
USER    = "<YOUR_USER>"
DATABASE, SCHEMA, TABLE = "SS_DEMO_DB", "PUBLIC", "EVENTS"
CHANNEL  = "channel_1"
NUM_ROWS = 100
```

Run:

```powershell
.\.venv\Scripts\python stream_events.py
# Only show errors and warnings:
.\.venv\Scripts\python stream_events.py 2>&1 | Select-String 'ERROR|WARN'
```

What the script does:
1. Reads `keys/rsa_key.p8` and writes `profile.json` (`account`, `user`, `url`, `private_key`).
2. Creates `StreamingIngestClient(pipe_name="EVENTS-STREAMING")`.
3. Opens `channel_1` and reads `get_latest_committed_offset_token()`. It starts at that value + 1, or at 1 for a new channel.
4. Calls `append_row(...)` 100 times with `offset_token=str(i)`. `PAYLOAD` is a native `dict`, so it lands as `OBJECT` and not `VARCHAR`.
5. Calls `wait_for_flush(60)`, then `client.close()`.

The SDK's six key calls:

```python
client = StreamingIngestClient(client_name, db_name, schema_name, pipe_name, profile_json)
channel, status = client.open_channel(channel_name="channel_1")
channel.get_latest_committed_offset_token()
channel.append_row(row_dict, offset_token="42")
channel.wait_for_flush(timeout_seconds=60)
client.close()
```

### 3.7 Step 6 — Verify

Wait 30–60 seconds, because commits are asynchronous. Then run:

```sql
SELECT COUNT(*) AS rows_loaded, COUNT(DISTINCT STREAM_OFFSET) AS distinct_offsets,
       MIN(STREAM_OFFSET) AS min_offset, MAX(STREAM_OFFSET) AS max_offset,
       ANY_VALUE(TYPEOF(PAYLOAD)) AS payload_type          -- expect OBJECT
FROM SS_DEMO_DB.PUBLIC.EVENTS;

SHOW CHANNELS IN SCHEMA SS_DEMO_DB.PUBLIC;   -- not "IN TABLE": V2 channels belong to the pipe
```

Expected for the first run: 100 rows, 100 distinct offsets, `OBJECT`, and `channel_1` with `parent_name = EVENTS-STREAMING` and `offset_token = 100`. Each re-run adds the next 100 offsets without creating duplicates.

Data-quality checks:

```sql
-- Duplicates
SELECT CHANNEL_ID, COUNT(*) - COUNT(DISTINCT STREAM_OFFSET) AS duplicate_rows
FROM SS_DEMO_DB.PUBLIC.EVENTS GROUP BY CHANNEL_ID;

-- Gaps
SELECT CHANNEL_ID, STREAM_OFFSET + 1 AS gap_starts_at
FROM (SELECT CHANNEL_ID, STREAM_OFFSET,
             LEAD(STREAM_OFFSET) OVER (PARTITION BY CHANNEL_ID ORDER BY STREAM_OFFSET) AS next_off
      FROM (SELECT DISTINCT CHANNEL_ID, STREAM_OFFSET FROM SS_DEMO_DB.PUBLIC.EVENTS))
WHERE next_off IS NOT NULL AND next_off <> STREAM_OFFSET + 1;

-- Dedupe if needed
CREATE OR REPLACE TABLE SS_DEMO_DB.PUBLIC.EVENTS AS
SELECT * FROM SS_DEMO_DB.PUBLIC.EVENTS
QUALIFY ROW_NUMBER() OVER (PARTITION BY CHANNEL_ID, STREAM_OFFSET ORDER BY TS) = 1;
```

### 3.8 Step 7 — Monitor

```sql
SELECT DATEDIFF('second', MAX(TS), CURRENT_TIMESTAMP()::TIMESTAMP_NTZ) AS seconds_behind
FROM SS_DEMO_DB.PUBLIC.EVENTS;

SELECT DATE_TRUNC('minute', TS) AS minute, COUNT(*) AS rows_per_min
FROM SS_DEMO_DB.PUBLIC.EVENTS GROUP BY 1 ORDER BY 1 DESC LIMIT 30;
```

For history and cost, use `SNOWFLAKE.ACCOUNT_USAGE.SNOWPIPE_STREAMING_CHANNEL_HISTORY` and the related views. Data in these views can lag by a few hours. To expose SDK Prometheus metrics, run `$env:SS_ENABLE_METRICS = "true"` before starting the producer.

### 3.9 Cleanup

```sql
DROP DATABASE IF EXISTS SS_DEMO_DB;            -- table, default pipe, channels
ALTER USER <YOUR_USER> UNSET RSA_PUBLIC_KEY;   -- revoke the key
```

```powershell
Remove-Item -Recurse -Force keys, profile.json, .venv
```

---

## 4. Project 2 — Streaming + Streamlit live dashboard

### 4.1 Files

| File | Purpose |
| --- | --- |
| `SKILL.md` | Source Cortex Code skill (SSv2 Quickstart) that was used to generate this project |
| `ssv2_demo.py` | Faker producer: 5 rows every 0.5 s for `DEMO_MINUTES`, waits for commit, prints channel status |
| `streamlit_app.py` | Streamlit in Snowflake dashboard (metrics, 20 most recent rows, cumulative revenue, top 10 countries; refreshes every 2 s) |
| `profile.json` | SDK profile that points to `rsa_key.p8` (no secret inline) |
| `rsa_key.p8` / `rsa_key.pub` | Demo key pair. **The private key is secret.** |
| `ssv2_demo_sql.log` | Log of every SQL statement run, with the public key redacted |
| `*.PNG` | Screenshots of the Streamlit app registration and the running dashboard |
| `Snowpipe_Streaming2_RUNBOOK.md` | Full runbook of the validated run |

### 4.2 Step 1 — Platform and context checks

```powershell
python --version
Get-Command openssl -ErrorAction SilentlyContinue
Test-Path 'C:\Program Files\Git\usr\bin\openssl.exe'
```

```sql
SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_ACCOUNT(),
       CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME();
```

Stop if Python is older than 3.9 or no warehouse is active.

### 4.3 Step 2 — Generate the key pair

```powershell
cd .\Project_2
$o = 'C:\Program Files\Git\usr\bin\openssl.exe'   # or just 'openssl' if on PATH
& $o genrsa -out rsa_tmp.pem 2048
& $o pkcs8 -topk8 -inform PEM -in rsa_tmp.pem -out rsa_key.p8 -nocrypt
& $o rsa -in rsa_key.p8 -pubout -out rsa_key.pub
Remove-Item rsa_tmp.pem
# One-line public key body for Snowflake:
((Get-Content rsa_key.pub) | Where-Object { $_ -notmatch 'KEY-' }) -join ''
```

If you don't have OpenSSL, you can use Project 1's `generate_keys.py` instead. Then move the files from `keys\` into `Project_2\`.

### 4.4 Step 3 — Create objects, the demo user and grants

```sql
CREATE DATABASE IF NOT EXISTS SSV2_QUICKSTART_DB;
CREATE SCHEMA   IF NOT EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA;

CREATE OR REPLACE TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS (
    user_id INTEGER, first_name VARCHAR(100), last_name VARCHAR(100), email VARCHAR(255),
    phone_number VARCHAR(50), address VARCHAR(500), date_of_birth DATE,
    registration_date TIMESTAMP_NTZ, city VARCHAR(100), state VARCHAR(100),
    country VARCHAR(100), order_amount NUMBER(10,2)
);

CREATE ROLE IF NOT EXISTS SSV2_DEMO_ROLE;
CREATE USER IF NOT EXISTS SSV2_DEMO_USER DEFAULT_ROLE = SSV2_DEMO_ROLE TYPE = SERVICE;
GRANT ROLE SSV2_DEMO_ROLE TO USER SSV2_DEMO_USER;
ALTER USER SSV2_DEMO_USER SET RSA_PUBLIC_KEY = '<public key body from Step 2>';

GRANT USAGE ON DATABASE  SSV2_QUICKSTART_DB             TO ROLE SSV2_DEMO_ROLE;
GRANT USAGE ON SCHEMA    SSV2_QUICKSTART_DB.SSV2_SCHEMA TO ROLE SSV2_DEMO_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH                     TO ROLE SSV2_DEMO_ROLE;
GRANT OWNERSHIP ON TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS
      TO ROLE SSV2_DEMO_ROLE COPY CURRENT GRANTS;
-- The dashboard runs as your role, so grant read access back to it:
GRANT SELECT ON TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS TO ROLE ACCOUNTADMIN;

DESC USER SSV2_DEMO_USER;   -- check that RSA_PUBLIC_KEY_FP is populated
```

Why it's set up this way:
- A **separate service user** means any RSA key on your own user is left untouched.
- The streaming role **owns the table**, which gives it full access to the auto-created default pipe.
- There's no `CREATE PIPE`. `SSV2_QUICKSTART_USERS-streaming` is created on the first ingest.

### 4.5 Step 4 — Profile, producer and virtual environment

`profile.json` (edit `account` and `url` for your account):

```json
{
    "user": "SSV2_DEMO_USER",
    "account": "<ORG-ACCOUNT>",
    "url": "https://<ORG-ACCOUNT>.snowflakecomputing.com:443",
    "private_key_file": "rsa_key.p8",
    "role": "SSV2_DEMO_ROLE"
}
```

Settings in `ssv2_demo.py`: `DATABASE`, `SCHEMA`, `PIPE = "SSV2_QUICKSTART_USERS-streaming"`, `BATCH_SIZE = 5`, `DEMO_MINUTES = 3` (1–10). The relative paths `profile.json` and `rsa_key.p8` resolve from the **current directory**, so run the script from inside `Project_2`.

```powershell
python -m venv ssv2_venv
.\ssv2_venv\Scripts\python.exe -m pip install --upgrade pip
.\ssv2_venv\Scripts\python.exe -m pip install snowpipe-streaming faker
.\ssv2_venv\Scripts\python.exe -c "from snowflake.ingest.streaming import StreamingIngestClient; print('SDK OK')"
.\ssv2_venv\Scripts\python.exe -c "from faker import Faker; print('Faker OK')"
```

If `pip --upgrade` fails with `WinError 32`, it's harmless as long as both imports succeed.

### 4.6 Step 5 — Deploy the Streamlit in Snowflake dashboard

```sql
CREATE STAGE IF NOT EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE
    DIRECTORY = (ENABLE = TRUE);

-- Use the absolute path to YOUR copy of streamlit_app.py (forward slashes)
PUT 'file://C:/<path-to-repo>/Project_2/streamlit_app.py'
    @SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE
    AUTO_COMPRESS = FALSE OVERWRITE = TRUE;

CREATE OR REPLACE STREAMLIT SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMING_MONITOR
    ROOT_LOCATION   = '@SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE'
    MAIN_FILE       = 'streamlit_app.py'
    QUERY_WAREHOUSE = 'COMPUTE_WH';

SHOW STREAMLITS IN SCHEMA SSV2_QUICKSTART_DB.SSV2_SCHEMA;
```

`PUT` must run from a client that can read local files: SnowSQL, the VS Code extension, or Snowflake CLI. The Snowsight web worksheet can't do this, so use Snowsight's file upload UI there instead. With the Snowflake CLI, the equivalent is `snow stage copy streamlit_app.py @SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE --overwrite`.

Open it in **Snowsight → Projects → Streamlit → SSV2_STREAMING_MONITOR**. It should show "Waiting for data...".

The app uses `get_active_session()`, so it only runs inside Snowflake, not with a local `streamlit run`. It calls `st.rerun()` and falls back to `st.experimental_rerun()` on older Streamlit runtimes.

### 4.7 Step 6 — Stream data

```powershell
$env:PYTHONIOENCODING = 'utf-8'
.\ssv2_venv\Scripts\python.exe -u ssv2_demo.py
```

Expected output:

```
Streaming 1800 rows (360 batches of 5) over ~3 minute(s)...
All rows committed.
Committed offset: 1800 | Rows inserted: 1800 | Rows errored: 0
Demo complete!
```

Rows appear on the dashboard about 5–10 seconds after streaming starts. The validated run averaged about 6.9 s of server latency.

The producer always starts at `row_id = 1` and doesn't resume. If you re-run it against the same table, you'll get duplicate `user_id`s, so recreate or truncate the table first. Project 1 shows the resume pattern.

### 4.8 Step 7 — Results

```sql
SELECT COUNT(*) AS total_rows, SUM(order_amount) AS total_revenue,
       COUNT(DISTINCT country) AS unique_countries,
       MIN(registration_date) AS first_record, MAX(registration_date) AS last_record
FROM SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS;
```

### 4.9 Cleanup

```sql
DROP STREAMLIT IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMING_MONITOR;
DROP STAGE     IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE;
DROP SCHEMA    IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA;   -- table + auto-created pipe
DROP USER      IF EXISTS SSV2_DEMO_USER;
DROP ROLE      IF EXISTS SSV2_DEMO_ROLE;
DROP DATABASE  IF EXISTS SSV2_QUICKSTART_DB;
```

```powershell
Remove-Item -Recurse -Force ssv2_venv
Remove-Item rsa_key.p8, rsa_key.pub, profile.json   # optional
```

---

## 5. Troubleshooting (both projects)

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `ModuleNotFoundError` (`snowflake.ingest`, `cryptography`, `faker`) | Using system Python instead of the venv | Run `.\.venv\Scripts\python` or `.\ssv2_venv\Scripts\python.exe` |
| Auth / JWT error when creating the client | Public key not registered, wrong user, or wrong account format | `DESC USER ...` to check `RSA_PUBLIC_KEY_FP`. Use the `ORG-ACCOUNT` identifier. |
| Connection refused | Wrong `url` in the profile | Use `https://<ORG-ACCOUNT>.snowflakecomputing.com:443`, or the PrivateLink host |
| Pipe/table not found | Pipe name uses `_` instead of `-` | It must be `<TABLE>-streaming` |
| Permission denied on ingest | Role lacks USAGE/INSERT or table ownership | Re-apply the grants (Project 1 §3.5, Project 2 §4.4) |
| Script succeeds but table has 0 rows | Commits are asynchronous | Wait 30–60 s, then check `SHOW CHANNELS IN SCHEMA ...` |
| Row count is 2× expected | Same offsets sent again | Resume from the committed offset, then dedupe |
| `TYPEOF(PAYLOAD) = VARCHAR` | Sent a `json.dumps()` string | Pass a native `dict`/`list` |
| `SHOW CHANNELS IN TABLE` is empty | V2 channels belong to the pipe | Use `SHOW CHANNELS IN SCHEMA` or `IN PIPE` |
| `openssl` not found | Not on PATH | Use Git's `openssl.exe`, `winget install OpenSSL`, or `generate_keys.py` |
| `PUT` fails | Wrong path, or run from Snowsight | Use an absolute `file://` path from a local client |
| Dashboard `experimental_rerun` error | Newer Streamlit | Already handled with `st.rerun()` |
| HTTP 429 / 503 | Throttling or a transient issue | Retry with exponential backoff |

---

## 6. Security notes

- **Never commit private keys or `profile.json`.** In Project 1, `profile.json` holds the full private key inline. In Project 2, `rsa_key.p8` sits in the project folder.
- The repo-root `.gitignore` excludes `keys/`, `*.p8`, `*.pem`, `*.pub`, `profile.json`, `.venv/`, `ssv2_venv/`, `__pycache__/` and `.env` files for both projects. `Project_1/.gitignore` remains as well.
- `.gitignore` doesn't untrack files that are already committed. If that happened, run `git rm --cached <file>`, commit, and rotate the key.
- If the existing keys in this folder have ever been shared or pushed, rotate them: generate a new pair, set it with `ALTER USER ... SET RSA_PUBLIC_KEY_2`, switch over, then `UNSET` the old key.
- The demo keys are unencrypted for simplicity. For production, use an encrypted key or a secrets manager, a dedicated least-privilege role, and avoid running as `ACCOUNTADMIN`.

## 7. Production hardening checklist

- [ ] Keep one long-lived client and its channels per process. Don't open a channel per request.
- [ ] Resume from `get_latest_committed_offset_token()` on every startup.
- [ ] Use meaningful source offsets (a Kafka offset, CDC LSN or sequence id) instead of a local counter.
- [ ] Spread load across multiple channels, e.g. by tenant or device. Ordering is only guaranteed within a channel.
- [ ] Wrap `append_row` in try/except. On failure, reopen the channel and resume from the committed offset.
- [ ] Use exponential backoff for 429/503.
- [ ] Alert on freshness (`seconds_behind`), duplicates and gaps.

## 8. References

- [Snowpipe Streaming overview](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview)
- [High-Performance Architecture](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-overview)
- [Getting started tutorial](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-getting-started)
- [Python SDK reference](https://docs.snowflake.com/en/user-guide/snowpipe-streaming-sdk-python/reference/latest/index)
- [Best practices](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-best-practices)
- [Key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)
