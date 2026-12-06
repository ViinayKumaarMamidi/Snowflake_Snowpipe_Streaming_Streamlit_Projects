# Snowpipe Streaming Runbook (High-Performance Architecture, Python SDK)

This runbook takes you from zero to a working end-to-end streaming pipeline:
**Python app → Snowpipe Streaming SDK → PIPE → Snowflake table**.

It was validated against account `NTFFGXF-DMC00725` with the demo table
`SS_DEMO_DB.PUBLIC.EVENTS`. Replace those values with your own where noted.

---

## 1. Background

### 1.1 What is Snowpipe Streaming?

Snowflake has three main ways to load data:

| Method | How data arrives | Typical latency | Best for |
| --- | --- | --- | --- |
| `COPY INTO` (bulk) | Files staged, loaded by a warehouse | Minutes+ (batch) | Scheduled batch loads |
| Snowpipe (classic) | Files land in a stage, auto-loaded | ~1 minute | Continuous file drops |
| **Snowpipe Streaming** | **Rows sent directly over an API** | **Seconds** | **Events, IoT, CDC, app telemetry** |

With Snowpipe Streaming there are **no files and no stages**. Your application
sends rows straight to Snowflake through an SDK. Snowflake handles the
compute itself, so you don't need a warehouse running for ingestion.

### 1.2 Classic vs. High-Performance Architecture

There are two generations of Snowpipe Streaming:

- **Classic**: channels write directly to a table. Snowflake plans to
  deprecate it (planned for mid-2026), so don't start new projects on it.
- **High-Performance Architecture** (this runbook): channels write to a
  **PIPE object**, and the pipe writes to the table. It offers higher
  throughput, optional transformations, and simpler billing.

### 1.3 Core concepts

| Concept | What it is |
| --- | --- |
| **Client** | `StreamingIngestClient`, one per process. Holds auth and connections, and is bound to one pipe. |
| **Pipe** | Server-side object that receives rows and writes them to the target table. |
| **Default pipe** | A pipe named `<TABLE>-STREAMING` that Snowflake **auto-creates on first use**. No DDL needed. |
| **Channel** | A named, ordered lane of rows inside a pipe (e.g. `channel_1`). Rows within a channel are ordered. Use multiple channels for parallelism. |
| **Offset token** | A string you attach to each row (e.g. `"42"`). Snowflake remembers the **last committed offset per channel**, which lets you resume after a crash without losing or duplicating data. |
| **Key-pair auth** | The SDK authenticates with an RSA private key, not a password. This is required. |

### 1.4 Data flow

```
 ┌──────────────┐  append_row(row, offset)  ┌────────────────────────┐      ┌───────────────┐
 │ Python app   │ ────────────────────────► │ PIPE "EVENTS-STREAMING"│ ───► │ TABLE EVENTS  │
 │ (SDK client) │      channel_1, ...       │ (auto-created default) │      │               │
 └──────────────┘                           └────────────────────────┘      └───────────────┘
        ▲                                               │
        └──── get_latest_committed_offset_token() ◄─────┘  (resume point after restart)
```

### 1.5 Important behaviours to know up front

1. **Ingestion is asynchronous.** `wait_for_flush()` means the SDK has *sent*
   the data. It does not mean the data is queryable yet. Rows typically appear
   within seconds, but allow up to about a minute. In our test, a query 20
   seconds after the run still returned 0 rows. The rows appeared shortly
   after.
2. **Offsets are your responsibility.** If you restart and send offsets 1..100
   again, you get **duplicate rows**. This happened in our test (200 rows,
   each twice). Always resume from the last committed offset (see Step 6).
3. **Send native Python objects for `VARIANT` columns** (dict/list), not
   `json.dumps(...)` strings. Otherwise `TYPEOF()` returns `VARCHAR` instead
   of `OBJECT`.
4. **Schema evolution:** the default pipe adapts when new columns are added to
   the table.

---

## 2. Prerequisites

| Requirement | Check |
| --- | --- |
| Snowflake account + user | `SELECT CURRENT_ACCOUNT(), CURRENT_USER();` |
| Role able to create DB/table and alter your user | e.g. `ACCOUNTADMIN` / `SYSADMIN` + `SECURITYADMIN` |
| Python 3.9+ | `python --version` |
| Account identifier in `ORG-ACCOUNT` form | `SELECT CURRENT_ORGANIZATION_NAME() \|\| '-' \|\| CURRENT_ACCOUNT_NAME();` |

Project layout you will end up with:

```
Snowpipe_Streaming/
├── RUNBOOK.md
├── .venv/                 # Python virtual environment
├── keys/
│   ├── rsa_key.p8         # PRIVATE key  (never commit!)
│   └── rsa_key.pub        # public key
├── profile.json           # generated at runtime, contains private key (never commit!)
├── generate_keys.py       # Step 3
├── stream_events.py       # Step 6
└── .gitignore
```

---

## 3. Step 1: Get your connection details

Run in Snowflake:

```sql
SELECT CURRENT_USER()  AS user_name,
       CURRENT_ROLE()  AS role_name,
       CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS account_identifier;
```

Note the `USER_NAME` and `ACCOUNT_IDENTIFIER`. You will need them in the script.
The SDK URL is `https://<ACCOUNT_IDENTIFIER>.snowflakecomputing.com:443`.

---

## 4. Step 2: Create the Python environment

Windows PowerShell:

```powershell
cd C:\Users\Vinay\Desktop\Only_AI_Engineering\Snowflake_New\Snowpipe_Streaming
python -m venv .venv
.\.venv\Scripts\python -m pip install snowpipe-streaming cryptography
```

macOS/Linux:

```bash
python3 -m venv .venv
./.venv/bin/pip install snowpipe-streaming cryptography
```

> `cryptography` is used to generate keys. It's needed because `openssl` is
> often not installed on Windows.

---

## 5. Step 3: Set up key-pair authentication

### 5.1 Generate the key pair

Save as **`generate_keys.py`**:

```python
"""Generate an unencrypted 2048-bit RSA key pair for Snowpipe Streaming."""
import os

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

os.makedirs("keys", exist_ok=True)
key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

with open("keys/rsa_key.p8", "wb") as f:
    f.write(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ))

public_pem = key.public_key().public_bytes(
    serialization.Encoding.PEM,
    serialization.PublicFormat.SubjectPublicKeyInfo,
).decode()

with open("keys/rsa_key.pub", "w") as f:
    f.write(public_pem)

# Body without the BEGIN/END lines, ready to paste into ALTER USER
body = "".join(line for line in public_pem.splitlines() if "-----" not in line)
print("Run this in Snowflake:\n")
print(f"ALTER USER <YOUR_USER> SET RSA_PUBLIC_KEY='{body}';")
```

Run it:

```powershell
.\.venv\Scripts\python generate_keys.py
```

Alternative with OpenSSL (if installed):

```bash
mkdir -p keys
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/rsa_key.p8 -nocrypt
openssl rsa -in keys/rsa_key.p8 -pubout -out keys/rsa_key.pub
```

### 5.2 Register the public key on your user

First check whether the user already has a key, so you don't overwrite one
used by another app:

```sql
DESC USER <YOUR_USER>
  ->> SELECT "property", "value" FROM $1 WHERE "property" LIKE 'RSA_PUBLIC_KEY%FP';
```

- Both values are `null`: use `RSA_PUBLIC_KEY`.
- `RSA_PUBLIC_KEY_FP` is already set: use `RSA_PUBLIC_KEY_2` instead, so
  the existing key keeps working.

```sql
ALTER USER <YOUR_USER> SET RSA_PUBLIC_KEY='MIIBIjANBgkqh...IDAQAB';
```

Verify (should now show a `SHA256:...` fingerprint):

```sql
DESC USER <YOUR_USER>
  ->> SELECT "property", "value" FROM $1 WHERE "property" = 'RSA_PUBLIC_KEY_FP';
```

### 5.3 Protect secrets

Create **`.gitignore`**:

```
keys/
profile.json
.venv/
```

---

## 6. Step 4: Create Snowflake objects

```sql
CREATE DATABASE IF NOT EXISTS SS_DEMO_DB;
CREATE SCHEMA   IF NOT EXISTS SS_DEMO_DB.PUBLIC;

CREATE TABLE IF NOT EXISTS SS_DEMO_DB.PUBLIC.EVENTS (
    ID            NUMBER,
    EVENT_TYPE    VARCHAR,
    PAYLOAD       VARIANT,        -- semi-structured JSON
    TS            TIMESTAMP_NTZ,
    CHANNEL_ID    VARCHAR,        -- metadata: which channel wrote the row
    STREAM_OFFSET NUMBER          -- metadata: offset token, used for gap/duplicate detection
);
```

**No `CREATE PIPE` is needed.** The default pipe `EVENTS-STREAMING` is created
automatically the first time the SDK opens a channel. Create a named pipe
with `CREATE PIPE ... AS COPY INTO ... FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))`
only if you need transformations or pre-clustering.

### Optional: least-privilege role for production

In our quickstart, the user streamed with its default role. For production,
use a dedicated role:

```sql
CREATE ROLE IF NOT EXISTS STREAMING_ROLE;
GRANT USAGE  ON DATABASE SS_DEMO_DB                TO ROLE STREAMING_ROLE;
GRANT USAGE  ON SCHEMA   SS_DEMO_DB.PUBLIC         TO ROLE STREAMING_ROLE;
GRANT INSERT ON TABLE    SS_DEMO_DB.PUBLIC.EVENTS  TO ROLE STREAMING_ROLE;
GRANT ROLE STREAMING_ROLE TO USER <YOUR_USER>;
-- Make it the user's default role so the SDK uses it:
ALTER USER <YOUR_USER> SET DEFAULT_ROLE = STREAMING_ROLE;
```

---

## 7. Step 5: Understand the SDK in 6 calls

```python
client = StreamingIngestClient(client_name, db_name, schema_name, pipe_name, profile_json)
channel, status = client.open_channel(channel_name="channel_1")   # open/reopen a lane
channel.get_latest_committed_offset_token()                       # resume point (None if new)
channel.append_row(row_dict, offset_token="42")                   # send one row
channel.wait_for_flush(timeout_seconds=60)                        # wait until data is sent
client.close()                                                    # flush + close all channels
```

`profile_json` is a path to a JSON file containing `account`, `user`, `url`,
and `private_key` (the PEM text).

---

## 8. Step 6: The streaming script

Save as **`stream_events.py`**. Compared with the minimal quickstart, this
version **resumes from the last committed offset**, so re-running it never
creates duplicate rows.

```python
"""Snowpipe Streaming (High-Performance) pipeline: stream demo rows into SS_DEMO_DB.PUBLIC.EVENTS."""
import json
import os
import random
from datetime import datetime

from snowflake.ingest.streaming import StreamingIngestClient

# ---- Configuration (edit these) -------------------------------------------
ACCOUNT = "NTFFGXF-DMC00725"          # ORG-ACCOUNT identifier from Step 1
USER = "VIINAYKUMAARMAMIDI"           # user with RSA_PUBLIC_KEY set
DATABASE, SCHEMA, TABLE = "SS_DEMO_DB", "PUBLIC", "EVENTS"
CHANNEL = "channel_1"
NUM_ROWS = 100
# ---------------------------------------------------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
PROFILE_PATH = os.path.join(HERE, "profile.json")

with open(os.path.join(HERE, "keys", "rsa_key.p8")) as f:
    private_key = f.read()

with open(PROFILE_PATH, "w") as f:
    json.dump(
        {
            "account": ACCOUNT,
            "user": USER,
            "url": f"https://{ACCOUNT}.snowflakecomputing.com:443",
            "private_key": private_key,
        },
        f,
    )

client = StreamingIngestClient(
    client_name="quickstart_client",
    db_name=DATABASE,
    schema_name=SCHEMA,
    pipe_name=f"{TABLE}-STREAMING",  # default pipe, auto-created on first use
    profile_json=PROFILE_PATH,
)

try:
    channel, status = client.open_channel(channel_name=CHANNEL)

    # Resume after the last offset Snowflake committed for this channel (None = brand-new channel)
    last = channel.get_latest_committed_offset_token()
    start = int(last) + 1 if last else 1
    print(f"Opened channel {CHANNEL}; last committed offset: {last}; starting at {start}")

    for i in range(start, start + NUM_ROWS):
        channel.append_row(
            {
                "ID": i,
                "EVENT_TYPE": random.choice(["click", "view", "purchase"]),
                # Native dict, NOT json.dumps(), so VARIANT lands as OBJECT
                "PAYLOAD": {"user_id": random.randint(1, 50), "amount": round(random.random() * 100, 2)},
                "TS": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                "CHANNEL_ID": CHANNEL,
                "STREAM_OFFSET": i,
            },
            offset_token=str(i),
        )

    channel.wait_for_flush(timeout_seconds=60)
    print(f"Sent offsets {start}..{start + NUM_ROWS - 1}. Rows become queryable within seconds to ~1 minute.")
finally:
    client.close()
```

Run it:

```powershell
.\.venv\Scripts\python stream_events.py
```

The SDK prints a lot of `INFO` logs. Success looks like this:

```
... Flush completed successfully for channel SS_DEMO_DB.PUBLIC.EVENTS-STREAMING.quickstart_client.channel_1
... Successfully closed all 1 channels ...
Opened channel channel_1; last committed offset: None; starting at 1
Sent offsets 1..100. ...
```

> **About the committed offset:** right after a run, the committed offset
> may still read as `None`, because the commit is asynchronous. In our test,
> `SHOW CHANNELS` later showed `offset_token = 100`. If you restart
> immediately, wait until `SHOW CHANNELS` shows the latest offset first, or
> you may resend rows.

To see only errors and warnings:

```powershell
.\.venv\Scripts\python stream_events.py 2>&1 | Select-String 'ERROR|WARN'
```

---

## 9. Step 7: Verify ingestion

Wait about 30–60 seconds after the run, then:

```sql
-- 1. Row count, offset range, VARIANT type
SELECT COUNT(*)                     AS rows_loaded,
       COUNT(DISTINCT STREAM_OFFSET) AS distinct_offsets,
       MIN(STREAM_OFFSET)           AS min_offset,
       MAX(STREAM_OFFSET)           AS max_offset,
       ANY_VALUE(TYPEOF(PAYLOAD))   AS payload_type   -- expect OBJECT
FROM SS_DEMO_DB.PUBLIC.EVENTS;

-- 2. Sample rows
SELECT * FROM SS_DEMO_DB.PUBLIC.EVENTS ORDER BY STREAM_OFFSET LIMIT 10;

-- 3. Channel state (committed offset per channel)
SHOW CHANNELS IN SCHEMA SS_DEMO_DB.PUBLIC;
```

Expected for a first run: `rows_loaded = distinct_offsets = 100`,
`payload_type = OBJECT`, and `SHOW CHANNELS` lists `channel_1` with
`parent_name = EVENTS-STREAMING`, `parent_domain = PIPE`, `offset_token = 100`.

> Note: `SHOW CHANNELS IN TABLE ...` returned **nothing** in our test,
> because High-Performance channels belong to the **pipe**, not the table. Use
> `SHOW CHANNELS IN SCHEMA` (or `IN PIPE`).

### Data-quality checks

```sql
-- Duplicates (rows - distinct offsets > 0 means data was re-sent)
SELECT CHANNEL_ID, COUNT(*) - COUNT(DISTINCT STREAM_OFFSET) AS duplicate_rows
FROM SS_DEMO_DB.PUBLIC.EVENTS GROUP BY CHANNEL_ID;

-- Gaps (missing offsets)
SELECT CHANNEL_ID, STREAM_OFFSET + 1 AS gap_starts_at
FROM (
  SELECT CHANNEL_ID, STREAM_OFFSET,
         LEAD(STREAM_OFFSET) OVER (PARTITION BY CHANNEL_ID ORDER BY STREAM_OFFSET) AS next_off
  FROM (SELECT DISTINCT CHANNEL_ID, STREAM_OFFSET FROM SS_DEMO_DB.PUBLIC.EVENTS)
)
WHERE next_off IS NOT NULL AND next_off <> STREAM_OFFSET + 1;
```

### Removing duplicates (if you re-ran the old script)

```sql
CREATE OR REPLACE TABLE SS_DEMO_DB.PUBLIC.EVENTS AS
SELECT * FROM SS_DEMO_DB.PUBLIC.EVENTS
QUALIFY ROW_NUMBER() OVER (PARTITION BY CHANNEL_ID, STREAM_OFFSET ORDER BY TS) = 1;
```

Or start fresh with `TRUNCATE TABLE SS_DEMO_DB.PUBLIC.EVENTS;`.

---

## 10. Step 8: Monitoring

```sql
-- Live channel state
SHOW CHANNELS IN SCHEMA SS_DEMO_DB.PUBLIC;

-- Ingestion freshness (seconds since the newest row)
SELECT DATEDIFF('second', MAX(TS), CURRENT_TIMESTAMP()::TIMESTAMP_NTZ) AS seconds_behind
FROM SS_DEMO_DB.PUBLIC.EVENTS;

-- Throughput per minute
SELECT DATE_TRUNC('minute', TS) AS minute, COUNT(*) AS rows_per_min
FROM SS_DEMO_DB.PUBLIC.EVENTS
GROUP BY 1 ORDER BY 1 DESC LIMIT 30;
```

For history and cost over time, use the `ACCOUNT_USAGE` views
(`SNOWPIPE_STREAMING_CHANNEL_HISTORY` and related). These have ingestion
latency of up to a few hours.

Optional SDK metrics (Prometheus): set `SS_ENABLE_METRICS=true` before running.

```powershell
$env:SS_ENABLE_METRICS = "true"; .\.venv\Scripts\python stream_events.py
```

---

## 11. Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `ModuleNotFoundError: cryptography` / `snowflake.ingest` | Running system Python, not the venv | Use `.\.venv\Scripts\python ...` |
| Auth / JWT error on client creation | Public key not registered, wrong user, or wrong account format | Re-check Step 5.2 fingerprint. Use the `ORG-ACCOUNT` identifier. |
| Script succeeds but table has 0 rows | Asynchronous commit latency | Wait 30–60 s and re-query. Check `SHOW CHANNELS` `offset_token`. |
| Row count is 2× expected | Re-sent the same offsets | Resume from committed offset (Step 6). Dedupe (Step 7). |
| `TYPEOF(PAYLOAD)` = `VARCHAR` | Sent `json.dumps(...)` string | Pass a native `dict`/`list` |
| `SHOW CHANNELS IN TABLE` empty | Channels belong to the pipe | Use `SHOW CHANNELS IN SCHEMA` |
| Insufficient privileges | Role lacks USAGE/INSERT | Apply grants in Step 4 |
| HTTP 429 / 503 | Throttling / transient service issue | Retry with exponential backoff |

---

## 12. Production hardening checklist

- [ ] **Long-lived client and channels.** Open once and reuse. Don't open
      a channel per request.
- [ ] **Resume from `get_latest_committed_offset_token()`** on every startup.
- [ ] **Use source-meaningful offsets** (Kafka offset, CDC LSN, sequence id)
      instead of a local counter.
- [ ] **Partition into multiple channels** (e.g. by tenant or device id) for
      parallelism. Ordering is guaranteed only *within* a channel.
- [ ] **Channel recovery.** Wrap `append_row` in try/except. On failure,
      reopen the channel (guard with `threading.Lock`) and resume from the
      committed offset.
- [ ] **Exponential backoff** for 429/503.
- [ ] **Dedicated `STREAMING_ROLE`** with only USAGE + INSERT.
- [ ] **Secrets.** Load the private key from a secret manager or environment
      variable. Never commit `keys/` or `profile.json`. Write `profile.json`
      to a protected location and delete it on shutdown.
- [ ] **Alerting** on `seconds_behind`, duplicates, and gaps (Section 9/10).

---

## 13. Cleanup

```sql
DROP DATABASE IF EXISTS SS_DEMO_DB;              -- removes table, default pipe, channels
ALTER USER <YOUR_USER> UNSET RSA_PUBLIC_KEY;     -- revoke the key
```

```powershell
Remove-Item -Recurse -Force keys, profile.json, .venv
```

---

## 14. References

- [Snowpipe Streaming overview](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview)
- [High-Performance Architecture](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-overview)
- [Getting started tutorial](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-getting-started)
- [Python SDK reference](https://docs.snowflake.com/en/user-guide/snowpipe-streaming-sdk-python/reference/latest/index)
- [Best practices](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-best-practices)
- [Key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)
