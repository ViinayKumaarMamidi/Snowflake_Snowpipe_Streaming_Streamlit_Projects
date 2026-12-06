# Snowpipe Streaming V2 Quickstart — Runbook

This runbook records how the **SSv2 Quickstart** skill (`SKILL.md` in this folder) was run on **Sunday, December 6, 2026**. It covers what was done, why, and the changes needed to run it on Windows/PowerShell.

---

## 1. Background

### What is Snowpipe Streaming V2?
Snowpipe Streaming loads rows into Snowflake tables with low latency, straight from your application. You don't stage files first. The **high-performance architecture (V2)** is the recommended version:

- Data flows through a **PIPE** object. With V2, Snowflake **creates a default pipe automatically** the first time you ingest, so you don't need `CREATE PIPE`.
- The SDK finds the default pipe by the name **`<TABLE_NAME>-streaming`**. The separator is a **hyphen**, not an underscore.
- A client opens a **channel** and appends rows to it, each tagged with an **offset token**. Snowflake reports the latest committed offset back to the client. The client uses it to confirm delivery and to resume after a failure.

### Architecture of this demo
```
Local Python script (Faker + snowpipe-streaming SDK)
        │  key-pair (JWT) auth as SSV2_DEMO_USER
        ▼
Default pipe  SSV2_QUICKSTART_USERS-streaming
        ▼
Table  SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS
        ▲
Streamlit in Snowflake dashboard  SSV2_STREAMING_MONITOR  (refreshes every 2s)
```

### Authentication
The Python SDK authenticates with an **RSA key pair (JWT)**. `profile.json` points to the private key file. The matching public key is registered on a Snowflake user. The demo uses a separate user, so any RSA key on your own user is left alone.

---

## 2. Environment used

| Item | Value |
| --- | --- |
| OS | Windows 10 (NT 10.0.19045), PowerShell |
| Python | 3.14.7 |
| OpenSSL | `C:\Program Files\Git\usr\bin\openssl.exe` (bundled with Git for Windows; not on PATH) |
| `snow` CLI | Not installed (the `PUT` command was used instead) |
| Snowflake account | `NTFFGXF-DMC00725` (locator `WFC57449`) |
| Executing user / role | `VIINAYKUMAARMAMIDI` / `ACCOUNTADMIN` |
| Warehouse | `COMPUTE_WH` |
| Snowpipe Streaming SDK | v1.9.4 |

### Demo settings chosen
| Setting | Value |
| --- | --- |
| Database.Schema | `SSV2_QUICKSTART_DB.SSV2_SCHEMA` |
| Table | `SSV2_QUICKSTART_USERS` |
| Duration | 3 minutes (360 batches × 5 rows = 1,800 rows) |

> **Windows note:** The skill is written for macOS/Linux, and its Windows support is *experimental*. Every shell command below was rewritten for PowerShell.

---

## 3. Steps

### Step 0 — Confirm intent
The skill describes what it will create (DB, schema, table, user, role, keys, venv, Streamlit app) and asks before going ahead. The user confirmed and picked the defaults.

### Step 1 — Platform checks and Snowflake context
**Why:** Confirm Python 3.9+ is present, that OpenSSL is available, and that a warehouse is active.

PowerShell:
```powershell
[Environment]::OSVersion.VersionString
python --version
Get-Command openssl            # not found -> used Git's bundled openssl
Test-Path 'C:\Program Files\Git\usr\bin\openssl.exe'
Set-Content ssv2_demo_sql.log "-- SSV2 Quickstart SQL Log"   # start the SQL log
```
SQL:
```sql
SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(),
       CURRENT_WAREHOUSE(), CURRENT_ACCOUNT(),
       CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME();
```
The skill stops here if Python is missing or below 3.9, if no warehouse is active, or if the working directory is the home folder or a drive root.

### Step 2 — Generate the RSA key pair
**Why:** The SDK uses JWT auth, which needs an unencrypted PKCS#8 private key (`rsa_key.p8`) and its public key (`rsa_key.pub`).

```powershell
$o='C:\Program Files\Git\usr\bin\openssl.exe'
& $o genrsa -out rsa_tmp.pem 2048
& $o pkcs8 -topk8 -inform PEM -in rsa_tmp.pem -out rsa_key.p8 -nocrypt
& $o rsa -in rsa_key.p8 -pubout -out rsa_key.pub
Remove-Item rsa_tmp.pem
# Public key body (no header/footer, one line) for Snowflake:
((Get-Content rsa_key.pub) | Where-Object { $_ -notmatch 'KEY-' }) -join ''
```
> The key is unencrypted to keep the demo simple. In production, use an encrypted key or a secrets manager, and never commit `rsa_key.p8`.

### Step 3 — Create Snowflake objects, demo user, and grants
**Why:** One SQL batch creates the landing table and a dedicated, short-lived streaming identity.

```sql
CREATE DATABASE IF NOT EXISTS SSV2_QUICKSTART_DB;
CREATE SCHEMA IF NOT EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA;
USE DATABASE SSV2_QUICKSTART_DB;
USE SCHEMA SSV2_SCHEMA;
CREATE OR REPLACE TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS (
    user_id INTEGER, first_name VARCHAR(100), last_name VARCHAR(100), email VARCHAR(255),
    phone_number VARCHAR(50), address VARCHAR(500), date_of_birth DATE, registration_date TIMESTAMP_NTZ,
    city VARCHAR(100), state VARCHAR(100), country VARCHAR(100), order_amount NUMBER(10,2)
);
CREATE ROLE IF NOT EXISTS SSV2_DEMO_ROLE;
CREATE USER IF NOT EXISTS SSV2_DEMO_USER DEFAULT_ROLE = SSV2_DEMO_ROLE TYPE = SERVICE;
GRANT ROLE SSV2_DEMO_ROLE TO USER SSV2_DEMO_USER;
ALTER USER SSV2_DEMO_USER SET RSA_PUBLIC_KEY = '<public key body from Step 2>';
GRANT USAGE ON DATABASE SSV2_QUICKSTART_DB TO ROLE SSV2_DEMO_ROLE;
GRANT USAGE ON SCHEMA SSV2_QUICKSTART_DB.SSV2_SCHEMA TO ROLE SSV2_DEMO_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE SSV2_DEMO_ROLE;
GRANT OWNERSHIP ON TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS
      TO ROLE SSV2_DEMO_ROLE COPY CURRENT GRANTS;
GRANT SELECT ON TABLE SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS TO ROLE ACCOUNTADMIN;
DESC USER SSV2_DEMO_USER;   -- verify RSA_PUBLIC_KEY / HAS_KEYPAIR = true
```
Background:
- **Why a separate demo user?** If the key were set on your own user, it would overwrite any RSA key you already use.
- **`TYPE = SERVICE`** (a change from the skill's template): this marks the user as a non-interactive account that logs in with a key pair only and has no password.
- **Why give the demo role ownership of the table?** The default pipe is managed by Snowflake and tied to the table. The role that streams data should own the table so it has full access to that pipe.
- **Why grant SELECT back?** The Streamlit dashboard runs as `ACCOUNTADMIN`, so that role needs to read the table.
- **There's no `CREATE PIPE`.** The pipe `SSV2_QUICKSTART_USERS-streaming` is created automatically on the first ingest.

Creating users needs `ACCOUNTADMIN` or `USERADMIN`. GRANTs need `MANAGE GRANTS` or `SECURITYADMIN`.

### Step 4 — Config, demo script, and Python venv
**4a. `profile.json`** (SDK connection profile):
```json
{
    "user": "SSV2_DEMO_USER",
    "account": "NTFFGXF-DMC00725",
    "url": "https://NTFFGXF-DMC00725.snowflakecomputing.com:443",
    "private_key_file": "rsa_key.p8",
    "role": "SSV2_DEMO_ROLE"
}
```
The URL uses the org-account format. PrivateLink accounts use `<account>.privatelink.snowflakecomputing.com` instead.

**4b. `ssv2_demo.py`** — what it does:
1. Creates `StreamingIngestClient("SSV2_QUICKSTART_CLIENT", DB, SCHEMA, "SSV2_QUICKSTART_USERS-streaming", profile_json="profile.json")`.
2. Opens the channel `SSV2_QUICKSTART_CHANNEL`.
3. Sends 5 Faker-generated rows every 0.5 s for `DEMO_MINUTES`, using `channel.append_row(row, offset_token=str(row_id))`.
4. Calls `channel.wait_for_commit(...)` until the committed offset reaches the total row count (120 s timeout).
5. Prints the channel status (rows inserted, rows errored, average server latency), then closes the channel and the client.

**4c. Virtual environment** (PowerShell version of the skill's bash command):
```powershell
python -m venv ssv2_venv
.\ssv2_venv\Scripts\python.exe -m pip install --upgrade pip
.\ssv2_venv\Scripts\python.exe -m pip install snowpipe-streaming faker
.\ssv2_venv\Scripts\python.exe -c "from snowflake.ingest.streaming import StreamingIngestClient; print('SDK OK')"
.\ssv2_venv\Scripts\python.exe -c "from faker import Faker; print('Faker OK')"
```
> **Issue seen:** `pip install --upgrade pip` failed with `WinError 32` (a file was locked). It's harmless; both packages installed and imported. You can ignore the "invalid distribution ~ip" warnings or recreate the venv.

### Step 5 — Deploy the Streamlit in Snowflake dashboard
**Why:** A dashboard hosted in Snowflake lets you watch rows arrive live. Nothing needs to be installed locally.

```sql
CREATE STAGE IF NOT EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE DIRECTORY = (ENABLE = TRUE);

-- Upload (snow CLI not installed, so PUT was used instead of `snow stage copy`)
PUT 'file://C:/Users/Vinay/Desktop/Only_AI_Engineering/Snowflake_New/Snowpipe_Streaming2/streamlit_app.py'
    @SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE AUTO_COMPRESS = FALSE OVERWRITE = TRUE;

CREATE OR REPLACE STREAMLIT SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMING_MONITOR
    ROOT_LOCATION = '@SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE'
    MAIN_FILE = 'streamlit_app.py'
    QUERY_WAREHOUSE = 'COMPUTE_WH';
SHOW STREAMLITS IN SCHEMA SSV2_QUICKSTART_DB.SSV2_SCHEMA;
```
`streamlit_app.py` shows four metrics (total rows, revenue, latest user ID, unique countries), the 20 most recent records, a cumulative revenue chart, and the top 10 countries. It refreshes every 2 seconds.
> **Change from the skill's template:** the app calls `st.rerun()` and falls back to `st.experimental_rerun()`, because newer Streamlit versions removed `experimental_rerun`.

**Open it:** Snowsight → **Projects → Streamlit → SSV2_STREAMING_MONITOR**. Before streaming starts, it should say "Waiting for data...". The user confirmed this before Step 6.

### Step 6 — Run the streaming demo
```powershell
$env:PYTHONIOENCODING='utf-8'
.\ssv2_venv\Scripts\python.exe -u ssv2_demo.py
```
Output (SDK INFO log lines removed):
```
Channel: SSV2_QUICKSTART_CHANNEL   Status: SUCCESS
Streaming 1800 rows (360 batches of 5) over ~3 minute(s)...
[producer] batch 360/360 (row 1800)
All rows committed.
Committed offset: 1800 | Rows inserted: 1800 | Rows errored: 0
Avg server latency: 0:00:06.889
Demo complete!
```
Rows normally start showing up on the dashboard 5–10 seconds after streaming begins.

### Step 7 — Results summary
```sql
SELECT COUNT(*) AS total_rows, SUM(order_amount) AS total_revenue,
       COUNT(DISTINCT country) AS unique_countries,
       MIN(registration_date) AS first_record, MAX(registration_date) AS last_record
FROM SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS;
```
| Metric | Value |
| --- | --- |
| Rows streamed | 1,800 |
| Total revenue | $92,674.59 |
| Unique countries | 243 |
| Errors | 0 |
| Avg server latency | ~6.9 s |

### Step 8 — Cleanup (**Option 1 run on 2026-12-06**)
Option 1 was run: all Snowflake objects were dropped, and `SHOW DATABASES LIKE 'SSV2_QUICKSTART_DB'` returned 0 rows. Local files were kept.

**Option 1 (default) — drop the Snowflake objects, keep local files:**
```sql
DROP STREAMLIT IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMING_MONITOR;
DROP STAGE IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_STREAMLIT_STAGE;
DROP SCHEMA IF EXISTS SSV2_QUICKSTART_DB.SSV2_SCHEMA;   -- drops the table and its auto-created pipe
DROP USER IF EXISTS SSV2_DEMO_USER;
DROP ROLE IF EXISTS SSV2_DEMO_ROLE;
DROP DATABASE IF EXISTS SSV2_QUICKSTART_DB;
```
**Option 2 — also delete local files (PowerShell):**
```powershell
Remove-Item -Recurse -Force ssv2_venv
Remove-Item rsa_key.p8, rsa_key.pub, profile.json, ssv2_demo.py, streamlit_app.py, ssv2_demo_sql.log
```
**Option 3 — keep everything.** The streaming client isn't running, so nothing keeps using compute. The Streamlit app only uses `COMPUTE_WH` while someone has it open.

---

## 4. Files in this folder

| File | Purpose |
| --- | --- |
| `SKILL.md` | Source skill definition |
| `RUNBOOK.md` | This document |
| `ssv2_demo_sql.log` | Log of the SQL run in each step (public key value redacted) |
| `rsa_key.p8` / `rsa_key.pub` | Demo key pair (**private key — keep it secret**) |
| `profile.json` | SDK connection profile |
| `ssv2_demo.py` | Streaming producer script |
| `streamlit_app.py` | Dashboard source (also uploaded to the stage) |
| `ssv2_venv/` | Python virtual environment |

---

## 5. Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `openssl` not found | Not on PATH | Use `C:\Program Files\Git\usr\bin\openssl.exe` or `winget install OpenSSL` |
| `snow` not found | Snowflake CLI not installed | Upload with `PUT 'file://...'` |
| `Authentication failed` | Public key not registered or mismatched | `DESC USER SSV2_DEMO_USER;` and check `RSA_PUBLIC_KEY_FP` |
| `Connection refused` | Wrong URL in `profile.json` | Check the org-account or PrivateLink host |
| Table or pipe not found | Wrong names, or pipe written with an underscore | Pipe must be `<TABLE>-streaming` |
| `Permission denied` on ingest | Streaming role doesn't own the table or lacks INSERT | Re-run the GRANT OWNERSHIP step |
| `ModuleNotFoundError` | Not using the venv's Python | Run `.\ssv2_venv\Scripts\python.exe` |
| Dashboard `experimental_rerun` error | Newer Streamlit | Use `st.rerun()` (already in the app) |
| 0 rows after the run | Ingestion delay or a failed commit | Wait 30–60 s, then run `SHOW PIPES;` and check the script output |
| pip `WinError 32` | File locked (antivirus or indexer) | Ignore if the imports work; otherwise recreate the venv |

---

## 6. Deviations from SKILL.md

1. Shell commands were converted from bash to PowerShell.
2. Used the OpenSSL bundled with Git, because no system OpenSSL was installed.
3. Uploaded the dashboard file with `PUT` instead of `snow stage copy`.
4. Created the demo user as `TYPE = SERVICE`.
5. The Streamlit app uses `st.rerun()` with a fallback to `st.experimental_rerun()`.
6. The SQL log redacts the public key value.
7. Step 8 cleanup was run as Option 1 (Snowflake objects only).
