# Snowflake_Snowpipe_Streaming_Streamlit_Projects

This repo has two hands-on projects for **Snowflake Snowpipe Streaming (High-Performance Architecture)** using the Python SDK. Project 2 adds a live **Streamlit in Snowflake** dashboard. Both were built with Cortex Code Snowflake skills and validated on Windows/PowerShell.

**Start here: [DEVELOPER_GUIDE.md](DEVELOPER_GUIDE.md)** has the complete step-by-step build for both projects.

---

## Projects at a glance

| | Project 1 — Event stream | Project 2 — Stream + Streamlit dashboard |
| --- | --- | --- |
| What it builds | A restart-safe producer that streams 100 events per run | A Faker producer (1,800 rows over 3 min) plus a live dashboard that refreshes every 2 s |
| Target table | `SS_DEMO_DB.PUBLIC.EVENTS` | `SSV2_QUICKSTART_DB.SSV2_SCHEMA.SSV2_QUICKSTART_USERS` |
| Default pipe (auto-created) | `EVENTS-STREAMING` | `SSV2_QUICKSTART_USERS-streaming` |
| Auth | Key-pair on your own user | Key-pair on a dedicated `SSV2_DEMO_USER` (`TYPE = SERVICE`) with `SSV2_DEMO_ROLE` |
| Main scripts | `generate_keys.py`, `stream_events.py` | `ssv2_demo.py`, `streamlit_app.py` |
| Python packages | `snowpipe-streaming`, `cryptography` | `snowpipe-streaming`, `faker` |
| Runbook | [Project_1/Snowpipe_Streaming_RUNBOOK.md](Project_1/Snowpipe_Streaming_RUNBOOK.md) | [Project_2/Snowpipe_Streaming2_RUNBOOK.md](Project_2/Snowpipe_Streaming2_RUNBOOK.md) |

## Repository layout

```
Snowflake_Snowpipe_Streaming_Streamlit_Projects/
├── .gitignore                         # excludes keys, profile.json, venvs for both projects
├── README.md
├── DEVELOPER_GUIDE.md                 # end-to-end build guide for both projects
├── Project_1/
│   ├── .gitignore                     # keys/, profile.json, .venv/
│   ├── generate_keys.py               # RSA key pair via Python cryptography
│   ├── stream_events.py               # producer; resumes from committed offset
│   ├── profile.json                   # generated at runtime (contains private key!)
│   ├── keys/rsa_key.p8 | rsa_key.pub  # key pair (private key is secret)
│   └── Snowpipe_Streaming_RUNBOOK.md
└── Project_2/
    ├── SKILL.md                       # source Cortex Code SSv2 Quickstart skill
    ├── ssv2_demo.py                   # Faker producer
    ├── streamlit_app.py               # Streamlit in Snowflake dashboard
    ├── profile.json                   # SDK profile -> rsa_key.p8
    ├── rsa_key.p8 | rsa_key.pub       # key pair (private key is secret)
    ├── ssv2_demo_sql.log              # every SQL statement executed
    ├── *.PNG                          # app registration + dashboard screenshots
    └── Snowpipe_Streaming2_RUNBOOK.md
```

## What you need

**Snowflake**
- An account identifier in `ORG-ACCOUNT` form. Get it with `SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();`
- A role that can create databases, users, roles and grants (`ACCOUNTADMIN`, or `SYSADMIN` + `SECURITYADMIN`).
- A warehouse such as `COMPUTE_WH`. Only the Project 2 dashboard needs it; streaming ingestion doesn't.
- A SQL client: Snowsight, the VS Code Snowflake extension, or SnowSQL. For the Project 2 `PUT` upload, use a client that can read local files.

**Local machine**
- Python 3.9+ (validated with 3.14).
- `pip install snowpipe-streaming` (validated with SDK v1.9.4), plus `cryptography` (Project 1) or `faker` (Project 2).
- OpenSSL for Project 2 key generation. Git for Windows bundles one at `C:\Program Files\Git\usr\bin\openssl.exe`. You can also use Project 1's `generate_keys.py`.
- Outbound HTTPS to `https://<ORG-ACCOUNT>.snowflakecomputing.com:443`.
- Optional: the Snowflake CLI (`snow`). `PUT` works without it.

**Values to set before running**

| Where | Setting |
| --- | --- |
| `Project_1/stream_events.py` | `ACCOUNT`, `USER`, `DATABASE`/`SCHEMA`/`TABLE`, `CHANNEL`, `NUM_ROWS` |
| `Project_2/profile.json` | `account`, `url`, `user`, `role`, `private_key_file` |
| `Project_2/ssv2_demo.py` | `DATABASE`, `SCHEMA`, `PIPE`, `DEMO_MINUTES`, `BATCH_SIZE` |
| `Project_2/streamlit_app.py` | `DATABASE`, `SCHEMA`, `TABLE`, `REFRESH_INTERVAL` |
| Project 2 Streamlit DDL | `QUERY_WAREHOUSE`, and the local path in the `PUT` command |

## Build steps (summary)

**Project 1**
1. `python -m venv .venv; .\.venv\Scripts\python -m pip install snowpipe-streaming cryptography`
2. `.\.venv\Scripts\python generate_keys.py`, then run the printed `ALTER USER ... SET RSA_PUBLIC_KEY=...`. Check for an existing key first.
3. Create `SS_DEMO_DB.PUBLIC.EVENTS`. No `CREATE PIPE` is needed.
4. Edit the constants, then run `.\.venv\Scripts\python stream_events.py`.
5. Verify with `SELECT COUNT(*) ...` and `SHOW CHANNELS IN SCHEMA SS_DEMO_DB.PUBLIC;`.

**Project 2**
1. Generate `rsa_key.p8` / `rsa_key.pub` with OpenSSL.
2. Create the DB, schema and table, `SSV2_DEMO_ROLE`, and `SSV2_DEMO_USER` (service user with the public key). Grant usage, transfer table ownership to the demo role, and grant `SELECT` back to your role.
3. `python -m venv ssv2_venv; .\ssv2_venv\Scripts\python.exe -m pip install snowpipe-streaming faker`
4. Create the stage, `PUT streamlit_app.py`, then `CREATE STREAMLIT ... SSV2_STREAMING_MONITOR`. Open it in Snowsight.
5. Run `.\ssv2_venv\Scripts\python.exe -u ssv2_demo.py` from inside `Project_2` and watch the dashboard.
6. Clean up by dropping the Streamlit app, stage, schema, user, role and database.

The [Developer Guide](DEVELOPER_GUIDE.md) has the full SQL, verification queries, monitoring, troubleshooting and production hardening.

## Key behaviours

- Default pipes (`<TABLE>-STREAMING`, with a hyphen) are **auto-created** on first use.
- Ingestion is **asynchronous**. Allow up to about a minute before rows can be queried.
- **Offsets are your responsibility.** Resume from `get_latest_committed_offset_token()` to avoid duplicates. Project 1 does this; Project 2 always starts at 1.
- Send native `dict`/`list` values for `VARIANT` columns, not JSON strings.
- V2 channels belong to the **pipe**. Use `SHOW CHANNELS IN SCHEMA`, not `IN TABLE`.

## Security

- `rsa_key.p8` and `profile.json` are secrets, so never commit them. `Project_1/profile.json` contains the private key inline.
- The root `.gitignore` excludes `keys/`, `*.p8`, `*.pem`, `*.pub`, `profile.json`, the venvs (`.venv/`, `ssv2_venv/`) and `.env` files for both projects. `Project_1/.gitignore` remains as well.
- `.gitignore` only stops untracked files from being added. If a key was already committed, run `git rm --cached <file>` and rotate the key.
- Rotate any key that has been shared or pushed.
