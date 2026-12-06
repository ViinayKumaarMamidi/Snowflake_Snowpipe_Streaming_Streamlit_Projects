"""Snowpipe Streaming (High-Performance) quickstart: stream demo rows into SS_DEMO_DB.PUBLIC.EVENTS."""

# Import Required Libraries 
import json
import os
import random
from datetime import datetime

# Snowflake Streaming Ingest Client 

from snowflake.ingest.streaming import StreamingIngestClient

ACCOUNT = "NTFFGXF-DMC00725"
USER = "VIINAYKUMAARMAMIDI"
DATABASE, SCHEMA, TABLE = "SS_DEMO_DB", "PUBLIC", "EVENTS"
CHANNEL = "channel_1"

# Insert 100 rows of demo data into the EVENTS table using Snowpipe Streaming (High-Performance) API
NUM_ROWS = 100

# import the private key and create a profile.json file for the Streaming Ingest Client

HERE = os.path.dirname(os.path.abspath(__file__))

PROFILE_PATH = os.path.join(HERE, "profile.json")


# Create a profile.json file for the Streaming Ingest Client
with open(os.path.join(HERE, "keys", "rsa_key.p8")) as f:
    private_key = f.read()

# Create a profile.json file for the Streaming Ingest Client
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


# Create a Streaming Ingest Client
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
