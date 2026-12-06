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
