"""Secure credential loader for Trade Engine V3.

Supports three modes (never writes or logs plaintext secrets):
1. Direct environment variables (BINANCE_API_KEY / BINANCE_API_SECRET, TG_NOTIFY_TOKEN / TG_NOTIFY_CHAT_ID)
2. Standalone systemd encrypted credentials (zero database required!):
   - $CREDENTIALS_DIRECTORY/v3-exchange-creds  -> JSON {"BINANCE_API_KEY": "...", "BINANCE_API_SECRET": "..."}
   - $CREDENTIALS_DIRECTORY/v3-notifications   -> JSON {"TG_NOTIFY_TOKEN": "...", "TG_NOTIFY_CHAT_ID": "..."}
3. Legacy V2 PostgreSQL AES-256-GCM vault ($CREDENTIALS_DIRECTORY/v2-master-v1 + v2-notifications).
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path


@dataclass(frozen=True)
class ExchangeCredentials:
    api_key: str
    api_secret: str

    def __repr__(self) -> str:
        return "ExchangeCredentials(api_key=***, api_secret=***)"


@dataclass(frozen=True)
class TelegramCredentials:
    bot_token: str
    chat_id: str

    def __repr__(self) -> str:
        return "TelegramCredentials(bot_token=***, chat_id=***)"


def _vault_aad(tenant_id: str, credential_ref: str, environment: str, key_id: str) -> bytes:
    return json.dumps(
        ["trade-v2-vault-v1", tenant_id, credential_ref, environment, key_id],
        separators=(",", ":"),
    ).encode("utf-8")


def load_exchange_credentials(
    *,
    environment: str,
    account_id: str,
    pg_dsn: str,
) -> ExchangeCredentials:
    env_key = os.environ.get("BINANCE_API_KEY", "").strip()
    env_secret = os.environ.get("BINANCE_API_SECRET", "").strip()
    if env_key and env_secret:
        return ExchangeCredentials(api_key=env_key, api_secret=env_secret)

    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if not cred_dir:
        raise RuntimeError(
            "No BINANCE_API_KEY/BINANCE_API_SECRET or systemd CREDENTIALS_DIRECTORY configured"
        )

    # Mode 2: Standalone systemd LoadCredentialEncrypted JSON (zero PostgreSQL dependency!)
    standalone_path = Path(cred_dir) / "v3-exchange-creds"
    if standalone_path.is_file():
        data = json.loads(standalone_path.read_text(encoding="utf-8"))
        k = str(data.get("BINANCE_API_KEY", "")).strip()
        s = str(data.get("BINANCE_API_SECRET", "")).strip()
        if not k or not s:
            raise RuntimeError("Invalid v3-exchange-creds JSON")
        return ExchangeCredentials(api_key=k, api_secret=s)

    # Mode 3: Legacy V2 PostgreSQL AES-256-GCM vault
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    import psycopg

    with psycopg.connect(pg_dsn) as conn:
        row = conn.execute(
            """
            SELECT a.tenant_id::text, a.credential_ref::text, v.environment, v.key_id, v.nonce, v.ciphertext
            FROM trade_v2.v2_tenant_accounts a
            JOIN trade_v2.v2_credential_vault v
              ON v.tenant_id = a.tenant_id
             AND v.credential_ref = a.credential_ref
             AND v.environment = a.environment
            WHERE a.account_id = %s AND a.environment = %s
            LIMIT 1
            """,
            (account_id, environment),
        ).fetchone()

    if row is None:
        raise RuntimeError(
            f"No vault credentials found for account_id={account_id} environment={environment}"
        )

    tenant_id, cred_ref, env_name, key_id, nonce, ciphertext = row
    master_path = Path(cred_dir) / f"v2-master-{key_id}"
    master_key = master_path.read_bytes()
    if len(master_key) != 32:
        raise RuntimeError("Invalid master key length")

    plaintext = AESGCM(master_key).decrypt(
        bytes(nonce),
        bytes(ciphertext),
        _vault_aad(tenant_id, cred_ref, env_name, key_id),
    )
    api_key, api_secret = json.loads(plaintext.decode("utf-8"))
    return ExchangeCredentials(api_key=str(api_key), api_secret=str(api_secret))


def load_telegram_credentials() -> TelegramCredentials | None:
    token = os.environ.get("TG_NOTIFY_TOKEN", "").strip()
    chat_id = os.environ.get("TG_NOTIFY_CHAT_ID", "").strip()
    if token and chat_id:
        return TelegramCredentials(bot_token=token, chat_id=chat_id)

    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if not cred_dir:
        return None
    for name in ("v3-notifications", "v2-notifications"):
        notif_path = Path(cred_dir) / name
        if notif_path.is_file():
            data = json.loads(notif_path.read_text(encoding="utf-8"))
            t = str(data.get("TG_NOTIFY_TOKEN", "")).strip()
            c = str(data.get("TG_NOTIFY_CHAT_ID", "")).strip()
            if t and c:
                return TelegramCredentials(bot_token=t, chat_id=c)
    return None
