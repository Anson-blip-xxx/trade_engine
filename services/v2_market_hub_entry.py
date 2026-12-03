"""Public GET-only collector: Testnet signals or independent LIVE shadow data.

LIVE shadow is explicit, never routes orders/signals and never replaces the
Testnet execution quote client. Installing it is a separate rollout action.
"""

import json
import os
import shutil
import signal
import ssl
import threading
import time
from functools import partial
from http.client import HTTPSConnection

from services.v2_market_cycle_connections import (
    MarketCycleConnections,
    MarketCycleShutdownFailed,
)
from services.v2_market_parallel_reads import MarketReadShutdownFailed
from services.v2_quant_research import QuantResearch
from services.v2_s3_candles import CORRECTED_VERSION, PRICE_VERSION, STRUCTURE_VERSION
from services.v2_shared_market import IncrementalArchive, SharedMarketHub
from services.v2_testnet_inventory import deployment_database
from v2_core.public_market import BinancePublicMarket
from v2_core.scheduling import diagnostic_code
from v2_core.shared_market import HostBudget, MarketPolicy


def configured_feature_version(environ=None):
    """Explicit operator selection; never auto-activate a research candidate.

    V3/V4 remain replayable but are not daemon options: their cross-window
    ATR_EXPAND consumer is incompatible. V5 has a separately defined reference.
    """
    settings = os.environ if environ is None else environ
    version = settings.get("V2_MARKET_FEATURE_VERSION", PRICE_VERSION)
    if version not in {PRICE_VERSION, CORRECTED_VERSION, STRUCTURE_VERSION}:
        raise ValueError("MARKET_DAEMON_FEATURE_VERSION_UNSUPPORTED")
    return version


def configured_collect_workers(environ=None):
    settings = os.environ if environ is None else environ
    value = settings.get("V2_MARKET_COLLECT_WORKERS", "1")
    if type(value) is not str or value not in {str(n) for n in range(1, 9)}:
        raise ValueError("MARKET_COLLECT_WORKERS_INVALID")
    return int(value)


def configured_certified_candles(environ=None):
    settings = os.environ if environ is None else environ
    value = settings.get("V2_MARKET_CERTIFIED_CANDLES", "false")
    if type(value) is not str or value not in {"true", "false"}:
        raise ValueError("MARKET_CERTIFIED_CANDLES_MODE_INVALID")
    return value == "true"


def configured_pg_cycle_reuse(environ=None):
    settings = os.environ if environ is None else environ
    value = settings.get("V2_MARKET_PG_CYCLE_REUSE", "false")
    if type(value) is not str or value not in {"true", "false"}:
        raise ValueError("MARKET_PG_CYCLE_REUSE_MODE_INVALID")
    return value == "true"


def market_connection_factory():
    # Load trusted roots once per hub, not once per symbol/GET. The context is
    # configured before publication and never mutated after workers receive it.
    # Only the TLS policy is shared: every call still creates an independent
    # connection, preserving per-request timeout and guaranteed close behavior.
    context = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH)
    # Preserve HTTPSConnection's own default-context HTTP/1.1 settings too.
    context.set_alpn_protocols(["http/1.1"])
    if context.post_handshake_auth is not None:
        context.post_handshake_auth = True
    return partial(HTTPSConnection, context=context)


def create_hub(
    connect,
    cache,
    archive,
    *,
    feature_version,
    public_shadow=False,
    collect_workers=1,
    stop_requested=None,
    certified_candles=False,
):
    if type(public_shadow) is not bool:
        raise ValueError("MARKET_PUBLIC_SHADOW_MODE_INVALID")
    environment = "LIVE" if public_shadow else "SANDBOX"
    if type(certified_candles) is not bool or (public_shadow and certified_candles):
        raise ValueError("MARKET_CERTIFIED_CANDLES_TESTNET_ONLY")
    certificates = None
    if certified_candles:
        from v2_core.market_candle_certificates import CandleCertificates

        certificates = CandleCertificates(connect, environment)
    return SharedMarketHub(
        connect,
        transport=BinancePublicMarket(
            environment=environment,
            budget=HostBudget(connect, environment=environment, lane="market"),
            enabled=True,
            incremental=True,
            timeout=3,
            connection_factory=market_connection_factory(),
        ),
        cache=cache,
        archive=IncrementalArchive(archive, environment),
        clock_ms=lambda: time.time_ns() // 1000000,
        monotonic_ms=lambda: time.monotonic_ns() // 1000000,
        feature_version=feature_version,
        publish_signals=not public_shadow,
        # Priorities are read only, and still intersect the LIVE catalog. This
        # does not grant Testnet tradability to a LIVE-only listed contract.
        priority_environment="SANDBOX",
        collect_workers=collect_workers,
        stop_requested=stop_requested,
        candle_certificates=certificates,
        quant_research=None
        if public_shadow
        else QuantResearch(
            connect,
            archive=IncrementalArchive(archive, environment),
            environment=environment,
            clock_ms=lambda: time.time_ns() // 1000000,
        ),
    )


def main(*, public_shadow=False):
    import clickhouse_connect
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    feature_version = configured_feature_version()
    collect_workers = configured_collect_workers()
    certified_candles = configured_certified_candles()
    pg_cycle_reuse = configured_pg_cycle_reuse()
    if type(public_shadow) is not bool:
        raise ValueError("MARKET_PUBLIC_SHADOW_MODE_INVALID")
    if public_shadow and "V2_MARKET_FEATURE_VERSION" not in os.environ:
        raise ValueError("MARKET_PUBLIC_SHADOW_FEATURE_VERSION_REQUIRED")
    environment = "LIVE" if public_shadow else "SANDBOX"
    connect = deployment_database()
    cycle_connect = MarketCycleConnections(connect, enabled=pg_cycle_reuse)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    cache = redis.Redis(
        unix_socket_path="/var/lib/trade-engine-v2/redis.sock",
        socket_connect_timeout=3,
        socket_timeout=3,
        retry=Retry(NoBackoff(), 0),
    )
    archive = clickhouse_connect.get_client(
        host="127.0.0.1",
        port=18123,
        database="trade_v2_testnet",
        connect_timeout=3,
        send_receive_timeout=5,
    )
    try:
        with connect() as lock:
            lock.commit()
            lock.autocommit = True
            if not lock.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s,0))",
                ("v2-market-hub:" + environment,),
            ).fetchone()[0]:
                raise ValueError("MARKET_HUB_ALREADY_RUNNING")
            hub = create_hub(
                cycle_connect,
                cache,
                archive,
                feature_version=feature_version,
                public_shadow=public_shadow,
                collect_workers=collect_workers,
                stop_requested=stop.is_set,
                certified_candles=certified_candles,
            )
            while not stop.is_set():
                # Loss of this session fences the writer; do not reconnect it.
                lock.execute("SELECT 1")
                try:
                    with cycle_connect.cycle():
                        policy = MarketPolicy.read(cycle_connect, environment)
                        if (
                            shutil.disk_usage("/var/lib/trade-engine-v2").free
                            < policy.minimum_free_disk_gib * 1024**3
                        ):
                            raise ValueError("MARKET_DISK_RESERVE_REQUIRED")
                        result = hub.run_once()
                        interval = MarketPolicy.read(
                            cycle_connect, environment
                        ).interval_ms
                except MarketReadShutdownFailed:
                    # A daemon read that failed bounded shutdown is never
                    # reused or overlapped with a new batch. Process exit lets
                    # systemd reclaim its sockets/threads before restarting.
                    raise SystemExit("MARKET_READ_SHUTDOWN_FAILED") from None
                except MarketCycleShutdownFailed:
                    raise SystemExit("MARKET_CYCLE_CLOSE_FAILED") from None
                except Exception as exc:  # noqa: BLE001 - safe diagnostic code only
                    result = {"status": "RETRY", "reason": diagnostic_code(exc)}
                    interval = 5000
                print(json.dumps(result, sort_keys=True), flush=True)
                stop.wait(interval / 1000)
    finally:
        cache.close()
        archive.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-public-shadow", action="store_true")
    main(public_shadow=parser.parse_args().live_public_shadow)
