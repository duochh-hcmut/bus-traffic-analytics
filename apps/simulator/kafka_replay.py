from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class Topics:
    br4: str
    br5: str
    br6: str


def _env(name: str, default: str | None = None) -> str | None:
    v = os.getenv(name)
    return v if v is not None and v != "" else default


def _parse_int(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    return int(raw)


def _parse_float(name: str, default: float) -> float:
    raw = _env(name)
    if raw is None:
        return default
    return float(raw)

def _parse_optional_int(name: str) -> int | None:
    raw = _env(name)
    if raw is None:
        return None
    return int(raw)


def _parse_optional_float(name: str) -> float | None:
    raw = _env(name)
    if raw is None:
        return None
    return float(raw)

def _parse_bool(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    v = raw.strip().lower()
    return v in {"1", "true", "t", "yes", "y", "on"}


def _parse_dt(s: str) -> datetime:
    # Accept both "2025-01-15T14:30:00" and "2025-01-15 14:30:00"
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def ensure_topics(bootstrap: str, topics: Topics, partitions: int, replication: int) -> None:
    from kafka import KafkaAdminClient  # type: ignore[import-not-found]
    from kafka.admin import NewTopic  # type: ignore[import-not-found]

    print(f"[simulator] Ensuring Kafka topics exist @ {bootstrap} ...", flush=True)
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap,
        client_id="taxi-simulator",
        request_timeout_ms=30_000,
    )
    existing = set(admin.list_topics())
    desired = [topics.br4, topics.br5, topics.br6]

    to_create: list[NewTopic] = []
    for t in desired:
        if t not in existing:
            to_create.append(
                NewTopic(
                    name=t,
                    num_partitions=partitions,
                    replication_factor=replication,
                )
            )
    if to_create:
        admin.create_topics(new_topics=to_create, validate_only=False)
    admin.close()
    print("[simulator] Kafka topics ready.", flush=True)


def build_producer(bootstrap: str):
    from kafka import KafkaProducer  # type: ignore[import-not-found]

    return KafkaProducer(
        bootstrap_servers=bootstrap,
        # For a single-broker dev cluster, `acks=1` is the most reliable default.
        # `acks=all` can stall if broker ISR/minISR settings don't match expectations.
        acks=1,
        linger_ms=50,
        retries=10,
        max_in_flight_requests_per_connection=5,
        request_timeout_ms=30_000,
        api_version_auto_timeout_ms=30_000,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )


def _iso(dt: Any) -> str:
    if pd.isna(dt):
        return ""
    if isinstance(dt, pd.Timestamp):
        dt = dt.to_pydatetime()
    if isinstance(dt, datetime):
        # Keep it naive; Spark parses as timestamp in session timezone (UTC in your cluster).
        return dt.replace(tzinfo=None).isoformat(timespec="seconds")
    return str(dt)


def br4_msg(row: pd.Series) -> dict[str, Any]:
    return {
        "trip_id": int(row["trip_id"]),
        "pickup_datetime": _iso(row["pickup_datetime"]),
        "dropoff_datetime": _iso(row["dropoff_datetime"]),
        "pickup_zone_id": int(row["pickup_zone_id"]),
        "dropoff_zone_id": int(row["dropoff_zone_id"]),
        "trip_distance": float(row["trip_distance"]) if pd.notna(row["trip_distance"]) else 0.0,
    }


def br5_msg(row: pd.Series, rng: random.Random) -> dict[str, Any]:
    pu = row["pickup_datetime"]
    if isinstance(pu, pd.Timestamp):
        hour = int(pu.hour)
    else:
        hour = 12

    # Slightly more "realistic" than pure random:
    # - higher chance of no driver available during peak hours (7-10, 16-19)
    peak = 7 <= hour <= 10 or 16 <= hour <= 19
    base_avail = 0.55 if peak else 0.75

    return {
        "zone_id": int(row["pickup_zone_id"]),
        "event_timestamp": _iso(row["pickup_datetime"]),
        "driver_available": rng.random() < base_avail,
    }


def br6_msgs(row: pd.Series) -> list[dict[str, Any]]:
    zone = int(row["pickup_zone_id"])
    return [
        {"zone_id": zone, "event_timestamp": _iso(row["pickup_datetime"]), "status": "active"},
        {"zone_id": zone, "event_timestamp": _iso(row["dropoff_datetime"]), "status": "idle"},
    ]


def sleep_until(target_monotonic: float, *, label: str) -> None:
    """
    Sleep until `target_monotonic` (time.monotonic()), but print heartbeats for long waits.
    """
    while True:
        now = time.monotonic()
        remaining = target_monotonic - now
        if remaining <= 0:
            return

        # Chunk sleeps so long "virtual time" waits don't look like a hang.
        chunk = min(remaining, 2.0)
        if remaining > 5.0 and chunk >= 2.0:
            print(f"[simulator] {label}: sleeping {remaining:.1f}s ...", flush=True)
        time.sleep(chunk)


class TripRateLimiter:
    """
    Limits how many trips/sec we emit.

    Important: many TLC rows can share the same pickup timestamp (second resolution),
    so a naive per-second counter + `continue` can deadlock by re-processing the same row.
    This limiter blocks (sleeps) but always allows the caller to proceed afterwards.
    """

    def __init__(self, trips_per_second: int) -> None:
        self.trips_per_second = trips_per_second
        self.window_start = time.monotonic()
        self.emitted_in_window = 0

    def acquire(self) -> None:
        if self.trips_per_second <= 0:
            return

        while True:
            now = time.monotonic()
            if now - self.window_start >= 1.0:
                self.window_start = now
                self.emitted_in_window = 0

            if self.emitted_in_window < self.trips_per_second:
                self.emitted_in_window += 1
                return

            sleep_until(self.window_start + 1.0, label="rate_limit")


def replay(
    *,
    parquet_path: str,
    bootstrap: str,
    topics: Topics,
    speedup: float,
    max_rate: int,
    start_ts: datetime | None,
    end_ts: datetime | None,
    partitions: int,
    replication: int,
    seed: int,
    window_minutes: int | None,
    max_trips: int | None,
    max_sleep_seconds: float | None,
    mode: str,
    skip_sort: bool,
) -> None:
    cols = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
    ]

    print(f"[simulator] Reading parquet: {parquet_path}", flush=True)
    df = pd.read_parquet(parquet_path, columns=cols, engine="pyarrow")
    print(f"[simulator] Loaded rows: {len(df):,}", flush=True)
    df = df.rename(
        columns={
            "tpep_pickup_datetime": "pickup_datetime",
            "tpep_dropoff_datetime": "dropoff_datetime",
            "PULocationID": "pickup_zone_id",
            "DOLocationID": "dropoff_zone_id",
        }
    )

    df = df.dropna(subset=["pickup_datetime", "dropoff_datetime", "pickup_zone_id", "dropoff_zone_id"])
    df["pickup_zone_id"] = df["pickup_zone_id"].astype("int64")
    df["dropoff_zone_id"] = df["dropoff_zone_id"].astype("int64")

    if start_ts is not None:
        df = df[df["pickup_datetime"] >= pd.Timestamp(start_ts)]
    if end_ts is not None:
        df = df[df["pickup_datetime"] <= pd.Timestamp(end_ts)]

    if len(df) == 0:
        print("[simulator] No rows to replay after filtering.", flush=True)
        return

    # Demo convenience: choose a small contiguous time window from a random anchor,
    # so we don't have to replay the whole month to show "real-time updates" in the UI.
    if window_minutes is not None and window_minutes > 0:
        rng = random.Random(seed)
        anchor_idx = rng.randrange(0, len(df))
        anchor_ts = pd.Timestamp(df.iloc[anchor_idx]["pickup_datetime"]).to_pydatetime()
        win_start = anchor_ts
        win_end = anchor_ts + timedelta(minutes=window_minutes)
        before = len(df)
        df = df[(df["pickup_datetime"] >= pd.Timestamp(win_start)) & (df["pickup_datetime"] <= pd.Timestamp(win_end))]
        print(
            f"[simulator] Demo window: {window_minutes} min from {win_start.isoformat(timespec='seconds')} "
            f"→ {win_end.isoformat(timespec='seconds')}  (kept {len(df):,}/{before:,})",
            flush=True,
        )
        if len(df) == 0:
            print("[simulator] Demo window produced 0 rows; falling back to full filtered dataset.", flush=True)
            df = pd.read_parquet(parquet_path, columns=cols, engine="pyarrow").rename(
                columns={
                    "tpep_pickup_datetime": "pickup_datetime",
                    "tpep_dropoff_datetime": "dropoff_datetime",
                    "PULocationID": "pickup_zone_id",
                    "DOLocationID": "dropoff_zone_id",
                }
            )
            df = df.dropna(subset=["pickup_datetime", "dropoff_datetime", "pickup_zone_id", "dropoff_zone_id"])
            df["pickup_zone_id"] = df["pickup_zone_id"].astype("int64")
            df["dropoff_zone_id"] = df["dropoff_zone_id"].astype("int64")
            if start_ts is not None:
                df = df[df["pickup_datetime"] >= pd.Timestamp(start_ts)]
            if end_ts is not None:
                df = df[df["pickup_datetime"] <= pd.Timestamp(end_ts)]

    if not skip_sort:
        print("[simulator] Sorting by pickup_datetime (this can take a while on big files)...", flush=True)
        df = df.sort_values("pickup_datetime", kind="mergesort").reset_index(drop=True)
        print("[simulator] Sort complete.", flush=True)
    else:
        # Assume input parquet is already sorted by pickup_datetime.
        # This is useful for demo datasets pre-sorted offline.
        print("[simulator] Skip sort (SKIP_SORT enabled).", flush=True)

    if max_trips is not None and max_trips > 0 and len(df) > max_trips:
        df = df.head(max_trips).reset_index(drop=True)
        print(f"[simulator] Limiting to max_trips={max_trips:,} (demo)", flush=True)

    df["trip_id"] = df.index.astype("int64")  # stable within this replay run

    ensure_topics(bootstrap, topics, partitions=partitions, replication=replication)
    producer = build_producer(bootstrap)
    rng = random.Random(seed)

    # Use iloc: after filters + skip_sort, index is often NOT 0..n-1 (original Parquet labels).
    first_event_ts = pd.Timestamp(df.iloc[0]["pickup_datetime"]).to_pydatetime()
    wall_start = time.monotonic()
    emitted = 0
    limiter = TripRateLimiter(max_rate)

    print(
        f"[simulator] Replaying {len(df):,} trips from {parquet_path}\n"
        f"  bootstrap={bootstrap}\n"
        f"  topics: br4={topics.br4}, br5={topics.br5}, br6={topics.br6}\n"
        f"  mode={mode}, speedup={speedup}x, max_rate={max_rate} trips/s (<=0 disables)\n"
        f"  window_minutes={window_minutes}, max_trips={max_trips}, max_sleep_seconds={max_sleep_seconds}",
        flush=True,
    )

    for _, row in df.iterrows():
        if mode == "replay":
            pickup_ts = pd.Timestamp(row["pickup_datetime"]).to_pydatetime()
            virtual_elapsed = (pickup_ts - first_event_ts).total_seconds()
            target_wall_elapsed = virtual_elapsed / max(speedup, 1e-9)
            now_wall_elapsed = time.monotonic() - wall_start

            if target_wall_elapsed > now_wall_elapsed:
                remaining = target_wall_elapsed - now_wall_elapsed
                if max_sleep_seconds is not None and remaining > max_sleep_seconds:
                    # Fast-forward long idle gaps so demo doesn't stall.
                    adjust = remaining - max_sleep_seconds
                    wall_start += adjust
                    remaining = max_sleep_seconds
                sleep_until(time.monotonic() + remaining, label="time_replay")

        limiter.acquire()

        zone_key = int(row["pickup_zone_id"])

        producer.send(topics.br4, key=zone_key, value=br4_msg(row))
        producer.send(topics.br5, key=zone_key, value=br5_msg(row, rng))
        for msg in br6_msgs(row):
            producer.send(topics.br6, key=zone_key, value=msg)

        emitted += 1
        if emitted % 5000 == 0:
            producer.flush(timeout=10)
            print(f"[simulator] emitted {emitted:,}/{len(df):,} trips", flush=True)

    producer.flush(timeout=30)
    producer.close(timeout=10)
    print("[simulator] Done.", flush=True)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Replay TLC Parquet to Kafka topics (BR4–BR6).")
    parser.add_argument("--bootstrap", default=_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--parquet", default=_env("RAW_PARQUET_PATH", ""), required=False)
    parser.add_argument("--br4-topic", default=_env("BR4_TOPIC", "taxi.br4.trips_completed"))
    parser.add_argument("--br5-topic", default=_env("BR5_TOPIC", "taxi.br5.requests"))
    parser.add_argument("--br6-topic", default=_env("BR6_TOPIC", "taxi.br6.fleet_status"))
    parser.add_argument(
        "--mode",
        choices=["replay", "rate"],
        default=_env("MODE", "rate"),
        help="replay: respect event-time (with SPEEDUP); rate: emit at MAX_RATE and ignore time gaps (best for demos).",
    )
    parser.add_argument("--speedup", type=float, default=_parse_float("SPEEDUP", 120.0))
    parser.add_argument("--max-rate", type=int, default=_parse_int("MAX_RATE", 2000))
    parser.add_argument("--start-ts", type=str, default=_env("START_TS"))
    parser.add_argument("--end-ts", type=str, default=_env("END_TS"))
    parser.add_argument("--window-minutes", type=int, default=_parse_optional_int("WINDOW_MINUTES"))
    parser.add_argument("--max-trips", type=int, default=_parse_optional_int("MAX_TRIPS"))
    parser.add_argument("--max-sleep-seconds", type=float, default=_parse_optional_float("MAX_SLEEP_SECONDS"))
    parser.add_argument("--skip-sort", action="store_true", default=_parse_bool("SKIP_SORT", False))
    parser.add_argument("--partitions", type=int, default=_parse_int("TOPIC_PARTITIONS", 6))
    parser.add_argument("--replication", type=int, default=_parse_int("TOPIC_REPLICATION", 1))
    parser.add_argument("--seed", type=int, default=_parse_int("SEED", 42))
    args = parser.parse_args(argv)

    if not args.parquet:
        print("ERROR: --parquet or RAW_PARQUET_PATH is required.", file=sys.stderr)
        return 2

    start_ts = _parse_dt(args.start_ts) if args.start_ts else None
    end_ts = _parse_dt(args.end_ts) if args.end_ts else None

    replay(
        parquet_path=args.parquet,
        bootstrap=args.bootstrap,
        topics=Topics(br4=args.br4_topic, br5=args.br5_topic, br6=args.br6_topic),
        speedup=args.speedup,
        max_rate=args.max_rate,
        start_ts=start_ts,
        end_ts=end_ts,
        partitions=args.partitions,
        replication=args.replication,
        seed=args.seed,
        window_minutes=args.window_minutes,
        max_trips=args.max_trips,
        max_sleep_seconds=args.max_sleep_seconds,
        mode=args.mode,
        skip_sort=bool(args.skip_sort),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

