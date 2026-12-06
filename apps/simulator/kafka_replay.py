from __future__ import annotations

import argparse
import glob
import json
import os
import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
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
    return int(raw) if raw is not None else default


def _parse_float(name: str, default: float) -> float:
    raw = _env(name)
    return float(raw) if raw is not None else default


def _parse_optional_int(*names: str) -> int | None:
    for name in names:
        raw = _env(name)
        if raw is not None:
            return int(raw)
    return None


def _parse_optional_float(name: str) -> float | None:
    raw = _env(name)
    return float(raw) if raw is not None else None


def _parse_bool(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "t", "yes", "y", "on"}


def _parse_dt(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)


def ensure_topics(bootstrap: str, topics: Topics, partitions: int, replication: int) -> None:
    from kafka import KafkaAdminClient  # type: ignore[import-not-found]
    from kafka.admin import NewTopic  # type: ignore[import-not-found]

    print(f"[simulator] Ensuring Kafka topics exist @ {bootstrap} ...", flush=True)
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap,
        client_id="bus-simulator",
        request_timeout_ms=30_000,
    )
    existing = set(admin.list_topics())
    desired = [topics.br4, topics.br5, topics.br6]

    to_create = [
        NewTopic(name=t, num_partitions=partitions, replication_factor=replication)
        for t in desired
        if t not in existing
    ]
    if to_create:
        admin.create_topics(new_topics=to_create, validate_only=False)
    admin.close()
    print("[simulator] Kafka topics ready.", flush=True)


def build_producer(bootstrap: str):
    from kafka import KafkaProducer  # type: ignore[import-not-found]

    return KafkaProducer(
        bootstrap_servers=bootstrap,
        acks=1,
        linger_ms=50,
        retries=10,
        max_in_flight_requests_per_connection=5,
        request_timeout_ms=30_000,
        api_version_auto_timeout_ms=30_000,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )


def _iso_from_ts(ts: Any) -> str:
    if pd.isna(ts):
        return ""
    if isinstance(ts, pd.Timestamp):
        ts = ts.to_pydatetime()
    if isinstance(ts, datetime):
        return ts.replace(tzinfo=None).isoformat(timespec="seconds")
    return str(ts)


def load_route_mapping(csv_path: str | None) -> dict[str, tuple[int, str]]:
    """Return vehicle -> (route_id, route_no), keeping first route_id ascending per vehicle."""
    if not csv_path or not Path(csv_path).exists():
        print(f"[simulator] WARNING: mapping CSV not found ({csv_path}); route_id will default to -1.", flush=True)
        return {}
    mdf = pd.read_csv(csv_path)
    mdf["vehicle"] = mdf["vehicle"].astype(str).str.strip()
    mdf["route_id"] = pd.to_numeric(mdf["route_id"], errors="coerce")
    mdf["route_no"] = mdf["route_no"].astype(str).str.strip()
    mdf = mdf.dropna(subset=["vehicle", "route_id", "route_no"])
    mdf = mdf.sort_values(["route_id", "route_no"]).drop_duplicates(subset=["vehicle"], keep="first")
    return {
        str(r["vehicle"]): (int(r["route_id"]), str(r["route_no"]))
        for _, r in mdf.iterrows()
    }


def load_archive_waypoints(data_path: str, mapping: dict[str, tuple[int, str]]) -> pd.DataFrame:
    """
    Load HCMC bus GPS waypoints from:
      - a single JSON array file (e.g. /data/archive/sample.json)
      - a directory containing *.json files
      - a Parquet file (if explicitly provided)
    """
    p = Path(data_path)
    if p.suffix.lower() == ".parquet":
        print(f"[simulator] Reading Parquet: {data_path}", flush=True)
        df = pd.read_parquet(data_path)
        if "ping_timestamp" in df.columns and "event_dt" not in df.columns:
            df["event_dt"] = pd.to_datetime(df["ping_timestamp"], unit="us", utc=True).dt.tz_localize(None)
        return df

    if p.is_dir():
        json_files = sorted(glob.glob(str(p / "**" / "*.json"), recursive=True))
    else:
        json_files = [str(p)]

    if not json_files:
        raise FileNotFoundError(f"No JSON files found at {data_path}")

    records: list[dict[str, Any]] = []
    for jf in json_files:
        print(f"[simulator] Reading JSON: {jf}", flush=True)
        with open(jf, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        for item in payload:
            if item.get("msgType") != "MsgType_BusWayPoint":
                continue
            wp = item.get("msgBusWayPoint")
            if not isinstance(wp, dict):
                continue
            veh = wp.get("vehicle")
            dt_sec = wp.get("datetime")
            lon = wp.get("x")
            lat = wp.get("y")
            if not veh or dt_sec is None or lon is None or lat is None:
                continue
            route_id, route_no = mapping.get(str(veh), (-1, "UNKNOWN"))
            records.append(
                {
                    "vehicle": str(veh),
                    "route_id": int(route_id),
                    "route_no": str(route_no),
                    "driver": str(wp["driver"]) if wp.get("driver") else "",
                    "dt_sec": int(dt_sec),
                    "longitude": float(lon),
                    "latitude": float(lat),
                    "speed_kmh": float(wp["speed"]) if wp.get("speed") is not None else 0.0,
                    "ignition": 1 if wp.get("ignition") else 0,
                    "aircon": 1 if wp.get("aircon") else 0,
                    "working": 1 if wp.get("working") else 0,
                    "door_up": 1 if wp.get("door_up") else 0,
                    "door_down": 1 if wp.get("door_down") else 0,
                }
            )

    df = pd.DataFrame.from_records(records)
    if len(df) > 0:
        df["event_dt"] = pd.to_datetime(df["dt_sec"], unit="s", utc=True).dt.tz_localize(None)
    print(f"[simulator] Loaded waypoint records: {len(df):,}", flush=True)
    return df


def br4_msg(row: pd.Series) -> dict[str, Any]:
    return {
        "vehicle": str(row["vehicle"]),
        "route_id": int(row["route_id"]),
        "route_no": str(row["route_no"]),
        "driver": str(row["driver"]),
        "event_timestamp": _iso_from_ts(row["event_dt"]),
        "longitude": float(row["longitude"]),
        "latitude": float(row["latitude"]),
        "speed_kmh": float(row["speed_kmh"]),
        "ignition": int(row["ignition"]),
        "aircon": int(row["aircon"]),
        "door_up": int(row["door_up"]),
        "door_down": int(row["door_down"]),
    }


def br5_msg(row: pd.Series) -> dict[str, Any]:
    return {
        "route_id": int(row["route_id"]),
        "route_no": str(row["route_no"]),
        "vehicle": str(row["vehicle"]),
        "event_timestamp": _iso_from_ts(row["event_dt"]),
        "speed_kmh": float(row["speed_kmh"]),
    }


def br6_msg(row: pd.Series) -> dict[str, Any]:
    is_active = float(row["speed_kmh"]) > 1.0 or int(row["working"]) == 1 or int(row["ignition"]) == 1
    return {
        "route_id": int(row["route_id"]),
        "route_no": str(row["route_no"]),
        "vehicle": str(row["vehicle"]),
        "event_timestamp": _iso_from_ts(row["event_dt"]),
        "status": "active" if is_active else "idle",
    }


def sleep_until(target_monotonic: float, *, label: str) -> None:
    while True:
        now = time.monotonic()
        remaining = target_monotonic - now
        if remaining <= 0:
            return
        chunk = min(remaining, 2.0)
        if remaining > 5.0 and chunk >= 2.0:
            print(f"[simulator] {label}: sleeping {remaining:.1f}s ...", flush=True)
        time.sleep(chunk)


class EventRateLimiter:
    def __init__(self, events_per_second: int) -> None:
        self.events_per_second = events_per_second
        self.window_start = time.monotonic()
        self.emitted_in_window = 0

    def acquire(self) -> None:
        if self.events_per_second <= 0:
            return
        while True:
            now = time.monotonic()
            if now - self.window_start >= 1.0:
                self.window_start = now
                self.emitted_in_window = 0
            if self.emitted_in_window < self.events_per_second:
                self.emitted_in_window += 1
                return
            sleep_until(self.window_start + 1.0, label="rate_limit")


def replay(
    *,
    data_path: str,
    mapping_csv: str | None,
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
    max_events: int | None,
    max_sleep_seconds: float | None,
    mode: str,
    skip_sort: bool,
) -> None:
    mapping = load_route_mapping(mapping_csv)
    df = load_archive_waypoints(data_path, mapping)
    if len(df) == 0:
        print("[simulator] No waypoint rows loaded.", flush=True)
        return

    df = df[df["route_id"] >= 0].copy()

    if start_ts is not None:
        df = df[df["event_dt"] >= pd.Timestamp(start_ts)]
    if end_ts is not None:
        df = df[df["event_dt"] <= pd.Timestamp(end_ts)]

    if len(df) == 0:
        print("[simulator] No rows to replay after filtering.", flush=True)
        return

    if not skip_sort:
        print("[simulator] Sorting waypoints by event_dt...", flush=True)
        df = df.sort_values("event_dt", kind="mergesort").reset_index(drop=True)
    else:
        df = df.reset_index(drop=True)

    if window_minutes is not None and window_minutes > 0:
        min_dt = pd.Timestamp(df.iloc[0]["event_dt"]).to_pydatetime()
        max_dt = pd.Timestamp(df.iloc[-1]["event_dt"]).to_pydatetime()
        span_min = (max_dt - min_dt).total_seconds() / 60.0
        if span_min > window_minutes:
            rng = random.Random(seed)
            anchor_idx = rng.randrange(0, len(df))
            win_start = pd.Timestamp(df.iloc[anchor_idx]["event_dt"]).to_pydatetime()
            win_end = win_start + timedelta(minutes=window_minutes)
            before = len(df)
            sliced = df[(df["event_dt"] >= pd.Timestamp(win_start)) & (df["event_dt"] <= pd.Timestamp(win_end))]
            if len(sliced) > 0:
                df = sliced.reset_index(drop=True)
                print(
                    f"[simulator] Demo window: {window_minutes} min from {win_start.isoformat(timespec='seconds')} "
                    f"-> {win_end.isoformat(timespec='seconds')} (kept {len(df):,}/{before:,})",
                    flush=True,
                )

    if max_events is not None and max_events > 0 and len(df) > max_events:
        df = df.head(max_events).reset_index(drop=True)
        print(f"[simulator] Limiting to max_events={max_events:,} (demo)", flush=True)

    ensure_topics(bootstrap, topics, partitions=partitions, replication=replication)
    producer = build_producer(bootstrap)

    first_event_ts = pd.Timestamp(df.iloc[0]["event_dt"]).to_pydatetime()
    wall_start = time.monotonic()
    emitted = 0
    limiter = EventRateLimiter(max_rate)

    print(
        f"[simulator] Replaying {len(df):,} waypoints from {data_path}\n"
        f"  bootstrap={bootstrap}\n"
        f"  topics: br4={topics.br4}, br5={topics.br5}, br6={topics.br6}\n"
        f"  mode={mode}, speedup={speedup}x, max_rate={max_rate} events/s",
        flush=True,
    )

    for _, row in df.iterrows():
        if mode == "replay":
            evt_ts = pd.Timestamp(row["event_dt"]).to_pydatetime()
            virtual_elapsed = (evt_ts - first_event_ts).total_seconds()
            target_wall_elapsed = virtual_elapsed / max(speedup, 1e-9)
            now_wall_elapsed = time.monotonic() - wall_start
            if target_wall_elapsed > now_wall_elapsed:
                remaining = target_wall_elapsed - now_wall_elapsed
                if max_sleep_seconds is not None and remaining > max_sleep_seconds:
                    wall_start += remaining - max_sleep_seconds
                    remaining = max_sleep_seconds
                sleep_until(time.monotonic() + remaining, label="time_replay")

        limiter.acquire()

        veh_key = str(row["vehicle"])
        route_key = str(row["route_id"])

        producer.send(topics.br4, key=veh_key, value=br4_msg(row))
        producer.send(topics.br5, key=route_key, value=br5_msg(row))
        producer.send(topics.br6, key=route_key, value=br6_msg(row))

        emitted += 1
        if emitted % 5000 == 0:
            producer.flush(timeout=10)
            print(f"[simulator] emitted {emitted:,}/{len(df):,} waypoints", flush=True)

    producer.flush(timeout=30)
    producer.close(timeout=10)
    print("[simulator] Done.", flush=True)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Replay HCMC Bus JSON archive to Kafka topics (BR4-BR6).")
    parser.add_argument("--bootstrap", default=_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--data", default=_env("RAW_DATA_PATH") or _env("RAW_PARQUET_PATH", "/data/archive/sample.json"))
    parser.add_argument("--mapping", default=_env("MAPPING_CSV_PATH", "/data/archive/vehicle_route_mapping.csv"))
    parser.add_argument("--br4-topic", default=_env("BR4_TOPIC", "bus.br4.waypoints"))
    parser.add_argument("--br5-topic", default=_env("BR5_TOPIC", "bus.br5.headway"))
    parser.add_argument("--br6-topic", default=_env("BR6_TOPIC", "bus.br6.fleet_status"))
    parser.add_argument("--mode", choices=["replay", "rate"], default=_env("MODE", "rate"))
    parser.add_argument("--speedup", type=float, default=_parse_float("SPEEDUP", 120.0))
    parser.add_argument("--max-rate", type=int, default=_parse_int("MAX_RATE", 1500))
    parser.add_argument("--start-ts", type=str, default=_env("START_TS"))
    parser.add_argument("--end-ts", type=str, default=_env("END_TS"))
    parser.add_argument("--window-minutes", type=int, default=_parse_optional_int("WINDOW_MINUTES"))
    parser.add_argument("--max-events", type=int, default=_parse_optional_int("MAX_EVENTS", "MAX_TRIPS"))
    parser.add_argument("--max-sleep-seconds", type=float, default=_parse_optional_float("MAX_SLEEP_SECONDS"))
    parser.add_argument("--skip-sort", action="store_true", default=_parse_bool("SKIP_SORT", False))
    parser.add_argument("--partitions", type=int, default=_parse_int("TOPIC_PARTITIONS", 6))
    parser.add_argument("--replication", type=int, default=_parse_int("TOPIC_REPLICATION", 1))
    parser.add_argument("--seed", type=int, default=_parse_int("SEED", 42))
    args = parser.parse_args(argv)

    start_ts = _parse_dt(args.start_ts) if args.start_ts else None
    end_ts = _parse_dt(args.end_ts) if args.end_ts else None

    replay(
        data_path=args.data,
        mapping_csv=args.mapping,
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
        max_events=args.max_events,
        max_sleep_seconds=args.max_sleep_seconds,
        mode=args.mode,
        skip_sort=bool(args.skip_sort),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
