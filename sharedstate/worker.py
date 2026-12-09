"""Standalone worker process for shared-state load and fence tests."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import deque
from pathlib import Path
from typing import Any

from .contract import SEMANTIC_VERSION, semantic_key
from .store import SharedStateStore


def rss_kb() -> int:
    try:
        with open("/proc/self/status", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return 0


class EventLog:
    def __init__(self, path: str | None):
        self.path = Path(path) if path else None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = (
            open(self.path, "a", encoding="utf-8", buffering=1)
            if self.path is not None
            else None
        )

    def emit(self, payload: dict[str, Any]) -> None:
        payload = dict(payload)
        payload["_arrival_perf"] = time.perf_counter()
        line = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if self.handle is not None:
            self.handle.write(line + "\n")
            self.handle.flush()
        else:
            print(line, flush=True)

    def close(self) -> None:
        if self.handle is not None:
            self.handle.close()


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * fraction) - 1))
    return ordered[index]


class WorkerSession:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.store = SharedStateStore(args.db)
        self.con = self.store.connection()
        self.events = EventLog(args.events)
        self.initial_rss_kb = rss_kb()
        self.attempted = 0
        self.committed = 0
        self.errors = 0
        self.rejected_epoch = 0
        self.rejected_semantic = 0
        self.sequence = 0
        self.last_interval_committed = 0
        self.first_commit = False
        self.latencies: deque[float] = deque(maxlen=4096)
        self.started = time.perf_counter()
        self.last_stats = self.started
        self.last_heartbeat = self.started
        self.stop_path = Path(args.stop) if args.stop else None
        self.key_prefix = args.prefix or args.label

    def emit_ready(self) -> None:
        self.events.emit(
            {
                "type": "ready",
                "label": self.args.label,
                "pid": os.getpid(),
                "epoch": self.args.epoch,
                "semver": self.args.semver,
                "semantic_key": semantic_key(self.args.semver),
                "rss_kb": self.initial_rss_kb,
                "initial_rss_kb": self.initial_rss_kb,
                "uptime_s": 0.0,
            }
        )

    def emit_stats(self, *, final: bool = False) -> None:
        now = time.perf_counter()
        try:
            meta = self.store.meta(self.con)
            active = int(meta["active_epoch"]) == self.args.epoch
        except Exception:
            active = False
        current_rss = rss_kb()
        latency_values = list(self.latencies)
        interval = self.committed - self.last_interval_committed
        payload = {
            "type": "final" if final else "stats",
            "label": self.args.label,
            "pid": os.getpid(),
            "epoch": self.args.epoch,
            "semver": self.args.semver,
            "phase": meta["phase"] if "meta" in locals() else "unknown",
            "active": active,
            "attempted": self.attempted,
            "committed": self.committed,
            "interval_committed": interval,
            "sequence": self.sequence,
            "errors": self.errors,
            "rejected_epoch": self.rejected_epoch,
            "rejected_semantic": self.rejected_semantic,
            "rss_kb": current_rss,
            "initial_rss_kb": self.initial_rss_kb,
            "rss_delta_kb": current_rss - self.initial_rss_kb,
            "latency_p50_ms": percentile(latency_values, 0.50),
            "latency_p95_ms": percentile(latency_values, 0.95),
            "latency_p99_ms": percentile(latency_values, 0.99),
            "uptime_s": round(now - self.started, 3),
        }
        self.events.emit(payload)
        self.last_interval_committed = self.committed
        self.last_stats = now

    def should_stop(self) -> bool:
        if self.args.duration and time.perf_counter() - self.started >= self.args.duration:
            return True
        return bool(self.stop_path and self.stop_path.exists())

    def heartbeat_if_due(self) -> None:
        now = time.perf_counter()
        if now - self.last_heartbeat >= self.args.heartbeat_interval:
            try:
                self.store.heartbeat(self.args.epoch)
            except Exception:
                self.errors += 1
            self.last_heartbeat = now

    def run(self) -> int:
        self.emit_ready()
        expected_key = semantic_key(self.args.semver)
        last_meta_check = 0.0
        active = False
        try:
            initial_meta = self.store.meta(self.con)
            active = (
                int(initial_meta["active_epoch"]) == self.args.epoch
                and initial_meta["active_semantic_key"] == expected_key
            )
            self._was_active = active
            self.events.emit(
                {
                    "type": "authority",
                    "label": self.args.label,
                    "epoch": self.args.epoch,
                    "active": active,
                    "phase": initial_meta["phase"],
                    "uptime_s": 0.002,
                }
            )
            while not self.should_stop():
                now = time.perf_counter()
                if now - last_meta_check >= self.args.poll_interval:
                    try:
                        meta = self.store.meta(self.con)
                        active = (
                            int(meta["active_epoch"]) == self.args.epoch
                            and meta["active_semantic_key"] == expected_key
                        )
                        if active != getattr(self, "_was_active", None):
                            self.events.emit(
                                {
                                    "type": "authority",
                                    "label": self.args.label,
                                    "epoch": self.args.epoch,
                                    "active": active,
                                    "phase": meta["phase"],
                                    "uptime_s": round(now - self.started, 3),
                                }
                            )
                            self._was_active = active
                    except Exception:
                        self.errors += 1
                    last_meta_check = now
                if not active:
                    time.sleep(self.args.standby_sleep)
                    if now - self.last_stats >= self.args.stats_interval:
                        self.emit_stats()
                    self.heartbeat_if_due()
                    continue
                self.attempted += 1
                key = f"{self.key_prefix}:{self.attempted:010d}"
                value = f"{self.args.label}:{self.attempted}:{self.started}".encode()
                try:
                    result = self.store.write(
                        key,
                        value,
                        epoch=self.args.epoch,
                        expected_semantic_version=self.args.semver,
                        expected_semantic_key=expected_key,
                        handoff_id=None,
                        connection=self.con,
                    )
                except Exception as exc:
                    self.errors += 1
                    print(f"worker {self.args.label}: {exc}", file=sys.stderr, flush=True)
                    break
                if result.committed:
                    self.committed += 1
                    self.sequence = self.committed
                    self.latencies.append(
                        max(
                            0.0,
                            (time.perf_counter() - now) * 1000.0,
                        )
                    )
                    if not self.first_commit:
                        self.first_commit = True
                        self.events.emit(
                            {
                                "type": "first_commit",
                                "label": self.args.label,
                                "epoch": self.args.epoch,
                                "key": key,
                                "seq": result.seq,
                                "uptime_s": round(time.perf_counter() - self.started, 3),
                            }
                        )
                elif result.reason == "epoch":
                    self.rejected_epoch += 1
                elif result.reason == "semantic":
                    self.rejected_semantic += 1
                if self.args.min_interval_ms:
                    time.sleep(self.args.min_interval_ms / 1000.0)
                if time.perf_counter() - self.last_stats >= self.args.stats_interval:
                    self.emit_stats()
                self.heartbeat_if_due()
            self.emit_stats(final=True)
            return 0 if self.errors == 0 else 1
        except Exception as exc:
            self.errors += 1
            print(f"worker {self.args.label}: {exc}", file=sys.stderr, flush=True)
            return 1
        finally:
            self.con.close()
            self.events.close()


def attempt_once(args: argparse.Namespace) -> int:
    events = EventLog(args.events)
    store = SharedStateStore(args.db)
    key = args.once_key or f"once:{os.getpid()}"
    value = (args.once_value or f"{args.label}:{time.time()}").encode()
    result = store.write(
        key,
        value,
        epoch=args.epoch,
        expected_semantic_version=args.semver,
    )
    event = result.as_dict()
    event.update(
        {
            "type": "once_committed" if result.committed else "once_rejected",
            "semver": args.semver,
            "label": args.label,
            "pid": os.getpid(),
        }
    )
    if not result.committed:
        event["type"] = "once_rejected"
    events.emit(event)
    events.close()
    return result.exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--label", default="worker")
    parser.add_argument("--epoch", type=int, required=True)
    parser.add_argument("--semver", default=SEMANTIC_VERSION)
    parser.add_argument("--events")
    parser.add_argument("--stop")
    parser.add_argument("--prefix")
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--stats-interval", type=float, default=0.1)
    parser.add_argument("--poll-interval", type=float, default=0.02)
    parser.add_argument("--standby-sleep", type=float, default=0.002)
    parser.add_argument("--heartbeat-interval", type=float, default=0.5)
    parser.add_argument("--min-interval-ms", type=float, default=0.0)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--once-key")
    parser.add_argument("--once-value")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.once:
        return attempt_once(args)
    return WorkerSession(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
