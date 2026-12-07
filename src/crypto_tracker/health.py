"""Health checks for the streaming side, meant to be run every few minutes by a scheduler.

    uv run python -m crypto_tracker.health lag          # is every consumer group running and keeping up?
    uv run python -m crypto_tracker.health freshness    # is the candle writer still writing?

Exit code 1 if a check fails.
"""

import argparse
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient

# Each consumer group and the topic it reads.
GROUPS = {"candle-builder": "trades", "candle-writer": "candles.1m", "trade-writer": "trades"}
DEFAULT_MAX_LAG = 100_000  # messages behind, summed over the topic's partitions
DEFAULT_MAX_AGE_S = 600  # the writer flushes every minute, so 10 minutes means it is stuck or down
LIVE_DIR = Path("data/candles_live")


def check_lag(bootstrap: str, groups: dict[str, str], max_lag: int) -> bool:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    # Only used to read the partitions' end offsets; it never joins a group.
    reader = Consumer({"bootstrap.servers": bootstrap, "group.id": "health-check", "enable.auto.commit": False})
    healthy = True
    try:
        described = admin.describe_consumer_groups(list(groups))
        for group, topic in groups.items():
            try:
                members = len(described[group].result().members)
                offsets = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])[group].result()
            except KafkaException as e:
                print(f"FAIL  {group:<16} {e.args[0].str()}")
                healthy = False
                continue
            committed = {tp.partition: tp.offset for tp in offsets.topic_partitions if tp.topic == topic and tp.offset >= 0}
            lag = sum(reader.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] - off
                      for p, off in committed.items())
            problems = []
            if not committed:
                problems.append("has never committed an offset")
            if members == 0:
                problems.append("has no running members")
            if lag > max_lag:
                problems.append(f"is more than {max_lag:,} messages behind")
            healthy &= not problems
            status = "FAIL" if problems else "ok"
            print(f"{status:<5} {group:<16} topic={topic:<11} members={members} lag={lag:,}"
                  + (f"  -> {', '.join(problems)}" if problems else ""))
    finally:
        reader.close()
    return healthy


def check_freshness(live_dir: Path, max_age_s: float) -> bool:
    today = datetime.now(UTC).date()
    files = [str(f) for d in (today - timedelta(days=1), today) for f in (live_dir / f"date={d}").glob("*.parquet")]
    newest = None
    if files:
        with duckdb.connect() as con:
            newest = con.execute("SELECT max(close_time) FROM read_parquet($files)", {"files": files}).fetchone()[0]
    if newest is None:
        print(f"FAIL  no live candles in {live_dir}/ for yesterday or today")
        return False
    age = time.time() - newest / 1000
    ok = age <= max_age_s
    print(f"{'ok' if ok else 'FAIL':<5} newest live candle closed {age:.0f}s ago (limit {max_age_s:.0f}s)")
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="check", required=True)
    lag = sub.add_parser("lag", help="consumer lag and running members of each group")
    lag.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    lag.add_argument("--group", action="append", metavar="GROUP=TOPIC",
                     help="a group to check and the topic it reads (repeatable; default: all of ours)")
    lag.add_argument("--max-lag", type=int, default=DEFAULT_MAX_LAG)
    fresh = sub.add_parser("freshness", help="age of the newest candle written by the candle writer")
    fresh.add_argument("--live-dir", type=Path, default=LIVE_DIR)
    fresh.add_argument("--max-age", type=float, default=DEFAULT_MAX_AGE_S, help="seconds")
    args = parser.parse_args()

    if args.check == "lag":
        groups = dict(g.split("=", 1) for g in args.group) if args.group else GROUPS
        healthy = check_lag(args.bootstrap, groups, args.max_lag)
    else:
        healthy = check_freshness(args.live_dir, args.max_age)
    if not healthy:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
