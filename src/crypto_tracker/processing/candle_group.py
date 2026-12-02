"""Launch several candle-builder processes in the same consumer group.

    uv run python -m crypto_tracker.processing.candle_group             # 2 consumers
    uv run python -m crypto_tracker.processing.candle_group -n 3        # 3 consumers

Each consumer is a separate OS process, exactly as if you had started
`python -m crypto_tracker.processing.candles` in separate terminals. Ctrl+C stops them all.
"""

import argparse
import signal
import subprocess
import sys


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-n", "--consumers", type=int, default=2)
    parser.add_argument("--group", default="candle-builder")
    args = parser.parse_args()

    procs = [
        subprocess.Popen([
            sys.executable, "-u", "-m", "crypto_tracker.processing.candles",
            "--name", f"consumer-{i}", "--group", args.group,
        ])
        for i in range(1, args.consumers + 1)
    ]
    print(f"Launched {len(procs)} consumers in group '{args.group}': pids {[p.pid for p in procs]}", flush=True)

    def stop_children(*_) -> None:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)

    signal.signal(signal.SIGTERM, stop_children)
    signal.signal(signal.SIGINT, stop_children)  # Ctrl+C also reaches the children directly; that's fine
    for p in procs:
        p.wait()
    print("All consumers stopped.")


if __name__ == "__main__":
    main()
