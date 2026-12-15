"""Run the optional background CPU allocation coordinator (no broker access)."""
import argparse
from pathlib import Path
import signal
from threading import Event

from .shared_cpu_budget import AllocationPolicy, SharedCPUCoordinator


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--policy", required=True, type=Path)
    args = parser.parse_args(argv)
    policy = AllocationPolicy.load(args.policy)
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    with SharedCPUCoordinator(args.directory, policy) as coordinator:
        while not stop.is_set():
            coordinator.publish_once()
            stop.wait(0.25)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
