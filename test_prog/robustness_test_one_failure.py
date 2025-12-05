#!/usr/bin/env python3
"""
Robustness test:
- Start a 10-node Chord ring
- Run a health check (all 10 nodes should respond)
- Simulate failure of one node
- Run the health check again (remaining nodes should still respond)
"""

import subprocess
import time
import sys
import os
from contextlib import suppress

BASE_PORT = 9000
NUM_NODES = 10
M_BITS = 5  # same as --create 5

# Paths relative to this file (inside test_prog/)
THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(THIS_DIR)
MAIN_PY = os.path.join(PROJECT_ROOT, "src", "main.py")
TEST_SCRIPT = os.path.join(THIS_DIR, "test_10_nodes.py")


def start_nodes():
    """Start 1 creator node and 9 join nodes. Returns list of subprocesses."""
    procs = []

    # Creator (9000)
    print(f"Starting creator node on {BASE_PORT}...")
    p0 = subprocess.Popen(
        [sys.executable, MAIN_PY,
         "--port", str(BASE_PORT),
         "--create", str(M_BITS)],
    )
    procs.append(p0)
    time.sleep(1)

    # Joiners 9001–9009
    for i in range(1, NUM_NODES):
        port = BASE_PORT + i
        print(f"Starting join node on {port}...")
        p = subprocess.Popen(
            [sys.executable, MAIN_PY,
             "--port", str(port),
             "--join", "127.0.0.1", str(BASE_PORT)],
        )
        procs.append(p)
        time.sleep(0.5)

    return procs


def stop_nodes(procs):
    """Terminate all nodes."""
    print("\nStopping nodes...")
    for p in procs:
        with suppress(ProcessLookupError, OSError):
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=2)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError, OSError):
                p.kill()


def run_health_test(label: str):
    """Run test_10_nodes.py with a label."""
    print(f"\n===== {label} =====\n")
    subprocess.run([sys.executable, TEST_SCRIPT])


def main():
    procs = start_nodes()

    try:
        print("\nWaiting 5 seconds for stabilization...\n")
        time.sleep(5)

        # Phase 1: all nodes present
        run_health_test("Health test with all 10 nodes (baseline)")

        # Phase 2: simulate node failure
        # procs[0] is 9000, procs[5] is roughly 9005
        failed_index = 5
        failed_port = BASE_PORT + failed_index
        print(f"\nSimulating failure of node on port {failed_port}...\n")

        with suppress(ProcessLookupError, OSError):
            procs[failed_index].terminate()

        time.sleep(3)  # allow some time after failure

        # Phase 3: check health again after failure
        run_health_test(f"Health test after failure of node {failed_port}")

    finally:
        stop_nodes(procs)
        print("\nAll nodes stopped. Robustness test complete.\n")


if __name__ == "__main__":
    main()
