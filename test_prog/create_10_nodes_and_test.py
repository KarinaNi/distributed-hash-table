"""
Start 10 Chord nodes (non-interactive), run the test script, then shut down.
"""

import subprocess
import time
import sys
import os
from contextlib import suppress

BASE_PORT = 9000
NUM_NODES = 10
M_BITS = 5

# Path resolution
THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(THIS_DIR)
MAIN_PY = os.path.join(PROJECT_ROOT, "src", "main.py")
TEST_SCRIPT = os.path.join(THIS_DIR, "test_10_nodes.py")


def start_nodes():
    procs = []

    # Start root node
    print(f"Starting creator node on {BASE_PORT}...")
    p0 = subprocess.Popen(
        [sys.executable, MAIN_PY, "--port", str(BASE_PORT), "--create", str(M_BITS)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL
    )
    procs.append(p0)
    time.sleep(1)

    # Start joiners
    for i in range(1, NUM_NODES):
        port = BASE_PORT + i
        print(f"Starting join node on {port}...")
        p = subprocess.Popen(
            [sys.executable, MAIN_PY,
             "--port", str(port),
             "--join", "127.0.0.1", str(BASE_PORT)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
        procs.append(p)
        time.sleep(0.5)

    return procs


def stop_nodes(procs):
    print("\nStopping nodes...")
    for p in procs:
        with suppress(ProcessLookupError):
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=2)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError):
                p.kill()


def main():
    procs = start_nodes()

    print("\nWaiting 5 seconds for stabilization...\n")
    time.sleep(5)

    print("Running test...\n")
    subprocess.run([sys.executable, TEST_SCRIPT])

    stop_nodes(procs)
    print("\nAll nodes stopped. Done.\n")


if __name__ == "__main__":
    main()
