#!/usr/bin/env python3
"""
Churn + correctness test for Chord DHT.

- Start an initial ring of N nodes.
- Store a test key.
- Run several churn rounds:
    * kill a random node (not the creator)
    * start a new node that joins the ring
    * wait for stabilization
    * on each round, verify:
        - finger table validity via validate_finger_table()
        - successor lists via get_successor_list()
        - which nodes hold replicas of the test key via list_files()
"""

import subprocess
import sys
import os
import time
import random
import xmlrpc.client as rpc

# --- configuration -----------------------------------------------------------

BASE_PORT = 9100          # use 9100–… to avoid clashing with 9000 tests
INITIAL_NODES = 6         # total nodes at start (>= 3 recommended)
CHURN_ROUNDS = 3          # how many join/leave rounds to simulate
M_BITS = 5                # m for identifier space (same as your other tests)

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(THIS_DIR)
MAIN_PY = os.path.join(PROJECT_ROOT, "src", "main.py")

TEST_KEY = "churn_test_file"
TEST_DATA = "hello from churn correctness test"


# --- helpers ----------------------------------------------------------------

def start_node(port: int, create: bool, join_port: int | None = None) -> subprocess.Popen:
    """Start a Chord node process; return the Popen handle."""
    args = [sys.executable, MAIN_PY, "--port", str(port)]
    if create:
        args += ["--create", str(M_BITS)]
    else:
        assert join_port is not None
        args += ["--join", "127.0.0.1", str(join_port)]
    print(f"Starting {'creator' if create else 'join'} node on {port}...")
    p = subprocess.Popen(args)
    return p


def proxy_for(port: int) -> rpc.ServerProxy:
    return rpc.ServerProxy(f"http://127.0.0.1:{port}", allow_none=True)


def check_structures(live_nodes: list[int]) -> None:
    """
    For each live node:
      - call validate_finger_table()
      - call get_successor_list()
      - inspect list_files() to see where TEST_KEY is stored
    """
    print("\n=== Structure check on nodes:", live_nodes, "===\n")

    replica_locations: dict[str, list[tuple[int, bool]]] = {}

    for port in sorted(live_nodes):
        proxy = proxy_for(port)

        # basic info
        info = proxy.rpc_ping()
        m = info.get("m")
        r = info.get("r")

        # finger table validity
        try:
            ft_ok = proxy.validate_finger_table()
        except Exception as e:
            ft_ok = False
            print(f"Port {port}: validate_finger_table() raised {e}")

        # successor list
        try:
            succ_list = proxy.get_successor_list()
        except Exception as e:
            succ_list = []
            print(f"Port {port}: get_successor_list() raised {e}")

        print(f"Port {port}: m={m}, r={r}, finger_table_ok={ft_ok}, successor_list={succ_list}")

        # file replicas
        try:
            files = proxy.list_files()
        except Exception as e:
            print(f"  list_files() failed on {port}: {e}")
            continue

        for f in files:
            key = f.get("key")
            if key is None:
                continue
            if key not in replica_locations:
                replica_locations[key] = []
            replica_locations[key].append(
                (port, f.get("is_replica", False))
            )

    if replica_locations:
        print("\nReplica locations observed:")
        for key, holders in replica_locations.items():
            print(f"  Key '{key}': ", end="")
            holders_str = ", ".join(
                f"{port}{' (replica)' if is_replica else ' (primary?)'}"
                for port, is_replica in holders
            )
            print(holders_str)
    else:
        print("\nNo files stored on any node yet.")


def main() -> int:
    nodes: list[tuple[int, subprocess.Popen]] = []

    # 1) start creator
    creator_port = BASE_PORT
    creator_proc = start_node(creator_port, create=True)
    nodes.append((creator_port, creator_proc))
    time.sleep(1.5)

    # 2) start additional nodes that join via creator
    for i in range(1, INITIAL_NODES):
        port = BASE_PORT + i
        p = start_node(port, create=False, join_port=creator_port)
        nodes.append((port, p))
        time.sleep(0.7)

    live_ports = [port for port, _ in nodes]

    print("\nWaiting 5 seconds for initial stabilization...\n")
    time.sleep(5)

    # 3) Put a test key on the creator node
    print(f"Storing test key '{TEST_KEY}' on node {creator_port}...")
    creator_proxy = proxy_for(creator_port)
    try:
        ok = creator_proxy.put_file(TEST_KEY, TEST_DATA)
        print(f"put_file returned: {ok}")
    except Exception as e:
        print(f"Error calling put_file on port {creator_port}: {e}")

    # initial structure check
    check_structures(live_ports)

    # 4) Churn rounds: kill one join node, start a fresh one
    next_port = BASE_PORT + INITIAL_NODES

    for round_idx in range(1, CHURN_ROUNDS + 1):
        print(f"\n===== CHURN ROUND {round_idx} =====")

        # choose a victim that is not the creator
        victim_candidates = [port for port in live_ports if port != creator_port]
        if not victim_candidates:
            print("No join nodes left to kill; stopping churn.")
            break
        victim_port = random.choice(victim_candidates)

        # kill the victim
        print(f"Killing node on port {victim_port} to simulate leave/failure...")
        for (port, proc) in nodes:
            if port == victim_port:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                break
        # update live list
        live_ports = [p for p in live_ports if p != victim_port]
        nodes = [(p, proc) for (p, proc) in nodes if p != victim_port]

        # start a new node on a fresh port and join via creator
        print(f"Starting new node on port {next_port} joining via {creator_port}...")
        new_proc = start_node(next_port, create=False, join_port=creator_port)
        nodes.append((next_port, new_proc))
        live_ports.append(next_port)
        next_port += 1

        print("\nWaiting 5 seconds for stabilization after churn...\n")
        time.sleep(5)

        # check structures again
        check_structures(live_ports)

    # 5) cleanup
    print("\nStopping all nodes...")
    for _, proc in nodes:
        proc.terminate()
    for _, proc in nodes:
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()

    print("\nChurn correctness test complete.\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
