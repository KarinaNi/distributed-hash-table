#!/usr/bin/env python3
"""
Health check for 10 Chord nodes.
"""

import xmlrpc.client as rpc_cli
import sys

BASE_PORT = 9000
NUM_NODES = 10


def uri(port):
    return f"http://127.0.0.1:{port}"


def check_node(port):
    try:
        proxy = rpc_cli.ServerProxy(uri(port), verbose=False)
        info = proxy.rpc_ping()

        print(f"\n{'='*60}")
        print(f"Node {port} OK")
        print(f"m = {info.get('m')}, r = {info.get('r')}")
        return True
    except Exception as e:
        print(f"\n{'='*60}")
        print(f"Node {port} NOT reachable: {e}")
        return False


def main():
    print("Testing 10-node ring...\n")

    alive = 0
    for port in range(BASE_PORT, BASE_PORT + NUM_NODES):
        if check_node(port):
            alive += 1

    print(f"\n{alive}/{NUM_NODES} nodes responded.")
    print("Done.\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
