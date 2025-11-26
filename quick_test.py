#!/usr/bin/env python3
"""Quick test: ping three nodes and check their status via RPC."""

import xmlrpc.client as rpc_cli
import sys

nodes = [
    ("127.0.0.1", 7001),
    ("127.0.0.1", 7002),
    ("127.0.0.1", 7003),
]

for ip, port in nodes:
    uri = f"http://{ip}:{port}"
    print(f"\nPinging {uri}...")
    try:
        proxy = rpc_cli.ServerProxy(uri, verbose=False)
        info = proxy.rpc_ping()
        print(f"  ✓ Node ID: {info.get('ip')}:{info.get('port')} (m={info.get('m')}, r={info.get('r')})")
    except Exception as e:
        print(f"  ✗ Error: {e}")
        sys.exit(1)

print("\n✓ All nodes are alive and responding!")
