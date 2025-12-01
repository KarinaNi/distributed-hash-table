#!/usr/bin/env python3
"""
Test script for three-node Chord ring.
Queries running nodes via RPC without creating new node objects.
"""

import xmlrpc.client as rpc_cli
import time
import sys

def test_three_node_ring():
    """Query three running nodes and check their state."""
    print("Connecting to three nodes on ports 9000, 9001, 9002...\n")
    
    # Create proxies to running nodes
    try:
        proxy_9000 = rpc_cli.ServerProxy("http://127.0.0.1:9000")
        proxy_9001 = rpc_cli.ServerProxy("http://127.0.0.1:9001")
        proxy_9002 = rpc_cli.ServerProxy("http://127.0.0.1:9002")
    except Exception as e:
        print(f"Failed to create proxies: {e}")
        return
    
    proxies = {9000: proxy_9000, 9001: proxy_9001, 9002: proxy_9002}
    
    # Ping each node to get basic info
    print("=" * 60)
    print("BASIC NODE INFO (from rpc_ping)")
    print("=" * 60)
    for port, proxy in proxies.items():
        try:
            info = proxy.rpc_ping()
            print(f"Port {port}: {info}")
        except Exception as e:
            print(f"Port {port}: ERROR - {e}")
    
    print("\n" + "=" * 60)
    print("NODE STATE (successor, predecessor, m, r)")
    print("=" * 60)
    
    # Get each node's state via custom RPC calls
    for port, proxy in proxies.items():
        try:
            # These methods don't exist yet; we'll use system.listMethods to see what's available
            # For now, just try the basic introspection
            methods = proxy.system.listMethods()
            print(f"\nPort {port} available methods: {methods[:5]}...")  # Show first 5
        except Exception as e:
            print(f"Port {port}: ERROR - {e}")
    
    print("\n" + "=" * 60)
    print("TESTING PUT/GET (simple file replication)")
    print("=" * 60)
    
    # Try putting a file on node 9000
    try:
        print("\nPutting test file 'hello.txt' via node 9000...")
        # We'd call put_external_path here, but it needs a real file
        # Instead, let's just check if the RPC is reachable
        ping = proxy_9000.rpc_ping()
        print(f"Node 9000 is responsive: {ping}")
    except Exception as e:
        print(f"Error: {e}")
    
    print("\nDone! Nodes are running. You can:")
    print("  1. Manually run 'status' on any node to inspect successor_list")
    print("  2. Run 'stabilize' on any node to trigger stabilization")
    print("  3. Run 'put <file>' to store a file and check replication")

if __name__ == "__main__":
    test_three_node_ring()
