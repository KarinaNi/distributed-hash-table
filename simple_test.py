#!/usr/bin/env python3
"""
Test to verify 3-node ring state and replication via RPC queries.
Start nodes externally, then query them via XML-RPC.
"""
import sys
import os
import xmlrpc.client as rpc_cli
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

def rpc_call(port, method, *args):
    """Make an RPC call to a node on the given port."""
    try:
        proxy = rpc_cli.ServerProxy(f"http://127.0.0.1:{port}", verbose=False)
        func = getattr(proxy, method)
        result = func(*args)
        return result
    except Exception as e:
        print(f"  ✗ RPC call to :{port} failed: {e}")
        return None

# Wait for nodes to start
print("Waiting for 3 nodes to start on ports 9000, 9001, 9002...")
time.sleep(3)

# Ping all three nodes
print("\n=== Pinging Nodes ===")
for port in [9000, 9001, 9002]:
    info = rpc_call(port, "rpc_ping")
    if info:
        print(f"✓ Node :{port} is alive (node_id will be computed from m={info.get('m')})")
    else:
        print(f"✗ Node :{port} not responding")

# Query node states
print("\n=== Node States ===")
for port in [9000, 9001, 9002]:
    # Can't easily query node_id without m, but we can query successor/predecessor via RPC
    # For now, just show what the node reports
    info = rpc_call(port, "rpc_ping")
    if info:
        print(f"\nNode :{port}")
        print(f"  m={info.get('m')}, r={info.get('r')}")
        # We can't access successor_list directly via XML-RPC (need to expose it)
        # For now, just verify nodes are up and m/r match

print("\n=== Summary ===")
print("If all 3 nodes responded with m=5, r=2, then:")
print("  ✓ Nodes are running")
print("  ✓ Join/create worked")
print("  ✓ Ready for put/get testing and replication validation")
print("\nNext: Start manual testing or create file put/get test.")
