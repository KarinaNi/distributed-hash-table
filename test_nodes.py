#!/usr/bin/env python3
"""
Test script to verify three-node ring and replication behavior.
"""
import xmlrpc.client as rpc_cli
import time
import sys

# Nodes in our ring
NODES = {
    9000: "http://127.0.0.1:9000",
    9001: "http://127.0.0.1:9001",
    9002: "http://127.0.0.1:9002",
}

def get_status(port):
    """Query node status via RPC."""
    try:
        proxy = rpc_cli.ServerProxy(NODES[port], verbose=False)
        info = proxy.rpc_ping()
        print(f"\n{'='*60}")
        print(f"Node on port {port}:")
        print(f"  m={info.get('m')}, r={info.get('r')}")
        
        # Try to get more detailed info by calling a custom RPC (if available)
        try:
            node_id = proxy.node_id
            successor = proxy.successor()
            predecessor = proxy.predecessor()
            successor_list = proxy.successor_list
            print(f"  Node ID: {node_id}")
            print(f"  Successor: {successor}")
            print(f"  Predecessor: {predecessor}")
            print(f"  Successor List: {successor_list}")
        except Exception as e:
            print(f"  (Limited info available: {e})")
        
        return True
    except Exception as e:
        print(f"Node on port {port} NOT reachable: {e}")
        return False

def main():
    print("Testing 3-node Chord ring...")
    print("Nodes: 9000 (create), 9001 (join), 9002 (join)")
    
    # Check if all nodes are alive
    all_alive = True
    for port in NODES:
        if not get_status(port):
            all_alive = False
    
    if not all_alive:
        print("\nWARNING: Not all nodes are reachable. Check if they're still running.")
        return
    
    print("\n" + "="*60)
    print("All three nodes are alive!")
    print("="*60)
    
    # Now try to put a file on node 9000 and verify it replicates
    print("\nAttempting to put a test file on node 9000...")
    try:
        proxy_9000 = rpc_cli.ServerProxy(NODES[9000], verbose=False)
        # Note: put() expects a file path; for testing we'd call put_primary directly
        # but that's internal. Instead, let's check data_store state after put
        print("(Skipping put test for now—requires file on disk)")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == '__main__':
    main()
