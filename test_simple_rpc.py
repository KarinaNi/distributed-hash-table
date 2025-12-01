#!/usr/bin/env python3
"""
Simple RPC test - ping nodes without creating them.
Assumes nodes are already running on 9000, 9001, 9002.
"""
import xmlrpc.client as rpc
import time

def test_nodes():
    ports = [9000, 9001, 9002]
    
    for port in ports:
        uri = f"http://127.0.0.1:{port}"
        print(f"\n--- Testing {uri} ---")
        try:
            proxy = rpc.ServerProxy(uri, verbose=False)
            info = proxy.rpc_ping()
            print(f"✓ Node {port}: {info}")
        except Exception as e:
            print(f"✗ Node {port}: {e}")

if __name__ == "__main__":
    test_nodes()
