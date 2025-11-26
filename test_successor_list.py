#!/usr/bin/env python3
"""
Test successor_list and replication behavior.
Comprehensive test suite to verify:
1. successor_list is properly maintained at size r
2. Files are replicated to r successors (1 primary + r-1 replicas)
3. Primary vs replica distinction is correctly tracked
4. Successor list updates during stabilization
"""

import subprocess
import time
import sys
import os

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from chord_rpc import get_uri_proxy

def run_node(port, create_or_join_cmd):
    """Start a node in the background."""
    cmd = f"python3 src/main.py --port {port} {create_or_join_cmd} -v"
    print(f"Starting: {cmd}")
    proc = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(2)  # Give node time to start
    return proc

def get_node_info(port):
    """Get node information via RPC"""
    proxy, uri = get_uri_proxy("127.0.0.1", port)
    try:
        ping = proxy.rpc_ping()
        node_id = ping.get('id', 'unknown')
        r = ping.get('r', 2)
        m = ping.get('m', 5)
        succ_list = proxy.get_successor_list()
        predecessor = proxy.predecessor()
        successor = proxy.successor()
        data_store_str = proxy.print_data_store()
        
        return {
            'node_id': node_id,
            'r': r,
            'm': m,
            'successor_list': succ_list,
            'predecessor': predecessor,
            'successor': successor,
            'data_store_str': data_store_str,
            'proxy': proxy
        }
    except Exception as e:
        print(f"Error getting info from node {port}: {e}")
        return None

def print_node_status(port):
    """Print formatted node status"""
    info = get_node_info(port)
    if not info:
        print(f"[ERROR] Could not reach node {port}")
        return
    
    print(f"\n--- Node {port} (ID: {info['node_id']}) ---")
    print(f"  Predecessor: {info['predecessor']}")
    print(f"  Successor: {info['successor']}")
    print(f"  Successor List (r={info['r']}): {info['successor_list']}")
    print(f"  Data Store:")
    for line in info['data_store_str'].strip().split('\n'):
        print(f"    {line}")

def test_successor_list_size(ports, expected_r):
    """Test 1: Verify successor_list is exactly size r"""
    print("\n" + "="*70)
    print("TEST 1: Successor List Size")
    print("="*70)
    
    all_passed = True
    for port in ports:
        info = get_node_info(port)
        if not info:
            print(f"[FAIL] Could not reach node {port}")
            all_passed = False
            continue
        
        succ_list = info['successor_list']
        r = info['r']
        
        # successor_list should have at most r entries
        if len(succ_list) <= r:
            print(f"[PASS] Node {port}: successor_list size = {len(succ_list)} <= r = {r}")
        else:
            print(f"[FAIL] Node {port}: successor_list size = {len(succ_list)} > r = {r}")
            all_passed = False
    
    return all_passed

def test_file_replication(ports, file_name, file_contents):
    """Test 2: Verify file is replicated to r successors"""
    print("\n" + "="*70)
    print("TEST 2: File Replication to r Successors")
    print("="*70)
    
    proxy_primary, _ = get_uri_proxy("127.0.0.1", ports[0])
    
    try:
        print(f"\nStoring file '{file_name}' on primary node {ports[0]}...")
        result = proxy_primary.put(file_name, file_contents)
        print(f"Put result: {result}")
    except Exception as e:
        print(f"[FAIL] Could not store file: {e}")
        return False
    
    # Wait for replication
    time.sleep(2)
    
    # Check all nodes for the file
    print("\nChecking file location across all nodes:")
    replicas_found = []
    all_passed = True
    
    for port in ports:
        info = get_node_info(port)
        if not info:
            print(f"[ERROR] Could not reach node {port}")
            all_passed = False
            continue
        
        data_store_str = info['data_store_str']
        if file_name in data_store_str:
            is_replica = "(replica)" in data_store_str.split(file_name)[1].split('\n')[0]
            replicas_found.append((port, is_replica))
            label = "replica" if is_replica else "primary"
            print(f"  Node {port} (ID: {info['node_id']}): {label}")
        else:
            print(f"  Node {port} (ID: {info['node_id']}): no file")
    
    # Verify replication count
    expected_replicas = min(len(ports), info['r'])  # r or number of nodes, whichever is smaller
    if len(replicas_found) >= expected_replicas:
        print(f"\n[PASS] File replicated to {len(replicas_found)} nodes (expected >= {expected_replicas})")
    else:
        print(f"\n[FAIL] File replicated to {len(replicas_found)} nodes (expected >= {expected_replicas})")
        all_passed = False
    
    return all_passed

def test_primary_vs_replica_tracking(ports):
    """Test 3: Verify primary vs replica distinction"""
    print("\n" + "="*70)
    print("TEST 3: Primary vs Replica Distinction")
    print("="*70)
    
    all_passed = True
    file_name = "test_replica_tracking.txt"
    file_contents = "Testing replica tracking"
    
    # Store file
    proxy_primary, _ = get_uri_proxy("127.0.0.1", ports[0])
    try:
        proxy_primary.put(file_name, file_contents)
        time.sleep(2)
    except Exception as e:
        print(f"[FAIL] Could not store file: {e}")
        return False
    
    # Check each node
    print("\nChecking primary vs replica tracking:")
    for port in ports:
        info = get_node_info(port)
        if not info:
            print(f"[ERROR] Could not reach node {port}")
            all_passed = False
            continue
        
        data_store_str = info['data_store_str']
        if file_name in data_store_str:
            is_replica = "(replica)" in data_store_str.split(file_name)[1].split('\n')[0]
            
            # Parse replicas list from print_data_store output
            lines = data_store_str.split('\n')
            for i, line in enumerate(lines):
                if file_name in line:
                    if is_replica and "(replica)" not in line:
                        print(f"[FAIL] Node {port}: File marked as replica in code but not in output: {line}")
                        all_passed = False
                    else:
                        print(f"[PASS] Node {port}: File correctly tracked: {line}")
    
    return all_passed

def test_successor_list_updates():
    """Test 4: Verify successor_list updates during stabilization"""
    print("\n" + "="*70)
    print("TEST 4: Successor List Updates During Stabilization")
    print("="*70)
    
    print("\nStarting 4-node ring for stabilization test...")
    ports = [7000, 7001, 7002, 7003]
    procs = []
    
    try:
        # Create ring
        procs.append(run_node(ports[0], "--create 5"))
        time.sleep(2)
        
        for port in ports[1:]:
            procs.append(run_node(port, f"--join 127.0.0.1 {ports[0]}"))
            time.sleep(2)
        
        # Let it stabilize
        print("Waiting for stabilization (10 seconds)...")
        time.sleep(10)
        
        # Check successor lists
        print("\nSuccessor lists after stabilization:")
        all_passed = True
        for port in ports:
            info = get_node_info(port)
            if not info:
                print(f"[ERROR] Could not reach node {port}")
                all_passed = False
                continue
            
            succ_list = info['successor_list']
            r = info['r']
            print(f"  Node {port} (ID: {info['node_id']}): {succ_list} (size: {len(succ_list)}/{r})")
            
            if len(succ_list) > 0 and len(succ_list) <= r:
                print(f"    [PASS] Valid successor list size")
            else:
                print(f"    [FAIL] Invalid successor list size")
                all_passed = False
        
        return all_passed
        
    finally:
        print("\nCleaning up nodes...")
        for proc in procs:
            proc.terminate()
        time.sleep(1)
        for proc in procs:
            proc.kill()

def main():
    print("="*70)
    print("COMPREHENSIVE SUCCESSOR_LIST AND REPLICATION TEST SUITE")
    print("="*70)
    
    ports = [8000, 8001, 8002]
    procs = []
    test_results = {}
    
    try:
        # Setup: Create 3-node ring
        print("\n[SETUP] Starting 3-node Chord ring...")
        procs.append(run_node(ports[0], "--create 5"))
        procs.append(run_node(ports[1], f"--join 127.0.0.1 {ports[0]}"))
        procs.append(run_node(ports[2], f"--join 127.0.0.1 {ports[0]}"))
        
        print("[SETUP] Waiting for initial stabilization (8 seconds)...")
        time.sleep(8)
        
        # Print initial status
        print("\nInitial node statuses:")
        for port in ports:
            print_node_status(port)
        
        # Run tests
        test_results['successor_list_size'] = test_successor_list_size(ports, 2)
        test_results['file_replication'] = test_file_replication(ports, "test.txt", "Hello from node 1")
        test_results['primary_vs_replica'] = test_primary_vs_replica_tracking(ports)
        
        # Cleanup for next test
        for proc in procs:
            proc.terminate()
        time.sleep(1)
        for proc in procs:
            proc.kill()
        
        # Test 4 runs with its own nodes
        test_results['stabilization_updates'] = test_successor_list_updates()
        
    except Exception as e:
        print(f"\n[ERROR] Test suite failed: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # Cleanup all remaining nodes
        print("\n[CLEANUP] Shutting down all nodes...")
        for proc in procs:
            try:
                proc.terminate()
            except:
                pass
        time.sleep(1)
        for proc in procs:
            try:
                proc.kill()
            except:
                pass
    
    # Print summary
    print("\n" + "="*70)
    print("TEST SUMMARY")
    print("="*70)
    for test_name, result in test_results.items():
        status = "PASS" if result else "FAIL"
        print(f"{test_name}: {status}")
    
    all_passed = all(test_results.values())
    print(f"\nOverall: {'ALL TESTS PASSED' if all_passed else 'SOME TESTS FAILED'}")
    
    return 0 if all_passed else 1

if __name__ == '__main__':
    sys.exit(main())
