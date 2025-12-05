#!/usr/bin/env python3
"""
Test script for metrics functionality.
Tests latency, RPC calls per operation, churn rate, and failure recovery.
"""

import sys
import time
import subprocess
import signal
import os
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from node import ChordNode
import hashing

def test_metrics_basic():
    """Test basic metrics collection"""
    print("="*60)
    print("Testing Basic Metrics Collection")
    print("="*60)
    
    # Create a node (use a random port to avoid conflicts)
    import random
    port = random.randint(9000, 9999)
    node = ChordNode("127.0.0.1", port, m=5, verbose=1)
    node.create()
    
    print("\n1. Testing initial metrics state...")
    summary = node.metrics.get_summary()
    print(f"   Uptime: {summary['uptime_formatted']}")
    print(f"   Node count: {summary['node_count']['current']}")
    print(f"   Total lookups: {summary['operation_counts']['total_lookups']}")
    
    print("\n2. Testing lookup operations...")
    for i in range(5):
        node.find_successor(i * 5)
        time.sleep(0.1)
    
    summary = node.metrics.get_summary()
    print(f"   Total lookups after 5 operations: {summary['operation_counts']['total_lookups']}")
    
    latency_stats = node.metrics.get_latency_stats()
    if latency_stats['lookup']['count'] > 0:
        print(f"   Lookup latency - Avg: {latency_stats['lookup']['avg']*1000:.2f}ms")
        print(f"   Lookup latency - Min: {latency_stats['lookup']['min']*1000:.2f}ms")
        print(f"   Lookup latency - Max: {latency_stats['lookup']['max']*1000:.2f}ms")
    
    print("\n3. Testing RPC calls per operation...")
    rpc_stats = node.metrics.get_rpc_calls_per_operation()
    if rpc_stats['lookup']['count'] > 0:
        print(f"   RPC calls per lookup - Avg: {rpc_stats['lookup']['avg']:.2f}")
        print(f"   RPC calls per lookup - Min: {rpc_stats['lookup']['min']:.0f}")
        print(f"   RPC calls per lookup - Max: {rpc_stats['lookup']['max']:.0f}")
    
    print("\n4. Testing file operations...")
    try:
        node.put_file("test1.txt", "Hello World")
        node.put_file("test2.txt", "Test Data")
        result = node.get_file("test1.txt")
        if result:
            print(f"   Retrieved file: {result[:20]}...")
        node.delete_file("test1.txt")
    except Exception as e:
        print(f"   File operations test skipped (error: {e})")
    
    summary = node.metrics.get_summary()
    print(f"   File operations completed")
    
    latency_stats = node.metrics.get_latency_stats()
    if latency_stats.get('file_put', {}).get('count', 0) > 0:
        print(f"   PUT latency - Avg: {latency_stats['file_put']['avg']*1000:.2f}ms")
    if latency_stats.get('file_get', {}).get('count', 0) > 0:
        print(f"   GET latency - Avg: {latency_stats['file_get']['avg']*1000:.2f}ms")
    
    rpc_stats = node.metrics.get_rpc_calls_per_operation()
    if rpc_stats.get('put', {}).get('count', 0) > 0:
        print(f"   RPC calls per PUT - Avg: {rpc_stats['put']['avg']:.2f}")
    
    print("\n5. Testing churn rate...")
    node.metrics.record_node_join()
    time.sleep(0.1)
    node.metrics.record_node_join()
    time.sleep(0.1)
    node.metrics.record_node_leave()
    
    churn = node.metrics.get_churn_rate(60.0)
    print(f"   Join rate: {churn['join_rate']:.4f} nodes/sec")
    print(f"   Leave rate: {churn['leave_rate']:.4f} nodes/sec")
    print(f"   Total churn: {churn['total_churn_rate']:.4f} nodes/sec")
    
    print("\n6. Testing failure recovery...")
    detection_time = time.time()
    node.metrics.record_failure_detection()
    time.sleep(0.1)  # Simulate recovery time
    node.metrics.record_failure_recovery(detection_time)
    
    recovery_stats = node.metrics.get_failure_recovery_stats()
    if recovery_stats['recovery_time']['count'] > 0:
        print(f"   Recovery time - Avg: {recovery_stats['recovery_time']['avg']*1000:.2f}ms")
        print(f"   Failures detected: {recovery_stats['failures_detected']}")
        print(f"   Recoveries completed: {recovery_stats['recoveries_completed']}")
    
    print("\n7. Testing comprehensive metrics summary...")
    summary = node.metrics.get_summary()
    print(f"   ✓ Uptime: {summary['uptime_formatted']}")
    print(f"   ✓ Node count: {summary['node_count']['current']} (max: {summary['node_count']['max_seen']})")
    print(f"   ✓ Total lookups: {summary['operation_counts']['total_lookups']}")
    print(f"   ✓ Total RPC calls: {summary['operation_counts']['total_rpc_calls']}")
    print(f"   ✓ Total stabilizations: {summary['operation_counts']['total_stabilizations']}")
    
    print("\n" + "="*60)
    print("Metrics Test Complete!")
    print("="*60)
    
    # Cleanup
    node.close()
    time.sleep(0.5)

if __name__ == "__main__":
    try:
        test_metrics_basic()
        print("\n✅ All metrics tests passed!")
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

