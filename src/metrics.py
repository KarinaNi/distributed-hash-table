"""
Metrics tracking module for Chord DHT.
Tracks churn rate, failure rate, latency, and other performance metrics.
"""

import time
from collections import deque
from typing import Dict, List, Optional
from threading import Lock


class MetricsTracker:
    """Tracks various metrics for Chord DHT performance analysis."""
    
    def __init__(self, window_size: int = 100):
        """
        Initialize metrics tracker.
        
        Args:
            window_size: Number of recent samples to keep for rolling averages
        """
        self.window_size = window_size
        self.lock = Lock()
        
        # Timing metrics
        self.lookup_times: deque = deque(maxlen=window_size)
        self.rpc_times: deque = deque(maxlen=window_size)
        self.file_op_times: Dict[str, deque] = {
            'put': deque(maxlen=window_size),
            'get': deque(maxlen=window_size),
            'delete': deque(maxlen=window_size)
        }
        self.stabilization_times: deque = deque(maxlen=window_size)
        
        # Churn metrics (node joins/leaves)
        self.node_joins: deque = deque(maxlen=window_size)
        self.node_leaves: deque = deque(maxlen=window_size)
        self.node_failures: deque = deque(maxlen=window_size)
        self.start_time = time.time()
        
        # Failure metrics
        self.rpc_failures: int = 0
        self.rpc_successes: int = 0
        self.file_op_failures: Dict[str, int] = {'put': 0, 'get': 0, 'delete': 0}
        self.file_op_successes: Dict[str, int] = {'put': 0, 'get': 0, 'delete': 0}
        
        # Operation counters
        self.total_lookups: int = 0
        self.total_rpc_calls: int = 0
        self.total_stabilizations: int = 0
        
        # RPC calls per operation tracking
        self.rpc_calls_per_operation: Dict[str, deque] = {
            'lookup': deque(maxlen=window_size),
            'put': deque(maxlen=window_size),
            'get': deque(maxlen=window_size),
            'delete': deque(maxlen=window_size),
            'stabilization': deque(maxlen=window_size)
        }
        
        # Failure recovery tracking
        self.failure_detection_times: deque = deque(maxlen=window_size)  # When failures detected
        self.failure_recovery_times: deque = deque(maxlen=window_size)  # When recovery completed
        self.failure_recovery_durations: deque = deque(maxlen=window_size)  # Time to recover
        
        # Network state
        self.max_nodes_seen: int = 0
        self.current_node_count: int = 0
        
    def record_lookup_time(self, duration: float):
        """Record a lookup operation duration."""
        with self.lock:
            self.lookup_times.append(duration)
            self.total_lookups += 1
    
    def record_rpc_time(self, duration: float, success: bool = True):
        """Record an RPC call duration and success/failure."""
        with self.lock:
            self.rpc_times.append(duration)
            self.total_rpc_calls += 1
            if success:
                self.rpc_successes += 1
            else:
                self.rpc_failures += 1
    
    def record_file_op_time(self, operation: str, duration: float, success: bool = True):
        """Record a file operation duration and success/failure."""
        with self.lock:
            if operation in self.file_op_times:
                self.file_op_times[operation].append(duration)
            if success:
                self.file_op_successes[operation] = self.file_op_successes.get(operation, 0) + 1
            else:
                self.file_op_failures[operation] = self.file_op_failures.get(operation, 0) + 1
    
    def record_rpc_calls_for_operation(self, operation: str, rpc_count: int):
        """Record the number of RPC calls made during an operation."""
        with self.lock:
            if operation in self.rpc_calls_per_operation:
                self.rpc_calls_per_operation[operation].append(rpc_count)
    
    def record_failure_detection(self):
        """Record when a failure is detected (e.g., node failure in finger table)."""
        with self.lock:
            self.failure_detection_times.append(time.time())
    
    def record_failure_recovery(self, detection_time: Optional[float] = None):
        """
        Record when recovery from a failure is completed.
        If detection_time is provided, calculates recovery duration.
        """
        with self.lock:
            recovery_time = time.time()
            self.failure_recovery_times.append(recovery_time)
            
            if detection_time is not None:
                recovery_duration = recovery_time - detection_time
                self.failure_recovery_durations.append(recovery_duration)
            elif self.failure_detection_times:
                # Use most recent detection time
                last_detection = self.failure_detection_times[-1]
                recovery_duration = recovery_time - last_detection
                self.failure_recovery_durations.append(recovery_duration)
    
    def record_stabilization_time(self, duration: float):
        """Record a stabilization operation duration."""
        with self.lock:
            self.stabilization_times.append(duration)
            self.total_stabilizations += 1
    
    def record_node_join(self):
        """Record a node join event."""
        with self.lock:
            self.node_joins.append(time.time())
            self.current_node_count += 1
            if self.current_node_count > self.max_nodes_seen:
                self.max_nodes_seen = self.current_node_count
    
    def record_node_leave(self):
        """Record a node leave event."""
        with self.lock:
            self.node_leaves.append(time.time())
            if self.current_node_count > 0:
                self.current_node_count -= 1
    
    def record_node_failure(self):
        """Record a node failure event."""
        with self.lock:
            self.node_failures.append(time.time())
            if self.current_node_count > 0:
                self.current_node_count -= 1
    
    def update_node_count(self, count: int):
        """Update the current node count."""
        with self.lock:
            self.current_node_count = count
            if count > self.max_nodes_seen:
                self.max_nodes_seen = count
    
    def get_churn_rate(self, window_seconds: float = 60.0) -> Dict[str, float]:
        """
        Calculate churn rate (joins/leaves per second) over a time window.
        
        Args:
            window_seconds: Time window in seconds (default: 60 seconds)
        
        Returns:
            Dictionary with join_rate, leave_rate, failure_rate, and total_churn_rate
        """
        with self.lock:
            current_time = time.time()
            cutoff_time = current_time - window_seconds
            
            # Count events in window
            joins_in_window = sum(1 for t in self.node_joins if t >= cutoff_time)
            leaves_in_window = sum(1 for t in self.node_leaves if t >= cutoff_time)
            failures_in_window = sum(1 for t in self.node_failures if t >= cutoff_time)
            
            join_rate = joins_in_window / window_seconds if window_seconds > 0 else 0.0
            leave_rate = leaves_in_window / window_seconds if window_seconds > 0 else 0.0
            failure_rate = failures_in_window / window_seconds if window_seconds > 0 else 0.0
            total_churn_rate = join_rate + leave_rate + failure_rate
            
            return {
                'join_rate': join_rate,
                'leave_rate': leave_rate,
                'failure_rate': failure_rate,
                'total_churn_rate': total_churn_rate,
                'joins_in_window': joins_in_window,
                'leaves_in_window': leaves_in_window,
                'failures_in_window': failures_in_window,
                'window_seconds': window_seconds
            }
    
    def get_failure_rate(self) -> Dict[str, float]:
        """
        Calculate failure rates for different operations.
        
        Returns:
            Dictionary with failure rates for RPC calls and file operations
        """
        with self.lock:
            total_rpc = self.rpc_successes + self.rpc_failures
            rpc_failure_rate = (self.rpc_failures / total_rpc * 100) if total_rpc > 0 else 0.0
            
            file_op_rates = {}
            for op in ['put', 'get', 'delete']:
                total = self.file_op_successes.get(op, 0) + self.file_op_failures.get(op, 0)
                if total > 0:
                    file_op_rates[op] = (self.file_op_failures.get(op, 0) / total * 100)
                else:
                    file_op_rates[op] = 0.0
            
            return {
                'rpc_failure_rate': rpc_failure_rate,
                'rpc_failures': self.rpc_failures,
                'rpc_successes': self.rpc_successes,
                'rpc_total': total_rpc,
                'file_op_failure_rates': file_op_rates,
                'file_op_failures': dict(self.file_op_failures),
                'file_op_successes': dict(self.file_op_successes)
            }
    
    def get_latency_stats(self) -> Dict[str, Dict[str, float]]:
        """
        Calculate latency statistics for different operations.
        
        Returns:
            Dictionary with min, max, avg, and median latencies for each operation type
        """
        with self.lock:
            def calc_stats(times: deque) -> Dict[str, float]:
                if not times:
                    return {'min': 0.0, 'max': 0.0, 'avg': 0.0, 'median': 0.0, 'count': 0}
                sorted_times = sorted(times)
                return {
                    'min': sorted_times[0],
                    'max': sorted_times[-1],
                    'avg': sum(sorted_times) / len(sorted_times),
                    'median': sorted_times[len(sorted_times) // 2],
                    'count': len(sorted_times)
                }
            
            return {
                'lookup': calc_stats(self.lookup_times),
                'rpc': calc_stats(self.rpc_times),
                'stabilization': calc_stats(self.stabilization_times),
                'file_put': calc_stats(self.file_op_times.get('put', deque())),
                'file_get': calc_stats(self.file_op_times.get('get', deque())),
                'file_delete': calc_stats(self.file_op_times.get('delete', deque()))
            }
    
    def get_rpc_calls_per_operation(self) -> Dict[str, Dict[str, float]]:
        """
        Get statistics on RPC calls per operation.
        
        Returns:
            Dictionary with min, max, avg, and median RPC calls for each operation type
        """
        with self.lock:
            def calc_stats(counts: deque) -> Dict[str, float]:
                if not counts:
                    return {'min': 0.0, 'max': 0.0, 'avg': 0.0, 'median': 0.0, 'count': 0}
                sorted_counts = sorted(counts)
                return {
                    'min': float(sorted_counts[0]),
                    'max': float(sorted_counts[-1]),
                    'avg': sum(sorted_counts) / len(sorted_counts),
                    'median': float(sorted_counts[len(sorted_counts) // 2]),
                    'count': len(sorted_counts)
                }
            
            return {
                'lookup': calc_stats(self.rpc_calls_per_operation.get('lookup', deque())),
                'put': calc_stats(self.rpc_calls_per_operation.get('put', deque())),
                'get': calc_stats(self.rpc_calls_per_operation.get('get', deque())),
                'delete': calc_stats(self.rpc_calls_per_operation.get('delete', deque())),
                'stabilization': calc_stats(self.rpc_calls_per_operation.get('stabilization', deque()))
            }
    
    def get_failure_recovery_stats(self) -> Dict[str, Dict[str, float]]:
        """
        Get statistics on failure recovery times.
        
        Returns:
            Dictionary with failure recovery statistics
        """
        with self.lock:
            def calc_stats(times: deque) -> Dict[str, float]:
                if not times:
                    return {'min': 0.0, 'max': 0.0, 'avg': 0.0, 'median': 0.0, 'count': 0}
                sorted_times = sorted(times)
                return {
                    'min': sorted_times[0],
                    'max': sorted_times[-1],
                    'avg': sum(sorted_times) / len(sorted_times),
                    'median': sorted_times[len(sorted_times) // 2],
                    'count': len(sorted_times)
                }
            
            return {
                'recovery_time': calc_stats(self.failure_recovery_durations),
                'failures_detected': len(self.failure_detection_times),
                'recoveries_completed': len(self.failure_recovery_times)
            }
    
    def get_summary(self) -> Dict:
        """
        Get a comprehensive summary of all metrics.
        
        Returns:
            Dictionary with all metrics aggregated
        """
        uptime = time.time() - self.start_time
        
        return {
            'uptime_seconds': uptime,
            'uptime_formatted': self._format_uptime(uptime),
            'node_count': {
                'current': self.current_node_count,
                'max_seen': self.max_nodes_seen
            },
            'operation_counts': {
                'total_lookups': self.total_lookups,
                'total_rpc_calls': self.total_rpc_calls,
                'total_stabilizations': self.total_stabilizations
            },
            'churn_rate': self.get_churn_rate(),
            'failure_rate': self.get_failure_rate(),
            'latency_stats': self.get_latency_stats(),
            'rpc_calls_per_operation': self.get_rpc_calls_per_operation(),
            'failure_recovery': self.get_failure_recovery_stats()
        }
    
    def _format_uptime(self, seconds: float) -> str:
        """Format uptime in human-readable format."""
        days = int(seconds // 86400)
        hours = int((seconds % 86400) // 3600)
        minutes = int((seconds % 3600) // 60)
        secs = int(seconds % 60)
        
        parts = []
        if days > 0:
            parts.append(f"{days}d")
        if hours > 0:
            parts.append(f"{hours}h")
        if minutes > 0:
            parts.append(f"{minutes}m")
        parts.append(f"{secs}s")
        
        return " ".join(parts)
    
    def reset(self):
        """Reset all metrics (useful for testing)."""
        with self.lock:
            self.lookup_times.clear()
            self.rpc_times.clear()
            for op_times in self.file_op_times.values():
                op_times.clear()
            self.stabilization_times.clear()
            self.node_joins.clear()
            self.node_leaves.clear()
            self.node_failures.clear()
            self.rpc_failures = 0
            self.rpc_successes = 0
            self.file_op_failures = {'put': 0, 'get': 0, 'delete': 0}
            self.file_op_successes = {'put': 0, 'get': 0, 'delete': 0}
            self.total_lookups = 0
            self.total_rpc_calls = 0
            self.total_stabilizations = 0
            for op_rpcs in self.rpc_calls_per_operation.values():
                op_rpcs.clear()
            self.failure_detection_times.clear()
            self.failure_recovery_times.clear()
            self.failure_recovery_durations.clear()
            self.start_time = time.time()

