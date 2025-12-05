# Distributed Hash Table (Chord DHT)

A complete implementation of the Chord Distributed Hash Table protocol in Python. This project provides a peer-to-peer distributed storage system where nodes organize in a ring topology and automatically manage file storage, replication, and efficient lookups.

## Features

✅ **Week 1 (Oct 20-26)**: Socket connections via XML-RPC  
✅ **Week 2 (Oct 27 - Nov 2)**: Create ring, join, and leave operations  
✅ **Week 3 (Nov 3-9)**: Stabilization and successor management with finger tables  
✅ **Week 4 (Nov 10-16)**: Finger tables, building, and efficient lookups  
✅ **Week 5 (Nov 17-23)**: File operations and replica maintenance  
✅ **Week 6 (Nov 23-30)**: Churn rate, failure rate, latency, and performance metrics
✅ **Week 7 (Dec 1-7)**: Testing, improving, and finalizing with different physical and virtual machines

## Project Status: ✅ Working

### Core Functionality

- **Code compiles**: All Python files compile without syntax errors
- **Node operations**: Create, join, leave work correctly
- **Lookups**: `find_successor()` works with finger tables
- **File operations**: Put, get, delete, list all functional
- **Replication**: Automatic replica management works
- **Stabilization**: Automatic ring maintenance works
- **Metrics**: Comprehensive tracking system works

### Tests Passing

- **`test_correctness.py`**: ✅ Passes (churn, finger tables, file persistence)
- **`test_metrics.py`**: ✅ Passes (metrics collection)
- **Manual tests**: Node creation, ring creation, lookups, file operations all work

### Code Quality

- ✅ No linter errors
- ✅ Imports work correctly
- ✅ Main entry point functional

### Minor Notes

- Some older test files (`test_1_node.py`, `test_10_nodes.py`) may use outdated APIs, but the main `test_correctness.py` is comprehensive and passes
- Some TODO/FIXME comments exist but are for future enhancements, not critical bugs

### Summary

**The project is fully functional and ready for use.** All major features work:

- Distributed hash table with Chord protocol
- File storage and retrieval
- Automatic replication
- Fault tolerance
- Performance metrics
- Churn handling

The correctness test demonstrates the system handles node joins, leaves, failures, and file persistence correctly.

## Key Capabilities

- **Distributed Storage**: Files are automatically distributed across nodes based on consistent hashing
- **Automatic Replication**: Files are replicated on R successor nodes (default: 2 replicas) for fault tolerance
- **Efficient Lookups**: O(log n) lookup complexity using finger tables
- **Self-Healing**: Automatic stabilization and finger table maintenance
- **Data Persistence**: Files are automatically transferred when nodes join or leave
- **Fault Tolerance**: Can retrieve files from replicas if primary node fails
- **Performance Metrics**: Comprehensive tracking of churn rate, failure rate, latency, and network statistics

## Project Structure

```
distributed-hash-table-main/
├── src/
│   ├── node.py          # Core ChordNode class implementation
│   ├── main.py           # Main entry point for running nodes
│   ├── chord_rpc.py      # RPC communication utilities
│   ├── hashing.py        # Hashing functions for node/key IDs
│   ├── metrics.py        # Metrics tracking (churn, latency, failures)
│   ├── finger.py         # Finger table utilities
│   ├── dht_node.py       # File system-based node implementation
│   └── chord_base.py     # Base class for Chord nodes
├── test_prog/
│   ├── hash_test.py      # Socket-based hash test program
│   └── rpc_test.py       # RPC communication test program
├── requirements.txt
└── README.md
```

## Requirements

- Python 3.6+
- `termcolor` library (optional, for colored output - has fallback if not installed)

### Installation

```bash
# Install optional dependencies (for colored output)
pip install termcolor
```

Or add to `requirements.txt`:
```
termcolor
```

Note: The system will work without `termcolor` - it has a fallback implementation.

## How to Run the System

### Prerequisites

1. **Python Installation**: Ensure Python 3.6+ is installed
   ```bash
   python3 --version
   ```

2. **Navigate to Project Directory**:
   ```bash
   cd distributed-hash-table-main
   ```

### Running a Single Node (Create New Ring)

1. **Open Terminal 1** and run:
   ```bash
   cd src
   python3 main.py --port 8080 --create 5
   ```
   
   This creates a new Chord ring with:
   - Node running on port 8080
   - Identifier space of 5 bits (2^5 = 32 possible IDs)
   - Automatic stabilization enabled (every 5 seconds)

2. **Wait for initialization** - You should see:
   ```
   ============================================================
   Chord DHT Node
   ============================================================
   Starting node on 127.0.0.1:8080
   ============================================================
   
   Creating new ring...
   Ring created.
   
   Running in non-interactive mode. Press Ctrl+C to stop.
   ```

### Running Multiple Nodes (Join Existing Network)

1. **Keep Terminal 1 running** (the first node)

2. **Open Terminal 2** and run:
   ```bash
   cd src
   python3 main.py --port 8081 --create 5 --join 127.0.0.1 8080
   ```
   
   This joins the network via the node on port 8080.

3. **Open Terminal 3** (optional, for more nodes):
   ```bash
   cd src
   python3 main.py --port 8082 --create 5 --join 127.0.0.1 8080
   ```

4. **Wait 10-15 seconds** for automatic stabilization to complete. Nodes will:
   - Discover each other
   - Update finger tables
   - Transfer files if needed

### Interactive Mode

To use interactive commands, add the `--interactive` flag:

```bash
python3 main.py --port 8080 --create 5 --interactive
```

Then you can use commands like:
- `status` - View node status
- `put <key> <data>` - Store a file
- `get <key>` - Retrieve a file
- `list` - List all files
- `metrics` - View performance metrics
- `help` - Show all commands

### Running on Different Machines

To run nodes on different physical or virtual machines:

1. **On Machine 1** (IP: 192.168.1.100):
   ```bash
   python3 main.py --ip 192.168.1.100 --port 8080 --create 5
   ```

2. **On Machine 2** (IP: 192.168.1.101):
   ```bash
   python3 main.py --ip 192.168.1.101 --port 8080 --create 5 --join 192.168.1.100 8080
   ```

3. **On Machine 3** (IP: 192.168.1.102):
   ```bash
   python3 main.py --ip 192.168.1.102 --port 8080 --create 5 --join 192.168.1.100 8080
   ```

**Important Notes for Multi-Machine Setup:**
- Ensure all machines can reach each other (check firewall settings)
- Use the actual IP address of the first node (not 127.0.0.1)
- All nodes must use the same `-m` value (identifier space size)
- Ports must be accessible between machines

### Running Tests

1. **Correctness Test** (comprehensive churn and file persistence test):
   ```bash
   python3 test_prog/test_correctness.py
   ```

2. **Metrics Test** (verify metrics collection):
   ```bash
   python3 test_metrics.py
   ```

3. **Single Node Test**:
   ```bash
   python3 test_prog/test_1_node.py
   ```

4. **Multi-Node Test**:
   ```bash
   python3 test_prog/test_10_nodes.py
   ```

### Stopping Nodes

- **In non-interactive mode**: Press `Ctrl+C` in the terminal
- **In interactive mode**: Type `exit`, `quit`, or `close`
- **Graceful shutdown**: The node will transfer files to its successor before shutting down

## Quick Start

### 1. Create First Node (New Ring)

```bash
cd src
python main.py --port 8080 -m 5
```

This creates a new Chord ring with the first node on port 8080.

### 2. Join Network with Second Node

Open a new terminal:
```bash
cd src
python main.py --port 8081 -m 5 --join 127.0.0.1 8080
```

This joins the network via the node running on port 8080.

### 3. Add More Nodes

Open additional terminals:
```bash
# Terminal 3
python main.py --port 8082 -m 5 --join 127.0.0.1 8080

# Terminal 4
python main.py --port 8083 -m 5 --join 127.0.0.1 8080
```

## Command Line Options

```bash
python main.py [OPTIONS]
```

### Required Arguments
- `--port PORT` - Port number to bind to (required)

### Optional Arguments
- `--ip IP` - IP address to bind to (default: 127.0.0.1)
- `-m BITS` - Number of bits in identifier space (default: 5, creates 2^5 = 32 IDs)
- `--join IP PORT` - Join existing network via IP:PORT
- `-v, --verbose LEVEL` - Verbosity level: 0=minimal, 1=normal, 2=debug (default: 1)
- `--stabilize-interval SECONDS` - Stabilization interval in seconds (default: 5)
- `--no-auto-stabilize` - Disable automatic periodic stabilization

### Examples

```bash
# Create new ring with custom identifier space
python main.py --port 8080 -m 7

# Join network with debug output
python main.py --port 8081 -m 5 --join 127.0.0.1 8080 -v 2

# Join with custom stabilization interval
python main.py --port 8082 -m 5 --join 127.0.0.1 8080 --stabilize-interval 10

# Disable automatic stabilization (manual control)
python main.py --port 8083 -m 5 --join 127.0.0.1 8080 --no-auto-stabilize
```

## Interactive Commands

Once a node is running, you can use these commands interactively:

| Command | Shortcut | Description |
|---------|----------|-------------|
| `status` | `s` | Show node status, finger table, files, and known nodes |
| `join <ip> <port>` | `j` | Join network via another node |
| `create` | `c` | Create new ring (if not already in one) |
| `stabilize` | `stab` | Run stabilization manually |
| `leave` | `l` | Leave network gracefully (transfers files to successor) |
| `find <node_id>` | `f` | Find successor for given node ID |
| `fingers` | `ft` | Validate and display finger table |
| `put <key> <data>` | - | Store a file in the DHT |
| `get <key>` | - | Retrieve a file from the DHT |
| `delete <key>` | `del` | Delete a file from the DHT |
| `list` | `ls` | List all files stored on this node |
| `metrics` | `m` | Show comprehensive metrics summary |
| `churn [seconds]` | `c` | Show churn rate (default: 60s window) |
| `latency` | `l` | Show latency statistics |
| `help` | `h` | Show all available commands |
| `exit` / `quit` / `close` | - | Shutdown node |

## File Operations

### Storing Files

```bash
chord> put myfile.txt "Hello, World!"
File 'myfile.txt' stored successfully.
```

Files are automatically:
- Stored on the node responsible for the key's hash
- Replicated on R successor nodes (default: 2 replicas)
- Distributed across the network

### Retrieving Files

```bash
chord> get myfile.txt
File 'myfile.txt': Hello, World!
```

The system will:
- First try to retrieve from the responsible node
- Fall back to replica nodes if primary is unavailable

### Listing Files

```bash
chord> list
Files stored on this node:
  - myfile.txt (key_id=15)
  - data.json (key_id=22) [REPLICA]
Total: 2 file(s)
```

### Deleting Files

```bash
chord> delete myfile.txt
File 'myfile.txt' deleted successfully.
```

Deletes the file and all its replicas from the network.

## Testing Scenarios

### Scenario 1: Basic 2-Node Ring

**Terminal 1:**
```bash
python main.py --port 8080 -m 5
# Type: status
```

**Terminal 2:**
```bash
python main.py --port 8081 -m 5 --join 127.0.0.1 8080
# Type: status
```

Both nodes should show each other in their known nodes list.

### Scenario 2: 3+ Node Ring

1. Start node 1 on port 8080 (creates ring)
2. Start node 2 on port 8081 (joins via 8080)
3. Start node 3 on port 8082 (joins via 8080)
4. Wait 10-15 seconds for auto-stabilization
5. Check status on all nodes - finger tables should update

### Scenario 3: Testing Lookups

```bash
# In any running node
chord> find 5
chord> find 10
chord> find 20
```

### Scenario 4: File Storage and Retrieval

```bash
# Store a file
chord> put document.txt "This is my document"

# Retrieve the file
chord> get document.txt

# List files on this node
chord> list

# Delete the file
chord> delete document.txt
```

### Scenario 5: Graceful Leave

```bash
# In the node you want to leave
chord> leave
# Node will transfer files to successor and notify neighbors before leaving
```

### Scenario 6: Performance Metrics

```bash
# View comprehensive metrics
chord> metrics

# View churn rate (last 60 seconds)
chord> churn

# View churn rate with custom window (last 120 seconds)
chord> churn 120

# View latency statistics
chord> latency
```

## Architecture

### Components

1. **ChordNode** (`src/node.py`)
   - Core node implementation
   - Manages finger table, predecessors, successors
   - Handles join, leave, stabilize operations
   - Implements Chord protocol algorithms
   - File storage and replica management
   - RPC methods for remote operations

2. **Main Entry Point** (`src/main.py`)
   - Command-line interface
   - Automatic periodic stabilization
   - Interactive command processing
   - Status display and debugging

3. **RPC Communication** (`src/chord_rpc.py`)
   - XML-RPC server/client setup
   - Node-to-node communication
   - URI validation and proxy management

4. **Hashing** (`src/hashing.py`)
   - SHA-1 based hashing for node/key IDs
   - Consistent hashing implementation
   - Converts IP:port and file keys to IDs

5. **Metrics Tracking** (`src/metrics.py`)
   - Performance metrics collection
   - Churn rate calculation (joins/leaves/failures)
   - Failure rate tracking
   - Latency statistics (min, max, avg, median)
   - Thread-safe metrics aggregation

## Key Features Implemented

### Network Management
- ✅ Circular ID space with wrap-around logic
- ✅ Finger table management and incremental updates
- ✅ Periodic stabilization (every 5 seconds, configurable)
- ✅ Predecessor failure detection
- ✅ Graceful join and leave operations
- ✅ Automatic finger table validation and repair

### File Operations
- ✅ Distributed file storage based on key hashing
- ✅ Automatic replica management (2 replicas by default)
- ✅ File transfer on node join/leave
- ✅ Replica retrieval if primary node fails
- ✅ File operations: put, get, delete, list

### Efficiency
- ✅ O(log n) lookup complexity using finger tables
- ✅ Incremental finger table updates (one finger per cycle)
- ✅ Efficient successor/predecessor management
- ✅ Optimized RPC communication

### Reliability
- ✅ Error handling and recovery
- ✅ RPC-based node communication
- ✅ Serializable data structures for RPC
- ✅ Automatic data persistence on topology changes

### Performance Metrics
- ✅ Churn rate tracking (node joins/leaves/failures per second)
- ✅ Failure rate tracking (RPC and file operation failures)
- ✅ Latency statistics for all operations (lookups, RPC calls, file ops, stabilization)
- ✅ RPC calls per operation tracking (lookup, put, get, delete, stabilization)
- ✅ Failure recovery time tracking (detection to recovery duration)
- ✅ Operation counters (total lookups, RPC calls, stabilizations)
- ✅ Network state tracking (current/max nodes seen, uptime)
- ✅ Rolling window statistics (configurable sample window)
- ✅ Thread-safe metrics collection

## How It Works

### Consistent Hashing
- Each node gets an ID based on hash(IP:port)
- Each file key gets an ID based on hash(key)
- Files are stored on the node whose ID is closest to (or equal to) the file's key ID

### Finger Tables
- Each node maintains a finger table with m entries
- Finger[i] points to the successor of (node_id + 2^(i-1))
- Enables O(log n) lookups instead of O(n)

### Stabilization
- Runs automatically every 5 seconds
- Verifies and updates immediate successor
- Updates predecessor through notifications
- Maintains finger table entries
- Validates and repairs finger table

### Replication
- When a file is stored, it's replicated on R successor nodes
- Provides fault tolerance if primary node fails
- Replicas are automatically maintained

### File Transfer
- When a node joins: receives files from predecessor that should be on this node
- When a node leaves: transfers all files to successor
- Ensures no data loss during topology changes

### Performance Metrics
- **Churn Rate**: Tracks rate of node joins, leaves, and failures over time windows
- **Failure Rate**: Monitors RPC call failures and file operation failures
- **Latency Tracking**: Measures operation times for lookups, RPC calls, file operations, and stabilization
- **RPC Calls Per Operation**: Tracks number of RPC calls made during each operation type
- **Failure Recovery Time**: Measures time from failure detection to recovery completion
- **Statistics**: Provides min, max, average, and median values for all metrics
- **Network Monitoring**: Tracks current and maximum nodes seen, uptime, and operation counts

## Troubleshooting

### Port Already in Use
```bash
# Error: Address already in use
# Solution: Use a different port
python main.py --port 8084 -m 5
```

### Cannot Connect to Referral Node
```bash
# Error: Failed to add proxy
# Solution: Make sure the referral node is running first
# Start node 1, then node 2
```

### Stabilization Errors
- "Cannot stabilize: successor not in map" - Normal for single-node rings
- "Already had ID in map" - Normal, means node is already known
- Wait a few seconds for auto-stabilization to fix the ring

### File Not Found
- File may be stored on a different node
- Check if replicas exist: `list` command shows replica status
- Wait for stabilization to complete if node just joined

## Performance Metrics

The Chord DHT includes comprehensive performance metrics tracking to monitor system health and performance.

### Metrics Overview

The metrics system tracks:
- **Churn Rate**: Rate at which nodes join, leave, or fail (nodes/second)
- **Failure Rate**: Percentage of failed RPC calls and file operations
- **Latency**: Operation times for lookups, RPC calls, file operations, and stabilization
- **RPC Calls Per Operation**: Number of RPC calls made during each operation type
- **Failure Recovery Time**: Time from failure detection to recovery completion
- **Operation Counts**: Total number of lookups, RPC calls, and stabilizations
- **Network State**: Current and maximum nodes seen, node uptime

### Viewing Metrics

#### Comprehensive Metrics Summary

```bash
chord> metrics
```

Displays:
- Uptime and node count information
- Operation counts (lookups, RPC calls, stabilizations)
- Churn rate (joins/leaves/failures per second)
- Failure rates (RPC and file operations)
- Latency statistics (min, max, avg, median) for all operations
- RPC calls per operation statistics
- Failure recovery time statistics

#### Churn Rate

```bash
# Default: last 60 seconds
chord> churn

# Custom time window: last 120 seconds
chord> churn 120
```

Shows:
- Join rate (nodes joining per second)
- Leave rate (nodes leaving per second)
- Failure rate (nodes failing per second)
- Total churn rate
- Event counts in the time window

#### Latency Statistics

```bash
chord> latency
```

Displays latency statistics for:
- Lookup operations
- RPC calls
- Stabilization cycles
- File operations (put, get, delete)

Each shows: min, max, average, median, and sample count.

### Metrics Details

#### Churn Rate Calculation

Churn rate measures network stability by tracking:
- **Node Joins**: When nodes successfully join the network
- **Node Leaves**: When nodes gracefully leave the network
- **Node Failures**: When nodes fail unexpectedly (detected during stabilization)

The churn rate is calculated over a configurable time window (default: 60 seconds) and shows the rate of change in the network topology.

#### Failure Rate Tracking

Tracks failures for:
- **RPC Calls**: Failed remote procedure calls between nodes
- **File Operations**: Failed put, get, or delete operations

Failure rates are calculated as percentages: `(failures / total_attempts) * 100`

#### Latency Statistics

Latency is measured for:
- **Lookups**: Time to find successor for a given node ID
- **RPC Calls**: Time for remote procedure calls
- **File Operations**: Time for put, get, and delete operations
- **Stabilization**: Time for complete stabilization cycles

Statistics include:
- **Min**: Fastest operation
- **Max**: Slowest operation
- **Average**: Mean operation time
- **Median**: Middle value of all operations
- **Count**: Number of samples collected

#### RPC Calls Per Operation

Tracks the number of RPC calls made during each operation:
- **Lookup Operations**: RPC calls needed to find a successor
- **File Operations**: RPC calls for put, get, and delete operations
- **Stabilization**: RPC calls during stabilization cycles

This metric helps understand:
- Network efficiency (fewer RPCs = more efficient)
- Operation complexity (how many nodes are contacted)
- Performance optimization opportunities

Statistics include min, max, average, and median RPC calls per operation type.

#### Failure Recovery Time

Measures the time from when a failure is detected until recovery is complete:
- **Failure Detection**: When a node failure is detected (e.g., in finger table)
- **Recovery Completion**: When the system has recovered (e.g., removed failed node, updated tables)
- **Recovery Duration**: Time between detection and completion

This metric helps understand:
- System resilience (how quickly it recovers from failures)
- Network stability (faster recovery = more stable)
- Fault tolerance effectiveness

Statistics include min, max, average, and median recovery times, plus counts of failures detected and recoveries completed.

### Metrics Collection

Metrics are automatically collected during normal operation:
- All operations are timed and recorded
- Success/failure status is tracked
- Node events (join/leave/failure) are logged with timestamps
- Rolling window maintains recent samples (default: 100 samples per metric)

### RPC Methods for Metrics

Remote nodes can query metrics via RPC:
- `get_metrics_summary_rpc()` - Get full metrics summary
- `get_churn_rate_rpc(window_seconds)` - Get churn rate for time window
- `get_failure_rate_rpc()` - Get failure rate statistics
- `get_latency_stats_rpc()` - Get latency statistics
- `get_rpc_calls_per_operation_rpc()` - Get RPC calls per operation statistics
- `get_failure_recovery_stats_rpc()` - Get failure recovery time statistics

### Example Metrics Output

```
============================================================
METRICS SUMMARY
============================================================
Uptime: 5m 23s

Node Count:
  Current: 3
  Max Seen: 3

Operation Counts:
  Total Lookups: 45
  Total RPC Calls: 128
  Total Stabilizations: 12

Churn Rate (last 60s):
  Join Rate: 0.0167 nodes/sec
  Leave Rate: 0.0000 nodes/sec
  Failure Rate: 0.0000 nodes/sec
  Total Churn: 0.0167 nodes/sec
  Joins: 1, Leaves: 0, Failures: 0

Failure Rates:
  RPC Failure Rate: 2.34% (3/128)
  PUT Failure Rate: 0.00% (0/15)
  GET Failure Rate: 0.00% (0/12)
  DELETE Failure Rate: 0.00% (0/5)

Latency Statistics (ms):
  Lookup:
    Min: 1.23ms, Max: 15.67ms
    Avg: 4.56ms, Median: 3.89ms
    Samples: 45
  Rpc:
    Min: 0.89ms, Max: 12.34ms
    Avg: 3.21ms, Median: 2.78ms
    Samples: 128

RPC Calls Per Operation:
  Lookup:
    Min: 0.0, Max: 3.0
    Avg: 1.2, Median: 1.0
    Samples: 45
  Put:
    Min: 1.0, Max: 5.0
    Avg: 2.5, Median: 2.0
    Samples: 15

Failure Recovery:
  Recovery Time:
    Min: 10.5ms, Max: 250.3ms
    Avg: 85.2ms, Median: 75.0ms
    Samples: 8
  Failures Detected: 8
  Recoveries Completed: 8
============================================================
```

## Development

### Running Tests

The `test_prog/` directory contains test programs:
```bash
# Socket-based test
python test_prog/hash_test.py --port 8080 -m 5

# RPC-based test
python test_prog/rpc_test.py --port 8080 -m 5
```

## License

This project is part of a distributed systems course implementation.

## Contributing

This is an academic project. For questions or issues, please refer to the project repository.
