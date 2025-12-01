# Distributed Hash Table (Chord DHT)

A complete implementation of the Chord Distributed Hash Table protocol in Python. This project provides a peer-to-peer distributed storage system where nodes organize in a ring topology and automatically manage file storage, replication, and efficient lookups.

## Features

✅ **Week 1 (Oct 20-26)**: Socket connections via XML-RPC  
✅ **Week 2 (Oct 27 - Nov 2)**: Create ring, join, and leave operations  
✅ **Week 3 (Nov 3-9)**: Stabilization and successor management with finger tables  
✅ **Week 4+**: File operations and replica maintenance

## Key Capabilities

- **Distributed Storage**: Files are automatically distributed across nodes based on consistent hashing
- **Automatic Replication**: Files are replicated on R successor nodes (default: 2 replicas) for fault tolerance
- **Efficient Lookups**: O(log n) lookup complexity using finger tables
- **Self-Healing**: Automatic stabilization and finger table maintenance
- **Data Persistence**: Files are automatically transferred when nodes join or leave
- **Fault Tolerance**: Can retrieve files from replicas if primary node fails

## Project Structure

```
distributed-hash-table-main/
├── src/
│   ├── node.py          # Core ChordNode class implementation
│   ├── main.py           # Main entry point for running nodes
│   ├── chord_rpc.py      # RPC communication utilities
│   ├── hashing.py        # Hashing functions for node/key IDs
│   └── finger.py         # Finger table utilities
├── test_prog/
│   ├── hash_test.py      # Socket-based hash test program
│   └── rpc_test.py       # RPC communication test program
├── requirements.txt
└── README.md
```

## Requirements

- Python 3.6+
- `requests` library (for URI validation)

### Installation

```bash
pip install requests
```

Or add to `requirements.txt`:
```
requests
```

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

## Development

### Running Tests

The `test_prog/` directory contains test programs:
```bash
# Socket-based test
python test_prog/hash_test.py --port 8080 -m 5

# RPC-based test
python test_prog/rpc_test.py --port 8080 -m 5
```

## Project Status

- **Week 1**: ✅ Complete - Socket connections established
- **Week 2**: ✅ Complete - Create, join, leave operations
- **Week 3**: ✅ Complete - Stabilization and successor management with finger tables
- **Week 4+**: ✅ Complete - File operations and replica maintenance

## License

This project is part of a distributed systems course implementation.

## Contributing

This is an academic project. For questions or issues, please refer to the project repository.
