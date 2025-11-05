# distributed-hash-table
Implementation of a structure p2p system.


# Distributed Hash Table (Chord DHT)Implementation of a structured P2P system using the Chord protocol for distributed hash tables.

## Features- 
✅ **Week 1 (Oct 20-26)**: Socket connections via XML-RPC- 
✅ **Week 2 (Oct 27 - Nov 2)**: Create ring, join, and leave operations- 
✅ **Week 3 (Nov 3-9)**: Stabilization and successor management with finger tables

## Project Structure
distributed-hash-table-main/
├── src/
│ ├── node.py # Core ChordNode class implementation
│ ├── main.py # Main entry point for running nodes
│ ├── chord_rpc.py # RPC communication utilities
│ ├── hashing.py # Hashing functions for node/key IDs
│ ├── finger.py # Finger table utilities
│ └── transport.py # (Placeholder)
├── test_prog/
│ ├── hash_test.py # Socket-based hash test program
│ └── rpc_test.py # RPC communication test program
├── requirements.txt
└── README.md


## Requirements-
 Python 3.6+
 - `requests` library (for URI validation)
 
 Install dependencies:
 ```bash
 pip install requests
 ```
 
 Or add to `requirements.txt`:
Or add to requirements.txt:

req Quueststart

### 1. Create First Node (New Ring)

```bash
cd src
python main.py --port 8080 -m 5
```
This creates a new Chord ring with the first node on port 8080.

### 2. Join Network with Second NodeOpen a new terminal:
```bash
cd src
python main.py --port 8081 -m 5 --join 127.0.0.1 8080
```
This joins the network via the node running on port 8080.

### 3. Add More NodesOpen additional terminals:
```bash 
# Terminal 3 
python main.py --port 8082 -m 5 --join 127.0.0.1 8080

# Terminal4
python main.py --port 8083 -m 5 --join 127.0.0.1 8080
```

## Command Line Options
```bash
python main.py [OPTIONS]
```

### Required Arguments- 
`--port PORT` - Port number to bind to (required)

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
## Interactive CommandsOnce a node is running, you can use these commands interactively:
| Command | Shortcut | Description |
|---------|----------|-------------|
| `status` | `s` | Show node status, finger table, and known nodes |
| `join <ip> <port>` | `j` | Join network via another node |
| `create` | `c` | Create new ring (if not already in one) |
| `stabilize` | `stab` | Run stabilization manually |
| `leave` | `l` | Leave network gracefully |
| `find <node_id>` | `f` | Find successor for given node ID |
| `help` | `h` | Show all available commands |
| `exit` / `quit` | - | Shutdown node |

### Example Interactive Session
Quick Start
1. Create First Node (New Ring)
cd src
python main.py --port 8080 -m 5 Basic 2-Node Ring

**Terminal 1:**
```bash
python main.py --port 8080 -m 5# Type: status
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

### Scenario 4: Graceful Leave
```bash
# In the node you want to leave
chord> leave# Node will notify predecessor and successor before leaving
```

## Architecture
### Components
1. **ChordNode** (`src/node.py`)   
- Core node implementation   
- Manages finger table, predecessors, successors   
- Handles join, leave, stabilize operations   
- Implements Chord protocol algorithms

2. **Main Entry Point** (`src/main.py`)   
- Command-line interface   
- Automatic periodic stabilization   
- Interactive command processing

3. **RPC Communication** (`src/chord_rpc.py`)   
- XML-RPC server/client setup   
- Node-to-node communication

4. **Hashing** (`src/hashing.py`)   
- SHA-1 based hashing for node/key IDs   
- Consistent hashing implementation

## Key Features Implemented
- ✅ Circular ID space with wrap-around logic
- ✅ Finger table management and updates
- ✅ Periodic stabilization (every 5 seconds)
- ✅ Predecessor failure detection
- ✅ Graceful join and leave operations
- ✅ Error handling and recovery
- ✅ RPC-based node communication
- ✅ Serializable data structures for RPC

## Troubleshooting
### Port Already in Use
```bash
# Error: Address already in use
# Solution: Use a different port
python main.py --port 8084 -m 5
```
### Cannot Connect to Referral Node
```bash
# Error: Failed to add proxy# Solution: Make sure the referral node is running first
# Start node 1, then node 2
```
### Stabilization Errors
- "Cannot stabilize: successor not in map" - Normal for single-node rings
- "Already had ID in map" - Normal, means node is already known
- Wait a few seconds for auto-stabilization to fix the ring## Development

### Running Tests The `test_prog/` directory contains test programs:
```bash
# Socket-based test
python test_prog/hash_test.py --port 8080 -m 5

# RPC-based test
python test_prog/rpc_test.py --port 8080 -m 5
```
## Project Status
- **Week 1**: ✅ Complete - Socket connections established
- **Week 2**: ✅ Complete - Create, join, leave operations
- **Week 3**: ✅ Complete - Stabilization and successor management

This creates a new Chord ring with the first node on port 8080.

2. Join Network with Second Node
Open a new terminal:
```bash
cd src
python main.py --port 8081 -m 5 --join 127.0.0.1 8080
```
This joins the network via the node running on port 8080.

3. Add More Nodes

Open additional terminals:

# Terminal 3
```bash
python main.py --port 8082 -m 5 --join 127.0.0.1 8080
```
# Terminal 4
```bash 
python main.py --port 8083 -m 5 --join 127.0.0.1 8080
```
Command Line Options: 
```bash
python main.py [OPTIONS]
```

Required Arguments
--port PORT - Port number to bind to (required)

Optional Arguments
--ip IP - IP address to bind to (default: 127.0.0.1)
-m BITS - Number of bits in identifier space (default: 5, creates 2^5 = 32 IDs)
--join IP PORT - Join existing network via IP:PORT
-v, --verbose LEVEL - Verbosity level: 0=minimal, 1=normal, 2=debug (default: 1)
--stabilize-interval SECONDS - Stabilization interval in seconds (default: 5)
--no-auto-stabilize - Disable automatic periodic stabilization

Examples:
# Create new ring with custom identifier space
```bash
python main.py --port 8080 -m 7
```

# Join network with debug output
```bash
python main.py --port 8081 -m 5 --join 127.0.0.1 8080 -v 2
```
# Join with custom stabilization interval
```bash
python main.py --port 8082 -m 5 --join 127.0.0.1 8080 --stabilize-interval 10
```

# Disable automatic stabilization (manual control)
```bash
python main.py --port 8083 -m 5 --join 127.0.0.1 8080 --no-auto-stabilize
```

Testing Scenarios
Scenario 1: Basic 2-Node Ring
Terminal 1:
```bash
python main.py --port 8080 -m 5
# Type: status
```
Terminal 2:
```bash
python main.py --port 8081 -m 5 --join 127.0.0.1 8080# Type: status
```

Both nodes should show each other in their known nodes list.

Scenario 2: 3+ Node Ring
Start node 1 on port 8080 (creates ring)
Start node 2 on port 8081 (joins via 8080)
Start node 3 on port 8082 (joins via 8080)
Wait 10-15 seconds for auto-stabilization
Check status on all nodes - finger tables should update

Scenario 3: Testing Lookups
# In any running node
chord> find 5
chord> find 10
chord> find 20

Scenario 4: Graceful Leave
# In the node you want to leave
chord> leave

# Node will notify predecessor and successor before leaving


Architecture
Components:

ChordNode (src/node.py):
Core node implementation
Manages finger table, predecessors, successors
Handles join, leave, stabilize operations
Implements Chord protocol algorithms

Main Entry Point (src/main.py):
Command-line interface
Automatic periodic stabilization
Interactive command processing

RPC Communication (src/chord_rpc.py):
XML-RPC server/client setup
Node-to-node communication

Hashing (src/hashing.py):
SHA-1 based hashing for node/key IDs
Consistent hashing implementation


Key Features Implemented
✅ Circular ID space with wrap-around logic
✅ Finger table management and updates
✅ Periodic stabilization (every 5 seconds)
✅ Predecessor failure detection
✅ Graceful join and leave operations
✅ Error handling and recovery
✅ RPC-based node communication
✅ Serializable data structures for RPC


Troubleshooting

Port Already in Use:

# Error: Address already in use# Solution: Use a different port
```bash
python main.py --port 8084 -m 5
```
Cannot Connect to Referral Node

# Error: Failed to add proxy# Solution: Make sure the referral node is running first
# Start node 1, then node 2

Stabilization Errors:

"Cannot stabilize: successor not in map" - Normal for single-node rings
"Already had ID in map" - Normal, means node is already known
Wait a few seconds for auto-stabilization to fix the ring


Development:

Running Tests:

The test_prog/ directory contains test programs:
# Socket-based test
```bash
python test_prog/hash_test.py --port 8080 -m 5
```
# RPC-based test
```bash
python test_prog/rpc_test.py --port 8080 -m 5
```

Project Status
Week 1: ✅ Complete - Socket connections established
Week 2: ✅ Complete - Create, join, leave operations
Week 3: ✅ Complete - Stabilization and successor management