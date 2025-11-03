from node import ChordNode, ChordNodeEntry
from xmlrpc.client import ServerProxy
import time

def main():
    # Start two Chord nodes
    n1 = ChordNode("127.0.0.1", 8001, m=8, verbose=1)
    n2 = ChordNode("127.0.0.1", 8002, m=8, verbose=1)

    # Give servers time to start
    time.sleep(0.2)

    # Node 1 creates a new ring
    n1.create()

    # Node 2 joins via Node 1
    n2.join(
        ChordNodeEntry(
            "127.0.0.1",
            8001,
            ServerProxy("http://127.0.0.1:8001/RPC2", allow_none=True)
        )
    )

    # Allow some stabilization rounds for the ring to settle
    print("\n--- Stabilizing ---")
    for i in range(5):
        print(f"Round {i+1}")
        n1.stabilize()
        n2.stabilize()
        time.sleep(0.2)

    print("\n--- Final State ---")
    print("Node1 successor:", n1.successor(), "predecessor:", n1.predecessor())
    print("Node2 successor:", n2.successor(), "predecessor:", n2.predecessor())

    # Optional: test key lookups
    print("\n--- Lookup Tests ---")
    for key in [5, 50, 150, 250]:
        result = n1.rpc_find_successor(key)
        print(f"Key {key} → node {result['id']} at {result['ip']}:{result['port']}")

    # Clean up servers
    n1.close()
    n2.close()

if __name__ == "__main__":
    main()
