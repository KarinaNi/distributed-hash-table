from node import ChordNode, ChordNodeEntry
from xmlrpc.client import ServerProxy
import time

n1 = ChordNode("127.0.0.1", 8001, m=8, verbose=1)
n2 = ChordNode("127.0.0.1", 8002, m=8, verbose=1)

n1.create()
n2.join(ChordNodeEntry("127.0.0.1", 8001, ServerProxy("http://127.0.0.1:8001", allow_none=True)))

time.sleep(1)
n1.stabilize()
n2.stabilize()

print("Node1 successor:", n1.successor(), "predecessor:", n1.predecessor())
print("Node2 successor:", n2.successor(), "predecessor:", n2.predecessor())

n1.close()
n2.close()
