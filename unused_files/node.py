import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
import threading
import chord_rpc
from typing import Optional as optional
import finger
import time


class ChordNode_Entry:
    def __init__(self, ip:str="127.0.0.1", port:int=8080, proxy=None):
        self.ip = ip
        self.port = port
        self.proxy = proxy

class ChordNode:
    addr:ChordNode_Entry
    node_id:int = -1
    max_id:int = 0  # 2^m - 1
    REPLICATION_FACTOR = 3

    def __init__(self, ip:str, port:int, m:int, verbose:int=0):
        self.id_to_chordnode_map:dict = {}  # ID to node info
        self.finger_table:dict = {}         # index to ID
        self.finger_table[0] = -1  # Predecessor
        for i in range(1, m + 1):
            self.finger_table[i] = -1  # Finger entries
        self.addr = ChordNode_Entry(ip, port)
        self.m = m
        self.verbose = verbose
        self.max_id = pow(2, m) - 1
        self.chord_id = hashing.get_node_id(ip, port, m)
        self.node_id = self.chord_id  # FIX: Set node_id properly
        self.data_store = {}
        self.r = 2 # number of successors to store

        # Initialize finger table
        self.finger_table[0] = -1  # Predecessor
        for i in range(1, m + 1):
            self.finger_table[i] = -1  # Finger entries

        self.server = rpc_serv((ip, port), requestHandler=chord_rpc.RequestHandler, bind_and_activate=True, allow_none=True)
        self.rpc_thread = threading.Thread(target=self.serve_rpc_stuff)
        self.rpc_thread.start()
        self.log(f"Created new node with ID = {self.node_id}, and started server on {ip}:{port}", 0)

    def close(self):
        self.log(f"Closing...", 0)
        self.server.shutdown()
        self.rpc_thread.join()

    def log(self, s:str, v:int):
        if self.verbose >= v: print(f"[Node {self.node_id}] {s}")

    # Helper function for circular ID space comparison
    def is_in_range(self, key:int, start:int, end:int, include_end:bool=False) -> bool:
        """Check if key is in (start, end] in circular ID space"""
        if include_end:
            if start == end:
                return True
            if start < end:
                return start < key <= end
            else:  # wrap around
                return key > start or key <= end
        else:
            if start == end:
                return False
            if start < end:
                return start < key < end
            else:  # wrap around
                return key > start or key < end

    def successor(self):
        return self.finger_table[1]
    def set_successor(self, node_id:int):
        self.finger_table[1] = node_id
    def predecessor(self):
        return self.finger_table[0]
    def set_predecessor(self, node_id:int):
        self.finger_table[0] = node_id
    
    # FIX: Return serializable dict instead of ChordNode_Entry
    def get_predecessor_node(self, requesting_node_id):
        if self.predecessor() < 0 or self.predecessor() not in self.id_to_chordnode_map:
            return {'ip': self.addr.ip, 'port': self.addr.port}
        pred = self.id_to_chordnode_map[self.predecessor()]
        return {'ip': pred.ip, 'port': pred.port}
    
    # FIX: Return serializable dict instead of ChordNode_Entry
    def get_successor_node(self, requesting_node_id):
        if self.successor() < 0 or self.successor() == self.node_id:
            return {'ip': self.addr.ip, 'port': self.addr.port}
        if self.successor() not in self.id_to_chordnode_map:
            return {'ip': self.addr.ip, 'port': self.addr.port}
        succ = self.id_to_chordnode_map[self.successor()]
        return {'ip': succ.ip, 'port': succ.port}
    
    def rm(self, node_id):
        if node_id in self.id_to_chordnode_map:
            del self.id_to_chordnode_map[node_id]
        for k, v in self.finger_table.items():
            if (v == node_id):
                self.finger_table[k] = -1  # invalidate entry

    # add node to map and init proxy, and return corresponding ID
    def add_node_to_map(self, node:ChordNode_Entry) -> int:
        node_id = hashing.get_node_id(node.ip, node.port, self.m)

        if (node_id not in self.id_to_chordnode_map):
            self.log(f"Attempting to add ID {node_id} to map with address = {node.ip, node.port}", 1)
            proxy, uri = chord_rpc.get_uri_proxy(node.ip, node.port)            

            """Compatibility shim: re-export Chord node base classes from `chord_base`.

            This file used to contain the full `ChordNode` implementation. The heavy
            implementation was moved to `chord_base.ChordNodeBase` so DHT-specific logic
            can live in `dht_node.py`. We keep this module as a minimal shim to avoid
            breaking imports elsewhere in the codebase.
            """

            from chord_base import ChordNode_Entry, ChordNodeBase

            # Backwards-compatible names
            ChordNode = ChordNodeBase
            return



