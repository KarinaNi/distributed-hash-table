from typing import Optional as optional
import hashing
from chord_base import ChordNodeBase, ChordNode_Entry

class DHTNode(ChordNodeBase):
    REPLICATION_FACTOR = 3

    def __init__(self, ip: str, port: int, m: int, verbose: int = 0):
        super().__init__(ip, port, m, verbose)
        self.data_store = {}


    def store_replica(self, key: str, value: str):
        self.data_store[key] = value
        self.log(f"Stored replica key '{key}' with value '{value}'", 1)
        return True

    def _store_primary(self, key: str, value: str):
        self.data_store[key] = value
        self.log(f"Stored primary key '{key}' with value '{value}'", 1)
        self._replicate_to_successors(key, value)
        return True

    def put_primary(self, key: str, value: str):
        return self._store_primary(key, value)

    def get_from_primary(self, key: str) -> optional[str]:
        if key in self.data_store:
            value = self.data_store[key]
            self.log(f"Retrieved primary key '{key}' with value '{value}'", 1)
            return value
        else:
            self.log(f"Key '{key}' not found in primary store", 1)
            return None

    def put(self, key: str, value: str) -> bool:
        key_id = hashing.get_key_id(key, self.m)
        self.log(f"Putting key '{key}' with ID {key_id}", 1)
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.add_node_to_map(ChordNode_Entry(succ.ip, succ.port))

        if succ_id == self.node_id:
            return self.put_primary(key, value)
        else:
            try:
                return self.id_to_chordnode_map[succ_id].proxy.put_primary(key, value)
            except Exception as e:
                self.log(f"Error in put RPC to node {succ_id}: {e}", 1)
                return False

    def get(self, key: str) -> optional[str]:
        key_id = hashing.get_key_id(key, self.m)
        self.log(f"Getting key '{key}' with ID {key_id}", 1)
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.add_node_to_map(ChordNode_Entry(succ.ip, succ.port))

        if succ_id == self.node_id:
            return self.get_from_primary(key)
        else:
            try:
                return self.id_to_chordnode_map[succ_id].proxy.get_from_primary(key)
            except Exception as e:
                self.log(f"Error in get RPC to node {succ_id}: {e}", 1)
                return None
