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

            if (proxy):
                self.log(f"Successfully added proxy with URI = {uri}", 0)
                self.id_to_chordnode_map[node_id] = ChordNode_Entry(node.ip, node.port, proxy)
                return node_id
            else:
                self.log(f"Failed to add proxy with URI = {uri}", 0)
        else:
            self.log(f"Tried to add_node_to_map, but already had ID {node_id} in the map...", 2)  # Changed from 1 to 2
            return node_id  # Changed from -1 to node_id

    def _replicate_to_successors(self, key: str, value: str):
        replicas_needed = self.REPLICATION_FACTOR - 1
        if replicas_needed <= 0:
            return

        seen = set()
        current_id = self.successor()

        while replicas_needed > 0 and current_id >= 0 and current_id != self.node_id:
            if current_id in seen:
                break
            seen.add(current_id)

            if current_id not in self.id_to_chordnode_map:
                break

            succ_entry = self.id_to_chordnode_map[current_id]
            try:
                succ_entry.proxy.store_replica(key, value)
                self.log(f"Replicated key '{key}' to node {current_id}", 1)

                # Walk to that node's successor to continue the chain
                next_dict = succ_entry.proxy.get_successor_node(self.node_id)
                next_id = hashing.get_node_id(next_dict['ip'], next_dict['port'], self.m)
                self.add_node_to_map(ChordNode_Entry(next_dict['ip'], next_dict['port']))
                current_id = next_id
                replicas_needed -= 1
            except Exception as e:
                self.log(f"Error replicating key '{key}' to {current_id}: {e}", 1)
                break
    
    def store_replica(self, key: str, value: str):
        self.data_store[key] = value
        self.log(f"Stored replica key '{key}' with value '{value}'", 1)
        return True

    # FIX: Handle dict input from RPC
    def add_node_from_dict(self, node_dict:dict) -> int:
        node = ChordNode_Entry(node_dict['ip'], node_dict['port'])
        return self.add_node_to_map(node)

    def join(self, referral_node:ChordNode_Entry):
        self.set_predecessor(-1)
        node_id = self.add_node_to_map(referral_node)

        if (node_id < 0):
            self.log(f"Couldn't join: failed to add referral node to the RPC map...", 0)
            return
        
        self.log(f"Successfully added referral node {node_id} to the RPC map...", 1)
        try:
            succ_node_dict = self.id_to_chordnode_map[node_id].proxy.get_successor_node(self.node_id)
            succ_node = ChordNode_Entry(succ_node_dict['ip'], succ_node_dict['port'])
            succ_node_id = self.add_node_to_map(succ_node)
            if succ_node_id >= 0:
                self.set_successor(succ_node_id)
                self.log(f"Got successor = {self.successor()}", 1)
            else:
                self.log(f"Failed to add successor node, but join may still work - will retry in stabilize", 0)
                # Set successor to referral node temporarily - will be corrected in stabilize
                self.set_successor(node_id)
        except Exception as e:
            self.log(f"Error joining: {e}", 0)
            # On error, set successor to referral node as fallback
            if node_id >= 0:
                self.set_successor(node_id)
    
    # create new ring
    def create(self):
        self.set_predecessor(-1)
        self.set_successor(self.node_id)
        self.log(f"Created new ring with node ID = {self.node_id}", 0)
    
    # FIX: verify n's immediate successor with error checking and circular logic
    def stabilize(self):
        # Handle single-node ring - no stabilization needed
        if self.successor() == self.node_id:
            return
            
        if self.successor() < 0:
            self.log("Cannot stabilize: no successor set", 1)
            return
            
        if self.successor() not in self.id_to_chordnode_map:
            self.log(f"Cannot stabilize: successor {self.successor()} not in map", 1)
            # Try to recover: if we have any nodes in map, try to find a valid successor
            if len(self.id_to_chordnode_map) > 0:
                # Try to use the first node in map as temporary successor
                # This will be corrected in next stabilization
                first_node_id = list(self.id_to_chordnode_map.keys())[0]
                self.log(f"Attempting recovery: using node {first_node_id} as temporary successor", 1)
                self.set_successor(first_node_id)
            else:
                # No nodes known, reset to self (single-node ring)
                self.log("No known nodes, resetting to single-node ring", 1)
                self.set_successor(self.node_id)
            return
            
        try:
            x_dict = self.id_to_chordnode_map[self.successor()].proxy.get_predecessor_node(self.node_id)
            x_node = ChordNode_Entry(x_dict['ip'], x_dict['port'])
            x_id = self.add_node_to_map(x_node)

            if x_id >= 0:
                # FIX: Use circular comparison
                if (self.is_in_range(x_id, self.node_id, self.successor()) and x_id != self.node_id):
                    self.set_successor(x_id)
                    self.log(f"Updated successor to {x_id}", 1)

                # Notify successor
                if self.successor() in self.id_to_chordnode_map:
                    self.id_to_chordnode_map[self.successor()].proxy.notify({'ip': self.addr.ip, 'port': self.addr.port})
        except Exception as e:
            self.log(f"Error in stabilize: {e}", 1)
        
    def notify(self, n_prime_dict:dict):
        n_prime = ChordNode_Entry(n_prime_dict['ip'], n_prime_dict['port'])
        node_id = self.add_node_to_map(n_prime)
        if node_id >= 0:
            # FIX: Use circular comparison
            if (self.predecessor() < 0 or 
                (self.is_in_range(node_id, self.predecessor(), self.node_id) and node_id != self.node_id)):
                self.set_predecessor(node_id)
                self.log(f"Updated predecessor to {node_id}", 1)

    # FIX: Implement fix_fingers - BUG FIXED
    def fix_fingers(self):
        for i in range(1, self.m + 1):
            finger_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
            try:
                succ = self.find_successor(finger_id)
                if succ:
                    succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
                    if succ_id in self.id_to_chordnode_map:
                        self.finger_table[i] = succ_id
                        self.log(f"Fixed finger[{i}] = {self.finger_table[i]}", 2)
            except Exception as e:
                self.log(f"Error fixing finger[{i}]: {e}", 2)
    
    def check_predecessor(self):
        # FIX: Implement predecessor failure detection
        if self.predecessor() < 0:
            return
        
        if self.predecessor() not in self.id_to_chordnode_map:
            self.log(f"Predecessor {self.predecessor()} not in map, removing", 1)
            old_pred = self.predecessor()
            self.set_predecessor(-1)
            return
        
        try:
            # Try to ping predecessor
            pred_node = self.id_to_chordnode_map[self.predecessor()]
            pred_node.proxy.get_successor_node(self.node_id)
        except Exception as e:
            # Predecessor has failed
            self.log(f"Predecessor {self.predecessor()} has failed: {e}", 1)
            old_pred = self.predecessor()
            self.rm(old_pred)
            self.set_predecessor(-1)

    def closest_preceeding_node_id(self, node_id) -> int:
        # FIX: Use circular logic and check finger table properly
        for i in range(self.m, 0, -1):  # Start from highest finger
            if self.finger_table[i] >= 0 and self.finger_table[i] in self.id_to_chordnode_map:
                finger_id = self.finger_table[i]
                if self.is_in_range(finger_id, self.node_id, node_id):
                    return finger_id
        return self.node_id
    
    def find_successor(self, node_id) -> ChordNode_Entry:
        # FIX: Handle circular ID space and self lookup
        if node_id == self.node_id:
            return self.addr
            
        # FIX: Use circular comparison
        if self.is_in_range(node_id, self.node_id, self.successor(), include_end=True):
            if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                return self.id_to_chordnode_map[self.successor()]
            else:
                return self.addr
        else:
            n_prime = self.closest_preceeding_node_id(node_id)
            if (n_prime == self.node_id): 
                return self.addr
            if n_prime in self.id_to_chordnode_map:
                try:
                    # BUG FIXED: Use find_successor_rpc instead of find_successor
                    succ_dict = self.id_to_chordnode_map[n_prime].proxy.find_successor_rpc(node_id)
                    succ = ChordNode_Entry(succ_dict['ip'], succ_dict['port'])
                    return succ
                except Exception as e:
                    self.log(f"Error in find_successor RPC: {e}", 1)
                    return self.addr
            return self.addr
    
    # FIX: Add find_successor that returns dict for RPC
    def find_successor_rpc(self, node_id):
        succ = self.find_successor(node_id)
        return {'ip': succ.ip, 'port': succ.port}
    
    def _store_primary(self, key: str, value: str):
        self.data_store[key] = value
        self.log(f"Stored primary key '{key}' with value '{value}'", 1)
        # Replicate to successors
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
            return self._put_primary(key, value)
        else:
            try:
                result = self.id_to_chordnode_map[succ_id].proxy.put_primary(key, value)
                return result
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
            return self._get_from_primary(key)
        else:
            try:
                result = self.id_to_chordnode_map[succ_id].proxy.get_from_primary(key)
                return result
            except Exception as e:
                self.log(f"Error in get RPC to node {succ_id}: {e}", 1)
                return None
    
    # NEW: Leave operation
    def leave(self):
        """Gracefully leave the network"""
        self.log("Leaving network...", 0)
        
        # Transfer files to successor (if file operations are implemented)
        # This is a placeholder - you'll need to implement file transfer
        
        # Notify predecessor and successor
        if self.predecessor() >= 0 and self.predecessor() in self.id_to_chordnode_map:
            try:
                # Update predecessor's successor to our successor
                if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                    pred_node = self.id_to_chordnode_map[self.predecessor()]
                    succ_node = self.id_to_chordnode_map[self.successor()]
                    # Predecessor will update its successor during next stabilize
                    self.log(f"Notified predecessor {self.predecessor()}", 1)
            except Exception as e:
                self.log(f"Error notifying predecessor: {e}", 1)
        
        if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
            try:
                # Update successor's predecessor to our predecessor
                if self.predecessor() >= 0 and self.predecessor() in self.id_to_chordnode_map:
                    succ_node = self.id_to_chordnode_map[self.successor()]
                    pred_dict = {'ip': self.id_to_chordnode_map[self.predecessor()].ip, 
                                'port': self.id_to_chordnode_map[self.predecessor()].port}
                    succ_node.proxy.notify(pred_dict)
                    self.log(f"Notified successor {self.successor()}", 1)
            except Exception as e:
                self.log(f"Error notifying successor: {e}", 1)
        
        self.log("Left network successfully", 0)

    def serve_rpc_stuff(self) -> None:
        # Create server
        self.server.register_introspection_functions()

        # Register a function under a different name
        def adder_function(x, y):
            print(f"Add request!!")
            return x + y
        self.server.register_function(adder_function, 'add')

        # Register an instance; all the methods of the instance are
        # published as XML-RPC methods
        self.server.register_instance(self)

        # Run the server's main loop
        self.server.serve_forever()
    

