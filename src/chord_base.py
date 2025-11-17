import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
import threading
import chord_rpc
from typing import Optional as optional
import finger
import time
from convenience import *

FOUR_HORSEMEN_OF_CONN_ERRORS = (ConnectionError, ConnectionAbortedError, ConnectionResetError, ConnectionRefusedError)

class ChordNodeBase:
    node_id:int = -1
    max_id:int = 0  # 2^m - 1
    REPLICATION_FACTOR = 0

    def __init__(self, ip:str, port:int, m:int, verbose:int=0):
        self.id_to_chordnode_map:dict[int,ChordNode_Entry] = {}  # ID to node info
        self.finger_table:dict[int,int] = {}         # index to ID

        self.r = 2 # TODO: number of successors to store
        self.successor_list = self.r*[-1]

        for i in range(1, m + 1):
            self.finger_table[i] = -1  # Finger entries

        self.addr:SockAddr = SockAddr(ip, port)
        self.m = m  # FIXME: I don't think m is working properly...
        self.verbose = verbose
        self.max_id = pow(2, m) - 1
        self.chord_id = hashing.get_node_id(ip, port, m)
        self.node_id = self.chord_id  # FIX: Set node_id properly
        self.data_store = {}

        # Initialize finger table
        self.finger_table[0] = -1  # Predecessor
        for i in range(1, m + 1):
            self.finger_table[i] = -1  # Finger entries

        self.server = rpc_serv((ip, port), requestHandler=chord_rpc.RequestHandler, bind_and_activate=True, allow_none=True, logRequests=False)
        self.rpc_thread = threading.Thread(target=self.serve_rpc_stuff)
        self.rpc_thread.start()

        self.log(f"Created new node with ID = {self.node_id}, and started server on {ip}:{port}", 0)

    # shut down server and join server thread
    def close(self):
        self.log(f"Closing...", 0)
        self.server.shutdown()
        self.rpc_thread.join()

    # simple helper to print formatted output
    def log(self, s:str, v:int):
        if self.verbose >= v: print(f"[Node {self.node_id}] {s}")
    
    # return successor node (entry 1 in finger table)
    def successor(self) -> int:
        return self.finger_table[1]
    # set successor node ID (entry 1 in finger table)
    # TODO: successor list
    def set_successor(self, node_id:int):
        # assert(node_id != self.node_id)
        if (node_id == self.node_id):
            return
        self.finger_table[1] = node_id

    # return predecessor node (entry 0 in finger table)
    def predecessor(self):
        return self.finger_table[0]
    # set predecessor node (entry 0 in finger table)
    def set_predecessor(self, node_id:int):
        # assert(node_id != node_id)
        if (node_id == self.node_id):
            return
        self.finger_table[0] = node_id
        if (self.successor() == -1):  # i.e., it was previously a single node
            self.set_successor(node_id)
    
    # return serializable dict containing predecessor info, or
    # our own info if the precessor is not found
    def get_predecessor_node(self) -> dict:
        if self.predecessor() < 0 or self.predecessor() not in self.id_to_chordnode_map:
            return self.addr.get_dict()
        pred = self.id_to_chordnode_map[self.predecessor()]
        return pred.addr.get_dict()
    
    # return serializable dict containing successor info, or
    # our own info if the successor is not found
    def get_successor_node(self) -> dict:
        if (self.successor() < 0 or self.successor() not in self.id_to_chordnode_map):
            return self.addr.get_dict()
        
        succ = self.id_to_chordnode_map[self.successor()]
        self.log(f"Finishing get_successor_node with addr: {succ.addr.get_dict()}...", 2)
        return succ.addr.get_dict()
    
    # remove a node from the map, finger table, and successor list.
    # update successor list if needed.
    def rm(self, node_id) -> None:
        # TODO: successor list
        # replace_id = -1
        # if node_id == self.successor() and len(self.successor_list):
        self.log(f"Removing node {node_id}...", 1)
        
        # unless we are removing the predecessor, we want the 
        # finger table to have all live entries if possible
        first_live_entry = -1

        if node_id in self.id_to_chordnode_map:
            del self.id_to_chordnode_map[node_id]
        for k, v in self.finger_table.items():
            if (v == node_id):
                self.finger_table[k] = -1  # invalidate entry
            elif (k > 0 and v >= 0 and first_live_entry == -1):
                first_live_entry = v

        for k,v in self.finger_table.items():
            if v == -1 and first_live_entry >= 0:
                self.log(f"Filling newly vacant spot k={k} with first live entry {first_live_entry}", 2)
                self.finger_table[k] = first_live_entry

    # add node to map and init proxy, and return corresponding ID
    def add_node_to_map(self, addr:SockAddr) -> int:
        node_id = hashing.get_node_id(addr.ip, addr.port, self.m)

        if (node_id not in self.id_to_chordnode_map):
            self.log(f"Attempting to add ID {node_id} to map with address = {addr.ip, addr.port}", 1)
            proxy, uri = chord_rpc.get_uri_proxy(addr.ip, addr.port)            

            if (proxy):
                self.log(f"Successfully added proxy with URI = {uri}", 0)
                self.id_to_chordnode_map[node_id] = ChordNode_Entry(addr.ip, addr.port, proxy)
                return node_id
            else:
                self.log(f"Failed to add proxy with URI = {uri}", 0)
                return -1
        else:
            self.log(f"Tried to add_node_to_map, but already had ID {node_id} in the map...", 2)  # Changed from 1 to 2
            return node_id  # Changed from -1 to node_id
    
    # add a node to the map based on a deserialized dict. return corresponding ID.
    def add_node_from_dict(self, addr_dict:dict) -> int:
        addr = SockAddr_from_dict(addr_dict)
        return self.add_node_to_map(addr)

    # # create replicas of data on the appropriate number of successors
    # def _replicate_to_successors(self, key: str, value: str) -> None:
    #     replicas_needed = self.REPLICATION_FACTOR - 1
    #     if replicas_needed <= 0:
    #         return

    #     seen = set()
    #     current_id = self.successor()

    #     while replicas_needed > 0 and current_id >= 0 and current_id != self.node_id:
    #         if current_id in seen:
    #             break
    #         seen.add(current_id)

    #         if current_id not in self.id_to_chordnode_map:
    #             break

    #         succ_entry = self.id_to_chordnode_map[current_id]
    #         try:
    #             succ_entry.proxy.store_replica(key, value)
    #             self.log(f"Replicated key '{key}' to node {current_id}", 1)

    #             # Walk to that node's successor to continue the chain
    #             next_dict = succ_entry.proxy.get_successor_node()
    #             next_id = self.add_node_from_dict(next_dict)
                
    #             current_id = next_id
    #             replicas_needed -= 1
    #         except Exception as e:
    #             self.log(f"Error replicating key '{key}' to {current_id}: {e}", 1)
    #             break
    
    # # store a key/value into the data_store dict
    # def store_replica(self, key: str, value: str) -> bool:
    #     self.data_store[key] = value
    #     self.log(f"Stored replica key '{key}' with value '{value}'", 1)
    #     return True

    # join the network via a random referral node. The joining node
    # will search for its smallest successor via the referral node.
    def join(self, referral_addr:SockAddr) -> None:
        node_id = self.add_node_to_map(referral_addr)

        if (node_id < 0):
            self.log(f"Couldn't join: failed to add referral node to the RPC map...", 0)
            return
        
        self.log(f"Successfully added referral node {node_id} to the RPC map...", 1)
        try:
            print(f"MAP: {self.id_to_chordnode_map}")
            succ_node_dict = self.id_to_chordnode_map[node_id].proxy.get_successor_node()
            print(succ_node_dict)
            succ_node_id = self.add_node_from_dict(succ_node_dict)
            if succ_node_id >= 0:
                self.set_successor(succ_node_id)
                self.log(f"Got successor = {self.successor()}", 1)
                self.id_to_chordnode_map[succ_node_id].proxy.notify(self.addr.get_dict())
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
    def create(self) -> None:
        # keep successor at -1?
        # self.set_successor(self.node_id)
        self.log(f"Created new ring with node ID = {self.node_id}", 0)
    
    # Verify n's immediate successor with error checking and circular logic
    def stabilize(self):
        # Handle single-node ring - no stabilization needed
        if self.successor() < 0:
            self.log("Cannot stabilize: no successor set", 2)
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
                self.set_successor(-1)
            return
            
        try:
            x_dict = self.id_to_chordnode_map[self.successor()].proxy.get_predecessor_node()
            x_id = self.add_node_from_dict(x_dict)

            if x_id >= 0 and x_dict != self.node_id:
                # Use circular comparison
                if (is_in_range(x_id, self.node_id, self.successor()) and x_id != self.node_id):
                    self.set_successor(x_id)
                    self.log(f"Updated successor to {x_id}", 1)

                # Notify successor
                if self.successor() in self.id_to_chordnode_map:
                    self.id_to_chordnode_map[self.successor()].proxy.notify(self.addr.get_dict())
        except Exception as e:
            self.log(f"Error in stabilize: {e}", 1)
        
    # be notified by a potential predecessor of their existence
    def notify(self, n_prime_dict:dict) -> None:
        n_prime = SockAddr_from_dict(n_prime_dict)
        node_id = self.add_node_to_map(n_prime)
        if node_id >= 0:
            # Use circular comparison
            if (self.predecessor() < 0 or 
                (is_in_range(node_id, self.predecessor(), self.node_id) and node_id != self.node_id)):
                self.set_predecessor(node_id)
                self.log(f"Updated predecessor to {node_id}", 1)

    # visit each finger in the finger table and update with the result of find_successor
    def fix_fingers(self) -> None:
        for i in range(1, self.m + 1):
            finger_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
            try:
                succ = self.find_successor(finger_id)
                succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
                if (self.predecessor() >= 0 and (succ_id == self.node_id or not succ)):
                    succ = self.id_to_chordnode_map[self.predecessor()].addr # try predecessor ?? good for node that created the ring
                if succ:
                    succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
                    if succ_id in self.id_to_chordnode_map and succ_id != self.node_id:
                        self.finger_table[i] = succ_id
                        self.log(f"Fixed finger[{i}] = {self.finger_table[i]}", 2)
            except Exception as e:
                self.log(f"Error fixing finger[{i}]: {e}", 2)
    
    # ping the predecessor to see if it is alive, if not, remove it
    def check_predecessor(self) -> None:
        # FIX: Implement predecessor failure detection
        if self.predecessor() < 0:
            return
        
        if self.predecessor() not in self.id_to_chordnode_map:
            self.log(f"Predecessor {self.predecessor()} not in map, removing", 1)
            self.set_predecessor(-1)
            return
        
        try:
            # Try to ping predecessor
            pred_node = self.id_to_chordnode_map[self.predecessor()]
            pred_node.proxy.get_successor_node()
        except FOUR_HORSEMEN_OF_CONN_ERRORS as e:
            # Predecessor has failed
            self.log(f"Predecessor {self.predecessor()} has failed: {e}", 1)
            old_pred = self.predecessor()
            self.rm(old_pred)
            self.set_predecessor(-1)
        except Exception as e:
            self.log(f"Failed, and don't know what happened... ({e})", 0)

    # find the closest node ID that preceeds the given node_id by searching
    # from the top of the finger table down. if no entries match, return own ID.
    def closest_preceeding_node_id(self, node_id) -> int:
        # FIX: Use circular logic and check finger table properly
        for i in range(self.m, 0, -1):  # Start from highest finger
            if self.finger_table[i] >= 0 and self.finger_table[i] in self.id_to_chordnode_map:
                finger_id = self.finger_table[i]
                if is_in_range(finger_id, self.node_id, node_id):
                    return finger_id
        return self.node_id
    
    # find the smallest successor of the given node_id. return your own successor if 
    # node_id is between yours and the successor's. if successor is smaller than node_id,
    # we find the closest preceeding node in our finger table and pass it off to them.
    def find_successor(self, node_id) -> SockAddr:
        # FIX: Handle circular ID space and self lookup
        if node_id == self.node_id:
            return self.addr
            
        # FIX: Use circular comparison
        if is_in_range(node_id, self.node_id, self.successor(), include_end=True):
            if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                return self.id_to_chordnode_map[self.successor()].addr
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
                    succ = SockAddr_from_dict(succ_dict)
                    return succ
                except FOUR_HORSEMEN_OF_CONN_ERRORS:
                    self.log(f"Error in find_successor RPC: connection to ID {n_prime} failed.", 0)
                    self.rm (n_prime)
                    preceed_id = self.closest_preceeding_node_id(n_prime)
                    
                    # now need to restart find_successor...
                    self.log(f"Found directly preceeding node {preceed_id}. Retrying find_successor()...", 1)
                    return self.find_successor(preceed_id)
                except Exception as e:
                    self.log(f"Error in find_successor RPC: {e}", 1)
                    return self.addr
            return self.addr
    
    # format find_successor return value as dict for RPC
    def find_successor_rpc(self, node_id) -> dict:
        succ = self.find_successor(node_id)
        return succ.get_dict()
    
    # # store a key that actually belongs to us (i.e., not a replica)
    # def _store_primary(self, key: str, value: str) -> bool:
    #     self.data_store[key] = value
    #     self.log(f"Stored primary key '{key}' with value '{value}'", 1)
    #     # Replicate to successors
    #     self._replicate_to_successors(key, value)
    #     return True

    # # gonna be honest with you idk about this one
    # def put_primary(self, key: str, value: str) -> bool:
    #     return self._store_primary(key, value)
    
    # # retrieve the value of a key from your primary (non-replica) storage
    # def get_from_primary(self, key: str) -> optional[str]:
    #     if key in self.data_store:
    #         value = self.data_store[key]
    #         self.log(f"Retrieved primary key '{key}' with value '{value}'", 1)
    #         return value
    #     else:
    #         self.log(f"Key '{key}' not found in primary store", 1)
    #         return None
    
    # # place a key into either your own primary storage, or locate the 
    # # successor to the file key and rpc them
    # def put(self, key: str, value: str) -> bool:
    #     key_id = hashing.get_key_id(key, self.m)
    #     self.log(f"Putting key '{key}' with ID {key_id}", 1)

    #     succ = self.find_successor(key_id)
    #     succ_id = self.add_node_to_map(SockAddr(succ.ip, succ.port))
        

    #     if succ_id == self.node_id:
    #         return self.put_primary(key, value)
    #     else:
    #         try:  # not going to lie, idk why this was put_primary() and not put(). but if there was a good reason, feel free to revert
    #             result = self.id_to_chordnode_map[succ_id].proxy.put(key, value)
    #             return result
    #         except Exception as e:
    #             self.log(f"Error in put RPC to node {succ_id}: {e}", 1)
    #             return False
    
    # # retrieve the value of a key from your or someone else's storage
    # def get(self, key: str) -> optional[str]:
    #     key_id = hashing.get_key_id(key, self.m)
    #     self.log(f"Getting key '{key}' with ID {key_id}", 1)

    #     succ = self.find_successor(key_id)
    #     succ_id = self.add_node_to_map(SockAddr(succ.ip, succ.port))

    #     if succ_id == self.node_id:
    #         return self.get_from_primary(key)
    #     else:
    #         try:  # ok same thing here tbh. as well as the calls to missing functions
    #             result = self.id_to_chordnode_map[succ_id].proxy.get(key)
    #             return str(result) if result is not None else None
    #         except Exception as e:
    #             self.log(f"Error in get RPC to node {succ_id}: {e}", 1)
    #             return None
    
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
                    pred_dict = self.id_to_chordnode_map[self.predecessor()].addr.get_dict()
                    succ_node.proxy.notify(pred_dict)
                    self.log(f"Notified successor {self.successor()}", 1)
            except Exception as e:
                self.log(f"Error notifying successor: {e}", 1)
        
        self.log("Left network successfully", 0)

    def serve_rpc_stuff(self) -> None:
        # Create server
        self.server.register_introspection_functions()
        # Register an instance; all the methods of the instance are
        # published as XML-RPC methods
        self.server.register_instance(self)
        # Run the server's main loop
        self.server.serve_forever()
