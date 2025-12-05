import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
import threading
import chord_rpc
from typing import Optional as optional
import time
from contextlib import contextmanager
import metrics


class ChordNode_Entry:
    def __init__(self, ip:str="127.0.0.1", port:int=8080, proxy=None):
        self.ip = ip
        self.port = port
        self.proxy = proxy

class ChordNode:
    id_to_chordnode_map:dict = {}  # ID to node info
    finger_table:dict = {}         # index to ID
    addr:ChordNode_Entry
    node_id:int = -1
    max_id:int = 0  # 2^m - 1
    next_finger_to_fix:int = 1  # For incremental finger table updates
    file_storage:dict = {}  # key -> file_data (stored files)
    replica_count:int = 2  # Number of replicas to maintain (default: 2)

    def __init__(self, ip:str, port:int, m:int, verbose:int=0):
        self.addr = ChordNode_Entry(ip, port)
        self.m = m
        self.verbose = verbose
        self.max_id = pow(2, m) - 1
        self.chord_id = hashing.get_node_id(ip, port, m)
        self.node_id = self.chord_id  # FIX: Set node_id properly

        # Initialize finger table
        self.finger_table[0] = -1  # Predecessor
        for i in range(1, m + 1):
            self.finger_table[i] = -1  # Finger entries
        self.next_finger_to_fix = 1  # Start with finger[1] (successor)
        
        # Initialize file storage
        self.file_storage = {}  # key_id -> {'key': str, 'data': bytes/str, 'metadata': dict}
        self.replica_count = 2  # Number of replicas to maintain
        
        # Initialize metrics tracker
        self.metrics = metrics.MetricsTracker()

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

    @contextmanager
    def _time_operation(self, metric_type: str):
        """Context manager to time an operation and record it in metrics."""
        start_time = time.time()
        try:
            yield
        finally:
            duration = time.time() - start_time
            if metric_type == 'lookup':
                self.metrics.record_lookup_time(duration)
            elif metric_type == 'stabilization':
                self.metrics.record_stabilization_time(duration)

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
                # Populate initial finger table after joining
                self.log("Populating initial finger table...", 1)
                self.fix_fingers(fix_all=True)  # Initial population of all fingers
                
                # Record node join in metrics
                self.metrics.record_node_join()
                self.metrics.update_node_count(len(self.id_to_chordnode_map))
                
                # Receive files from predecessor (after stabilization)
                # This will happen in the next stabilize() call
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
        with self._time_operation('stabilization'):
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
                rpc_start = time.time()
                x_dict = self.id_to_chordnode_map[self.successor()].proxy.get_predecessor_node(self.node_id)
                rpc_duration = time.time() - rpc_start
                self.metrics.record_rpc_time(rpc_duration, success=True)
                x_node = ChordNode_Entry(x_dict['ip'], x_dict['port'])
                x_id = self.add_node_to_map(x_node)

                if x_id >= 0:
                    # FIX: Use circular comparison
                    if (self.is_in_range(x_id, self.node_id, self.successor()) and x_id != self.node_id):
                        self.set_successor(x_id)
                        self.log(f"Updated successor to {x_id}", 1)

                    # Notify successor
                    if self.successor() in self.id_to_chordnode_map:
                        try:
                            rpc_start = time.time()
                            self.id_to_chordnode_map[self.successor()].proxy.notify({'ip': self.addr.ip, 'port': self.addr.port})
                            rpc_duration = time.time() - rpc_start
                            self.metrics.record_rpc_time(rpc_duration, success=True)
                        except Exception as e:
                            rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                            self.metrics.record_rpc_time(rpc_duration, success=False)
            except Exception as e:
                if 'rpc_start' in locals():
                    rpc_duration = time.time() - rpc_start
                    self.metrics.record_rpc_time(rpc_duration, success=False)
                self.log(f"Error in stabilize: {e}", 1)
                    
            # Receive files from predecessor if predecessor changed
            if self.predecessor() >= 0 and self.predecessor() in self.id_to_chordnode_map:
                self.receive_files_from_predecessor(self.predecessor())
                
            # Update node count in metrics
            self.metrics.update_node_count(len(self.id_to_chordnode_map))
        
    def notify(self, n_prime_dict:dict):
        n_prime = ChordNode_Entry(n_prime_dict['ip'], n_prime_dict['port'])
        node_id = self.add_node_to_map(n_prime)
        if node_id >= 0:
            # FIX: Use circular comparison
            if (self.predecessor() < 0 or 
                (self.is_in_range(node_id, self.predecessor(), self.node_id) and node_id != self.node_id)):
                self.set_predecessor(node_id)
                self.log(f"Updated predecessor to {node_id}", 1)

    # FIX: Implement fix_fingers with incremental updates for efficiency
    def fix_fingers(self, fix_all:bool=False):
        """
        Update finger table entries.
        By default, updates one finger per call (incremental) for efficiency.
        Set fix_all=True to update all fingers at once (used during initial join).
        """
        if fix_all:
            # Update all fingers (used during initial join)
            for i in range(1, self.m + 1):
                self._fix_single_finger(i)
        else:
            # Incremental update: fix one finger per call
            i = self.next_finger_to_fix
            self._fix_single_finger(i)
            # Move to next finger (wrap around)
            self.next_finger_to_fix = (i % self.m) + 1
    
    def _fix_single_finger(self, i:int):
        """Fix a single finger table entry at index i"""
        if i < 1 or i > self.m:
            return
        
        # Calculate finger target: finger[i] points to successor of (node_id + 2^(i-1))
        finger_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
        
        try:
            succ = self.find_successor(finger_id)
            if succ:
                succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
                if succ_id in self.id_to_chordnode_map:
                    old_finger = self.finger_table.get(i, -1)
                    self.finger_table[i] = succ_id
                    if old_finger != succ_id:
                        self.log(f"Fixed finger[{i}] = {succ_id} (target: {finger_id})", 2)
            else:
                self.log(f"Warning: finger[{i}] successor {succ_id} not in map", 2)
        except Exception as e:
            self.log(f"Error fixing finger[{i}]: {e}", 2)
    
    def check_predecessor(self):
        # FIX: Implement predecessor failure detection
        if self.predecessor() < 0:
            return
        
        if self.predecessor() not in self.id_to_chordnode_map:
            self.log(f"Predecessor {self.predecessor()} not in map, removing", 1)
            old_pred = self.predecessor()
            failure_detection_time = time.time()
            self.metrics.record_failure_detection()
            self.set_predecessor(-1)
            # Recovery is immediate in this case
            self.metrics.record_failure_recovery(failure_detection_time)
            return
        
        try:
            # Try to ping predecessor
            pred_node = self.id_to_chordnode_map[self.predecessor()]
            pred_node.proxy.get_successor_node(self.node_id)
        except Exception as e:
            # Predecessor has failed - record detection time
            failure_detection_time = time.time()
            self.metrics.record_failure_detection()
            self.log(f"Predecessor {self.predecessor()} has failed: {e}", 1)
            old_pred = self.predecessor()
            self.rm(old_pred)
            self.set_predecessor(-1)
            # Record node failure in metrics
            self.metrics.record_node_failure()
            self.metrics.update_node_count(len(self.id_to_chordnode_map))
            # Record recovery time (recovery is immediate after removing failed node)
            self.metrics.record_failure_recovery(failure_detection_time)

    def closest_preceeding_node_id(self, node_id) -> int:
        """
        Find the closest preceding node to node_id using finger table.
        Returns the node ID that is closest to but not exceeding node_id.
        """
        # First check finger table entries (most efficient)
        for i in range(self.m, 0, -1):  # Start from highest finger
            if self.finger_table[i] >= 0 and self.finger_table[i] in self.id_to_chordnode_map:
                finger_id = self.finger_table[i]
                if self.is_in_range(finger_id, self.node_id, node_id):
                    return finger_id
        
        # Fallback: check successor if it's in range (finger[1] is successor)
        if (self.successor() >= 0 and 
            self.successor() in self.id_to_chordnode_map and
            self.is_in_range(self.successor(), self.node_id, node_id)):
            return self.successor()
        
        # Default: return self (we are the closest)
        return self.node_id
    
    def find_successor(self, node_id) -> ChordNode_Entry:
        rpc_count = 0  # Track RPC calls for this operation
        with self._time_operation('lookup'):
            # FIX: Handle circular ID space and self lookup
            if node_id == self.node_id:
                self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                return self.addr
                
            # FIX: Use circular comparison
            if self.is_in_range(node_id, self.node_id, self.successor(), include_end=True):
                if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                    self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                    return self.id_to_chordnode_map[self.successor()]
                else:
                    self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                    return self.addr
            else:
                n_prime = self.closest_preceeding_node_id(node_id)
                if (n_prime == self.node_id): 
                    self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                    return self.addr
                if n_prime in self.id_to_chordnode_map:
                    try:
                        # Track RPC call
                        rpc_start = time.time()
                        succ_dict = self.id_to_chordnode_map[n_prime].proxy.find_successor_rpc(node_id)
                        rpc_duration = time.time() - rpc_start
                        rpc_count += 1
                        self.metrics.record_rpc_time(rpc_duration, success=True)
                        succ = ChordNode_Entry(succ_dict['ip'], succ_dict['port'])
                        self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                        return succ
                    except Exception as e:
                        rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                        rpc_count += 1
                        self.metrics.record_rpc_time(rpc_duration, success=False)
                        self.log(f"Error in find_successor RPC: {e}", 1)
                        self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                        return self.addr
                self.metrics.record_rpc_calls_for_operation('lookup', rpc_count)
                return self.addr
    
    # FIX: Add find_successor that returns dict for RPC
    def find_successor_rpc(self, node_id):
        succ = self.find_successor(node_id)
        return {'ip': succ.ip, 'port': succ.port}
    
    # NEW: Leave operation
    def leave(self):
        """Gracefully leave the network"""
        self.log("Leaving network...", 0)
        
        # Transfer files to successor
        if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
            transferred = self.transfer_files_to_successor()
            if transferred:
                self.log(f"Transferred {len(transferred)} files to successor", 0)
        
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
        
        # Record node leave in metrics
        self.metrics.record_node_leave()
        self.metrics.update_node_count(len(self.id_to_chordnode_map))
        
        self.log("Left network successfully", 0)
    
    def validate_finger_table(self) -> bool:
        """
        Validate finger table entries and repair invalid ones.
        Returns True if all fingers are valid, False otherwise.
        """
        all_valid = True
        
        for i in range(1, self.m + 1):
            finger_id = self.finger_table.get(i, -1)
            
            # Check if finger entry is valid
            if finger_id < 0:
                # Invalid entry, will be fixed in next fix_fingers call
                continue
            
            # Check if finger points to a node that's still in the map
            if finger_id not in self.id_to_chordnode_map:
                self.log(f"Finger[{i}] = {finger_id} points to node not in map, invalidating", 1)
                self.finger_table[i] = -1
                all_valid = False
                continue
            
            # Check if finger is still the correct successor for its target
            target_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
            try:
                correct_succ = self.find_successor(target_id)
                correct_succ_id = hashing.get_node_id(correct_succ.ip, correct_succ.port, self.m)
                
                if finger_id != correct_succ_id:
                    self.log(f"Finger[{i}] = {finger_id} is incorrect (should be {correct_succ_id}), will fix", 2)
                    all_valid = False
            except Exception as e:
                self.log(f"Error validating finger[{i}]: {e}", 1)
                all_valid = False
        
        return all_valid
    
    def get_finger_table_info(self) -> dict:
        """
        Get detailed information about finger table for debugging/display.
        Returns a dict with finger table entries and their targets.
        """
        info = {
            'predecessor': self.finger_table.get(0, -1),
            'successor': self.finger_table.get(1, -1),
            'fingers': {}
        }
        
        for i in range(1, self.m + 1):
            target_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
            finger_id = self.finger_table.get(i, -1)
            info['fingers'][i] = {
                'target': target_id,
                'node_id': finger_id,
                'valid': finger_id >= 0 and finger_id in self.id_to_chordnode_map
            }
        
        return info

    # ========== File Operations ==========
    
    def _get_key_hash(self, key: str) -> int:
        """Hash a file key to get its node ID"""
        return hashing.get_key_id(key, self.m)
    
    def put_file(self, key: str, data: str) -> bool:
        """
        Store a file in the DHT.
        The file is stored on the node responsible for the key's hash,
        and replicas are stored on R successor nodes.
        """
        start_time = time.time()
        rpc_count = 0  # Track RPC calls for this operation
        key_id = self._get_key_hash(key)
        self.log(f"Putting file with key='{key}' (hash={key_id})", 1)
        
        # Find the node responsible for this key
        try:
            responsible_node = self.find_successor(key_id)
            responsible_node_id = hashing.get_node_id(responsible_node.ip, responsible_node.port, self.m)
            
            # Store file data
            file_entry = {
                'key': key,
                'data': data,
                'key_id': key_id,
                'timestamp': time.time(),
                'replicas': []
            }
            
            # Store on responsible node
            if responsible_node_id == self.node_id:
                # We are responsible
                self.file_storage[key_id] = file_entry
                self.log(f"Stored file '{key}' locally (key_id={key_id})", 1)
            else:
                # Store on remote node via RPC
                if responsible_node_id in self.id_to_chordnode_map:
                    try:
                        rpc_start = time.time()
                        self.id_to_chordnode_map[responsible_node_id].proxy.store_file_rpc(key, data, key_id)
                        rpc_duration = time.time() - rpc_start
                        self.metrics.record_rpc_time(rpc_duration, success=True)
                        self.log(f"Stored file '{key}' on node {responsible_node_id}", 1)
                    except Exception as e:
                        rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                        self.metrics.record_rpc_time(rpc_duration, success=False)
                        self.log(f"Error storing file on node {responsible_node_id}: {e}", 0)
                        return False
                else:
                    self.log(f"Responsible node {responsible_node_id} not in map", 0)
                    return False
            
            # Create replicas on successor nodes (this may make additional RPC calls)
            replica_rpc_count = self._create_replicas(key, data, key_id, responsible_node_id)
            rpc_count += replica_rpc_count
            
            # Record metrics
            duration = time.time() - start_time
            self.metrics.record_file_op_time('put', duration, success=True)
            self.metrics.record_rpc_calls_for_operation('put', rpc_count)
            return True
        except Exception as e:
            self.log(f"Error in put_file: {e}", 0)
            duration = time.time() - start_time
            self.metrics.record_file_op_time('put', duration, success=False)
            self.metrics.record_rpc_calls_for_operation('put', rpc_count)
            return False
    
    def _create_replicas(self, key: str, data: str, key_id: int, responsible_node_id: int) -> int:
        """Create replicas on R successor nodes. Returns number of RPC calls made."""
        current_node_id = responsible_node_id
        replicas_created = 0
        rpc_count = 0
        
        for i in range(self.replica_count):
            # Find next successor
            if current_node_id == self.node_id:
                # We are the current node, find our successor
                if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                    current_node_id = self.successor()
                else:
                    break
            else:
                # Get successor of current node
                if current_node_id in self.id_to_chordnode_map:
                    try:
                        rpc_start = time.time()
                        succ_dict = self.id_to_chordnode_map[current_node_id].proxy.get_successor_node(self.node_id)
                        rpc_duration = time.time() - rpc_start
                        rpc_count += 1
                        self.metrics.record_rpc_time(rpc_duration, success=True)
                        current_node_id = hashing.get_node_id(succ_dict['ip'], succ_dict['port'], self.m)
                    except Exception as e:
                        rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                        rpc_count += 1
                        self.metrics.record_rpc_time(rpc_duration, success=False)
                        self.log(f"Error getting successor for replica: {e}", 1)
                        break
                else:
                    break
            
            # Store replica
            if current_node_id == self.node_id:
                # Store replica locally
                if key_id not in self.file_storage:
                    self.file_storage[key_id] = {
                        'key': key,
                        'data': data,
                        'key_id': key_id,
                        'timestamp': time.time(),
                        'is_replica': True,
                        'original_node': responsible_node_id
                    }
                else:
                    self.file_storage[key_id]['is_replica'] = True
                    self.file_storage[key_id]['original_node'] = responsible_node_id
                self.log(f"Created replica {i+1} of '{key}' locally", 2)
                replicas_created += 1
            elif current_node_id in self.id_to_chordnode_map:
                try:
                    self.id_to_chordnode_map[current_node_id].proxy.store_replica_rpc(key, data, key_id, responsible_node_id)
                    self.log(f"Created replica {i+1} of '{key}' on node {current_node_id}", 2)
                    replicas_created += 1
                except Exception as e:
                    self.log(f"Error creating replica on node {current_node_id}: {e}", 1)
        
        if replicas_created < self.replica_count:
            self.log(f"Warning: Only created {replicas_created}/{self.replica_count} replicas", 1)
        
        return rpc_count
    
    def get_file(self, key: str) -> str:
        """
        Retrieve a file from the DHT.
        Returns the file data or None if not found.
        """
        start_time = time.time()
        key_id = self._get_key_hash(key)
        self.log(f"Getting file with key='{key}' (hash={key_id})", 1)
        
        try:
            # Find the node responsible for this key
            responsible_node = self.find_successor(key_id)
            responsible_node_id = hashing.get_node_id(responsible_node.ip, responsible_node.port, self.m)
            
            # Try to get from responsible node
            result = None
            if responsible_node_id == self.node_id:
                # Check local storage
                if key_id in self.file_storage:
                    result = self.file_storage[key_id]['data']
            elif responsible_node_id in self.id_to_chordnode_map:
                try:
                    result = self.id_to_chordnode_map[responsible_node_id].proxy.get_file_rpc(key, key_id)
                except Exception as e:
                    self.log(f"Error getting file from node {responsible_node_id}: {e}", 1)
            
            # If not found on responsible node, try replicas
            if result is None:
                result = self._get_from_replicas(key, key_id)
            
            # Record metrics
            duration = time.time() - start_time
            self.metrics.record_file_op_time('get', duration, success=(result is not None))
            return result
        except Exception as e:
            self.log(f"Error in get_file: {e}", 0)
            duration = time.time() - start_time
            self.metrics.record_file_op_time('get', duration, success=False)
            return None
    
    def _get_from_replicas(self, key: str, key_id: int) -> tuple[int, str]:
        """Try to get file from replica nodes. Returns (rpc_count, result)."""
        rpc_count = 0
        # Check local replicas first
        if key_id in self.file_storage:
            return (rpc_count, self.file_storage[key_id]['data'])
        
        # Try successor nodes
        if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
            try:
                rpc_start = time.time()
                result = self.id_to_chordnode_map[self.successor()].proxy.get_file_rpc(key, key_id)
                rpc_duration = time.time() - rpc_start
                rpc_count += 1
                self.metrics.record_rpc_time(rpc_duration, success=True)
                return (rpc_count, result)
            except:
                rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                rpc_count += 1
                self.metrics.record_rpc_time(rpc_duration, success=False)
                pass
        
        return (rpc_count, None)
    
    def delete_file(self, key: str) -> bool:
        """
        Delete a file from the DHT and all its replicas.
        """
        start_time = time.time()
        key_id = self._get_key_hash(key)
        self.log(f"Deleting file with key='{key}' (hash={key_id})", 1)
        
        try:
            # Find the node responsible for this key
            responsible_node = self.find_successor(key_id)
            responsible_node_id = hashing.get_node_id(responsible_node.ip, responsible_node.port, self.m)
            
            deleted = False
            
            # Delete from responsible node
            if responsible_node_id == self.node_id:
                if key_id in self.file_storage:
                    del self.file_storage[key_id]
                    deleted = True
            elif responsible_node_id in self.id_to_chordnode_map:
                try:
                    rpc_start = time.time()
                    deleted = self.id_to_chordnode_map[responsible_node_id].proxy.delete_file_rpc(key, key_id)
                    rpc_duration = time.time() - rpc_start
                    self.metrics.record_rpc_time(rpc_duration, success=True)
                except Exception as e:
                    rpc_duration = time.time() - rpc_start if 'rpc_start' in locals() else 0
                    self.metrics.record_rpc_time(rpc_duration, success=False)
                    self.log(f"Error deleting file from node {responsible_node_id}: {e}", 1)
            
            # Delete replicas
            self._delete_replicas(key, key_id)
            
            # Record metrics
            duration = time.time() - start_time
            self.metrics.record_file_op_time('delete', duration, success=deleted)
            return deleted
        except Exception as e:
            self.log(f"Error in delete_file: {e}", 0)
            duration = time.time() - start_time
            self.metrics.record_file_op_time('delete', duration, success=False)
            return False
    
    def _delete_replicas(self, key: str, key_id: int) -> int:
        """Delete replicas from successor nodes. Returns number of RPC calls made."""
        rpc_count = 0
        # Delete local replica if exists
        if key_id in self.file_storage and self.file_storage[key_id].get('is_replica', False):
            del self.file_storage[key_id]
        
        # Delete from successor nodes
        current_node_id = self.node_id
        for i in range(self.replica_count):
            if current_node_id == self.node_id:
                if self.successor() >= 0 and self.successor() in self.id_to_chordnode_map:
                    current_node_id = self.successor()
                else:
                    break
            else:
                if current_node_id in self.id_to_chordnode_map:
                    try:
                        succ_dict = self.id_to_chordnode_map[current_node_id].proxy.get_successor_node(self.node_id)
                        current_node_id = hashing.get_node_id(succ_dict['ip'], succ_dict['port'], self.m)
                    except:
                        break
                else:
                    break
            
            if current_node_id != self.node_id and current_node_id in self.id_to_chordnode_map:
                try:
                    self.id_to_chordnode_map[current_node_id].proxy.delete_file_rpc(key, key_id)
                except:
                    pass
    
    def list_files(self) -> list:
        """List all files stored on this node"""
        files = []
        for key_id, file_data in self.file_storage.items():
            files.append({
                'key': file_data['key'],
                'key_id': key_id,
                'is_replica': file_data.get('is_replica', False),
                'timestamp': file_data.get('timestamp', 0)
            })
        return files
    
    # RPC methods for file operations (called by other nodes)
    def store_file_rpc(self, key: str, data: str, key_id: int) -> bool:
        """RPC method to store a file on this node"""
        self.file_storage[key_id] = {
            'key': key,
            'data': data,
            'key_id': key_id,
            'timestamp': time.time(),
            'is_replica': False
        }
        self.log(f"Received file '{key}' via RPC (key_id={key_id})", 1)
        return True
    
    def store_replica_rpc(self, key: str, data: str, key_id: int, original_node_id: int) -> bool:
        """RPC method to store a replica on this node"""
        self.file_storage[key_id] = {
            'key': key,
            'data': data,
            'key_id': key_id,
            'timestamp': time.time(),
            'is_replica': True,
            'original_node': original_node_id
        }
        self.log(f"Received replica of '{key}' via RPC (key_id={key_id})", 2)
        return True
    
    def get_file_rpc(self, key: str, key_id: int) -> str:
        """RPC method to get a file from this node"""
        if key_id in self.file_storage:
            return self.file_storage[key_id]['data']
        return None
    
    def delete_file_rpc(self, key: str, key_id: int) -> bool:
        """RPC method to delete a file from this node"""
        if key_id in self.file_storage:
            del self.file_storage[key_id]
            self.log(f"Deleted file '{key}' via RPC (key_id={key_id})", 1)
            return True
        return False
    
    def transfer_files_to_successor(self) -> dict:
        """
        Transfer files that should be stored on successor to the successor node.
        Called when a node is leaving or when predecessor changes.
        Returns dict of transferred files.
        """
        if self.successor() < 0 or self.successor() not in self.id_to_chordnode_map:
            return {}
        
        transferred = {}
        files_to_remove = []
        
        for key_id, file_data in self.file_storage.items():
            # Check if this file should be on successor (files with key_id > successor are now successor's responsibility)
            if not file_data.get('is_replica', False):
                # This is a primary file, check if it should move to successor
                if self.is_in_range(key_id, self.node_id, self.successor(), include_end=False):
                    # File should stay with us
                    continue
        else:
                    # File should move to successor
                    try:
                        self.id_to_chordnode_map[self.successor()].proxy.store_file_rpc(
                            file_data['key'], 
                            file_data['data'], 
                            key_id
                        )
                        transferred[key_id] = file_data['key']
                        files_to_remove.append(key_id)
                        self.log(f"Transferred file '{file_data['key']}' to successor {self.successor()}", 1)
                    except Exception as e:
                        self.log(f"Error transferring file to successor: {e}", 1)
        
        # Remove transferred files
        for key_id in files_to_remove:
            del self.file_storage[key_id]
        
        return transferred
    
    def receive_files_from_predecessor(self, predecessor_id: int) -> int:
        """
        Receive files from predecessor that should now be stored on this node.
        Called when joining or when predecessor changes.
        Returns number of files received.
        """
        if predecessor_id < 0 or predecessor_id not in self.id_to_chordnode_map:
            return 0
        
        try:
            # Get files from predecessor that should be on us
            files_dict = self.id_to_chordnode_map[predecessor_id].proxy.get_files_for_successor_rpc(self.node_id)
            received = 0
            
            for key_id_str, file_data in files_dict.items():
                key_id = int(key_id_str)
                self.file_storage[key_id] = {
                    'key': file_data['key'],
                    'data': file_data['data'],
                    'key_id': key_id,
                    'timestamp': time.time(),
                    'is_replica': False
                }
                received += 1
                self.log(f"Received file '{file_data['key']}' from predecessor (key_id={key_id})", 1)
            
            return received
        except Exception as e:
            self.log(f"Error receiving files from predecessor: {e}", 1)
            return 0
    
    def get_files_for_successor_rpc(self, successor_id: int) -> dict:
        """
        RPC method to get files that should be transferred to successor.
        Returns dict of files that should be on the successor node.
        """
        files_to_transfer = {}
        
        for key_id, file_data in self.file_storage.items():
            if not file_data.get('is_replica', False):
                # Check if this file should be on successor
                if not self.is_in_range(key_id, self.node_id, successor_id, include_end=False):
                    files_to_transfer[str(key_id)] = {
                        'key': file_data['key'],
                        'data': file_data['data']
                    }
        
        return files_to_transfer
    
    # ========== Metrics RPC Methods ==========
    
    def get_metrics_summary_rpc(self) -> dict:
        """RPC method to get metrics summary"""
        return self.metrics.get_summary()
    
    def get_churn_rate_rpc(self, window_seconds: float = 60.0) -> dict:
        """RPC method to get churn rate"""
        return self.metrics.get_churn_rate(window_seconds)
    
    def get_failure_rate_rpc(self) -> dict:
        """RPC method to get failure rate"""
        return self.metrics.get_failure_rate()
    
    def get_latency_stats_rpc(self) -> dict:
        """RPC method to get latency statistics"""
        return self.metrics.get_latency_stats()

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