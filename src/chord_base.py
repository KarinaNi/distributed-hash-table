import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
import threading
import chord_rpc
from typing import Optional as optional
import time
from convenience import *
from socket import setdefaulttimeout  # used to set timeout for RPC
from threading import Lock

FIVE_HORSEMEN_OF_CONN_ERRORS = (ConnectionError, ConnectionAbortedError, ConnectionResetError, ConnectionRefusedError, TimeoutError)

class ChordNodeBase:
    node_id:int = -1
    max_id:int = 0  # 2^m - 1

    def __init__(self, ip:str, port:int, verbose:int=0):
        setdefaulttimeout(10)  # 10 second timeout, NOTE: this is set globally

        self.id_to_chordnode_map:dict[int,ChordNode_Entry] = {}  # ID to node info
        self.finger_table:dict[int,int] = {}         # index to ID

        self.r = 2 # TODO: number of successors to store AND replication factor
        self.successor_list = [] # self.r*[-1]

        self.addr:SockAddr = SockAddr(ip, port)
        self.m:int = -1
        self.verbose = verbose

        # Lamport logical clock for distributed ordering
        self.lamport: int = 0
        # optional map to keep per-key lamport timestamps when needed
        self.lamport_map: dict = {}

        print(f"[DEBUG] Creating RPC server on {ip}:{port}...")
        self.server = rpc_serv((ip, port), requestHandler=chord_rpc.RequestHandler, bind_and_activate=True, allow_none=True, logRequests=False)
        print(f"[DEBUG] RPC server created, starting thread...")
        self.rpc_thread = threading.Thread(target=self.serve_rpc_stuff)
        self.rpc_thread.start()
        print(f"[DEBUG] RPC thread started.")
        self.proxy_lock = Lock()  # this should probably be per-proxy?

        self.log(f"Created new node with ID = {self.node_id}, and started server on {ip}:{port}", 0)
        self.active:bool=False

    # ========== object management ========== #

    def setup(self):
        # init finger table
        print(f"[DEBUG] setup() called, initializing finger table...")
        for i in range(0, self.m + 1):
            self.finger_table[i] = -1  # Finger entries
        self.max_id = pow(2,self.m)-1
        print(f"[DEBUG] Computing node ID for {self.addr.ip}:{self.addr.port} with m={self.m}...")
        self.node_id = hashing.get_node_id(self.addr.ip, self.addr.port, self.m)
        print(f"[DEBUG] Node ID computed: {self.node_id}")
        self.successor_list = self.r*[-1]
        self.active = True
        print(f"[DEBUG] setup() complete, node is now active.")  # Now RPC server can respond to requests

    # shut down server and join server thread
    def close(self):
        self.log(f"Closing...", 0)
        self.server.shutdown()
        self.rpc_thread.join()

    # simple helper to print formatted output. Include verbosity because
    # it's somewhat analagous to priority
    def log(self, s:str, v:int):
        if self.verbose >= v: print(f"[{v} | Node {self.node_id} @ {self.lamport}] {s}")


    # ========== pred/succ helpers ========== #

    # return successor node (entry 1 in finger table)
    def successor(self) -> int:
        return self.finger_table[1]
    
    # set successor node ID (entry 1 in finger table)
    # NOTE: this function also updates the successor list, and thus should not
    # be used in functions that are actively working on the successor list
    def set_successor(self, node_id:int):
        # assert(node_id != self.node_id)
        self.finger_table[1] = node_id
        # update list to reflect changes. we do not do a full update
        # because we presume all node IDs in the list are OK
        self.successor_list.insert(0,node_id)
        if len(self.successor_list) > self.r:
            self.successor_list.pop()

    # return predecessor node (entry 0 in finger table)
    def predecessor(self):
        return self.finger_table[0]
    
    # set predecessor node (entry 0 in finger table)
    def set_predecessor(self, node_id:int):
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
    

    # fill out a successor list from scratch given that our first successor is set. only as accurate
    # as self.successor() is (const method, does not affect self.successor_list)
    def get_successor_list(self) -> list[int]:
        succ_list:list[int] = [self.successor()]  # we do not check for alive-ness
        num_succs = max(1, self.r)
        ref_id = self.successor()

        while len(succ_list) < num_succs:
            succ_node_id = -1
            # try to get the next successor ID
            try:
                if (not self.can_reach_id(ref_id)):
                    break

                succ_node_dict:dict = self.id_to_chordnode_map[ref_id].proxy.get_successor_node() # type: ignore
                succ_node_id = self.add_node_from_dict(succ_node_dict)

                if (succ_node_id in succ_list or succ_node_id == self.node_id):  # looped around
                    break
            except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"establish_successors: failed to contact successor {len(succ_list)+1}: {e}", 1)
            
            # either add ID to list, or skip over the ref_id to get its successor if we couldn't reach it
            if (succ_node_id < 0 or not self.can_reach_id(succ_node_id)):
                ref_id = self.add_node_to_map(self.find_successor(ref_id))  # find the successor to this failed ID
            else:
                succ_list.append(succ_node_id)
                ref_id = succ_node_id
                self.log(f"establish_successors: Got ID for successor {len(succ_list)} = {succ_node_id}", 2)

        self.log(f"Final successor list: {succ_list}", 2)
        return succ_list

            

    # TODO: 
    # def get_successors(self, node_id) -> list[int]:
    #     unique_ids:set = set()
    #     pass
    
    # ========== node management ========== #

    # remove a node from the map, finger table, and successor list.
    # update successor list if needed.
    def rm(self, node_id) -> None:
        self.log(f"Removing node {node_id}...", 1)
        
        # unless we are removing the predecessor, we want the finger table to have all live entries, so replace with old node's successor.
        # if successor list is used and we are replacing the successor, then use the successor list.
        # if node_id is the predecessor, then either 1. new_entry == self.node_id -> can_reach_id()==False || 2. new_entry != self.node_id -> we weren't the real successor
        # instead of find_successor.
        new_entry = -1

        if (self.successor() == node_id and len(self.successor_list) > 0):
            # first, grab the first ID in our successor list that's reachable. we regenerate the list
            # with the new successor as the first element. If the list length is one, skip right to find_successor()
            for i in range(1, len(self.successor_list)):  # start from 1 cause we're skipping the old successor
                if (self.can_reach_id(self.successor_list[i])):
                    new_entry = self.successor_list[i]
                    break
            
            if new_entry == -1:
                new_entry = self.add_node_to_map(self.find_successor(node_id))  # try getting the successor the hard way
                if not self.can_reach_id(new_entry): new_entry = -1

            self.log(f"Replacing old successor {self.successor()} with {new_entry} (if -1, then no successor in our list was valid, and we will use first live node in ftable)", 1)

            if new_entry >= 0:
                # just rebuild the list from scratch. way way easier than trying to rearrage existing things.
                # # we would just set the successor later when looping over the ftable, but get_successor_list 
                # uses our current successor(). we don't use set_successor() because it updates the successor list, 
                # and we don't want it to do that.
                self.finger_table[1] = new_entry  
                self.successor_list = self.get_successor_list()
            else:
                # nobody in our list was alive?? :(
                self.successor_list.clear()
        else:
            new_entry = self.add_node_to_map(self.find_successor(node_id))  # get old node's successor
        
        if not self.can_reach_id(new_entry) or new_entry == node_id:
            new_entry = -1  # if ID to use isn't valid, just fall back to the first live ftable entry

        # remove node_id from map and ftable
        if node_id in self.id_to_chordnode_map:
            del self.id_to_chordnode_map[node_id]
        for k, v in self.finger_table.items():
            if (v == node_id):
                self.finger_table[k] = -1  # invalidate entry
            elif (k > 0 and v >= 0 and new_entry == -1):  # notice that we don't use first live entry for predecessor
                new_entry = v

        # set old ftable entries to new_entry
        for k,v in self.finger_table.items():
            if v == -1:
                self.log(f"Filling newly vacant spot k={k} with entry {new_entry}", 2)
                self.finger_table[k] = new_entry


    # # call an arbitrary proxy function and use proxy_lock (FIXME: tbh i don't know if we need it, i just saw the program
    # # hangs after two simultaneous RPCs to the same node, investigate this if we have time), return the result or
    # # remove the offending node if any connection or timeout error is encountered
    # def proxy_call(self, proxy_node_id:int, proxy_func, args:list, lock_timeout:float=5):
    #     try:
    #         self.proxy_lock.acquire(blocking=True, timeout=lock_timeout)
    #         ret = proxy_func(*args)
            
    #     except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
    #         self.log(f"Connection failure/timeout for node {proxy_node_id} when attempting proxy call {proxy_func}({args}): {e}", 1)
    #         # remove node from table...
    #     finally:
    #         self.proxy_lock.release


    # add node to map and init proxy, and return corresponding ID
    def add_node_to_map(self, addr:SockAddr) -> int:
        # it is possible to have multiple calls to this, and we do not want those simultaneously!! i think...
        with self.proxy_lock:
            node_id = hashing.get_node_id(addr.ip, addr.port, self.m)

            if node_id == self.node_id: 
                self.log(f"Tried to add_node_to_map, but the ID was ours...", 3)
                return self.node_id  # i don't *think* we want our own ID in the map??
            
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
                self.log(f"Tried to add_node_to_map, but already had ID {node_id} in the map...", 3)  # Changed from 1 to 2
                return node_id  # Changed from -1 to node_id
    
    # add a node to the map based on a deserialized dict. return corresponding ID.
    def add_node_from_dict(self, addr_dict:dict) -> int:
        addr = SockAddr_from_dict(addr_dict)
        return self.add_node_to_map(addr)
    

    # whether the ID can be contacted by us (exists, is not us, and is in our map)
    def can_reach_id(self, node_id) -> bool:
        return node_id >= 0 and node_id in self.id_to_chordnode_map and node_id != self.node_id 
    
    # # check if ID is valid *AND* test its immediate reachability.
    # # we get impatient with the lock timeout by default cause this is intended to be
    # # something you call relatively frequently. However, if using this to gauge
    # # whether to drop a node or not, you probably want to bump it up to 10 or something
    # def can_reach_id_right_now(self, node_id, timeout:float = 3) -> bool:
    #     if not self.can_reach_id(node_id): return False
    #     response:dict = {}

    #     if self.proxy_lock.acquire(blocking=True, timeout=timeout):
    #         try:
    #             response:dict = self.id_to_chordnode_map[node_id].proxy.rpc_ping()  # type: ignore
    #         except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
    #             self.log(f"Ping to ID {node_id} failed: {e}.", 1)

    #         self.proxy_lock.release()

    #     return len(response) > 0

    # ========== lamport helpers ========== #
    """
    Advance our lamport clock. If `incoming` is provided, set lamport to max(local, incoming)+1.
    If `incoming` is not provided, it is set to 0 (i.e., initial value of clock), and thus will
    never be larger than self.lamport+1.
    """
    def bump_lamport(self, incoming: int = 0) -> int:
        self.lamport = max(self.lamport, int(incoming)) + 1
        self.log(f"Bumped lamport to {self.lamport} (incoming = {incoming})", 3)
        return self.lamport

    def get_lamport(self) -> int:
        return int(self.lamport)

    # ========== chord network management ========== #

    # join the network via a random referral node. The joining node
    # will search for its smallest successor via the referral node.
    def join(self, referral_addr:SockAddr) -> bool:
        # since it is so disastrous to have mismatched 'm' values (r doesn't really matter as much),
        # we have to ask somebody else what we're meant to use
        ref_proxy, uri = chord_rpc.get_uri_proxy(*referral_addr.get())
        if ref_proxy:
            try:
                net_info:dict = ref_proxy.rpc_ping() # type: ignore
                self.m = net_info['m']
                self.r = net_info['r']
                self.log(f"Initialized m = {self.m}, r = {self.r}", 1)
            except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Connection to referral node failed: {e}", 0)
                return False

        self.setup()        

        node_id = self.add_node_to_map(referral_addr)
        if (node_id < 0):
            self.log(f"Couldn't join: failed to add referral node to the RPC map...", 0)
            return False
        
        self.log(f"Successfully added referral node {node_id} to the RPC map...", 1)
        try:
            succ_node_dict:dict = self.id_to_chordnode_map[node_id].proxy.get_successor_node() # type: ignore
            succ_node_id = self.add_node_from_dict(succ_node_dict)
            if self.can_reach_id(succ_node_id):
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
        return True

    # create new ring
    def create(self, m, r) -> None:
        self.m = m
        self.r = r
        self.setup()
        self.log(f"Created new ring with node ID = {self.node_id}", 0)

    # leave network with as little disruption as possible
    # note: it is not recommended to keep the node alive after calling this
    def leave(self):
        """Gracefully leave the network"""
        self.log("Leaving network...", 0)
        self.active = False
        
        # Notify predecessor and successor
        if self.can_reach_id(self.predecessor()):
            try:
                # Update predecessor's successor to our successor
                if self.can_reach_id(self.successor()):
                    pred_node = self.id_to_chordnode_map[self.predecessor()]
                    succ_node = self.id_to_chordnode_map[self.successor()]
                    # Predecessor will update its successor during next stabilize
                    self.log(f"Notified predecessor {self.predecessor()}", 1)
            except Exception as e:
                self.log(f"Error notifying predecessor: {e}", 1)
        
        if self.can_reach_id(self.successor()):
            try:
                # Update successor's predecessor to our predecessor
                if self.can_reach_id(self.predecessor()):
                    succ_node = self.id_to_chordnode_map[self.successor()]
                    pred_dict = self.id_to_chordnode_map[self.predecessor()].addr.get_dict()
                    succ_node.proxy.notify(pred_dict)
                    self.log(f"Notified successor {self.successor()}", 1)
            except Exception as e:
                self.log(f"Error notifying successor: {e}", 1)
        
        self.log("Left network successfully", 0)

    # ========== chord fundamental algorithm ========== #

    # visit each finger in the finger table and update with the result of find_successor
    def fix_fingers(self) -> None:
        for i in range(1, self.m + 1):
            finger_id = (self.node_id + pow(2, i-1)) % (self.max_id + 1)
            try:
                succ = self.find_successor(finger_id)
                succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)

                if self.can_reach_id(succ_id):
                    self.finger_table[i] = succ_id
                    self.log(f"Fixed finger[{i}] = {self.finger_table[i]}", 4)
            except Exception as e:
                self.log(f"Error fixing finger[{i}]: {e}", 2)
    
    # Verify n's immediate successor with error checking and circular logic
    def stabilize(self) -> None:
        self.log(f"Starting stabilize", 3)
        # Handle single-node ring - no stabilization needed
        if self.successor() < 0:
            self.log("Cannot stabilize: no successor set", 2)
            return
            
        if not self.can_reach_id(self.successor()):
            self.log(f"Error during stabilize: successor {self.successor()} not reachable, attempting recovery", 1)
            # rm() actually does a lot of dirty work to keep our successors in line. if literally any other node in our
            # finger table exists, then huzzah, we have a successor. rm() does *not* check for aliveness though.
            # hence why we need try/except here.
            self.rm(self.successor())  

            if self.successor() == -1:
                # No nodes known, reset to self (single-node ring)
                self.log("No known nodes, ftable was reset to single-node ring...", 1)  # rm() should already have done that
                return
            
        try:
            x_dict:dict = self.id_to_chordnode_map[self.successor()].proxy.get_predecessor_node() # type: ignore
            x_id = self.add_node_from_dict(x_dict)

            if x_id >= 0:
                # Use circular comparison
                if (is_in_range(x_id, self.node_id, self.successor(), include_start=False, include_end=False)):
                    self.set_successor(x_id)
                    self.log(f"Updated successor to {x_id}", 1)

                # Notify successor
                if self.successor() in self.id_to_chordnode_map:
                    self.id_to_chordnode_map[self.successor()].proxy.notify(self.addr.get_dict())
        except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
            # presumably, successor has failed..
            self.log(f"Connection to ID {self.successor()} during stabilize failed: {e}", 0)
            self.rm (self.successor())
            # we're not going to try again. just wait for the next stabilize.
        except Exception as e:
            self.log(f"Error in stabilize: {e}", 1)


    # ping the predecessor to see if it is alive, if not, remove it
    def check_predecessor(self) -> None:
        # FIX: Implement predecessor failure detection
        if self.predecessor() < 0:
            return
        
        if not self.can_reach_id(self.predecessor()):
            self.log(f"Predecessor {self.predecessor()} not in map, removing", 1)
            self.rm(self.predecessor())
            return
        
        try:
            # Try to ping predecessor
            pred_node = self.id_to_chordnode_map[self.predecessor()]
            pred_node.proxy.rpc_ping()
        except FIVE_HORSEMEN_OF_CONN_ERRORS as e:
            # Predecessor has failed
            self.log(f"Predecessor {self.predecessor()} has failed: {e}", 1)
            self.rm(self.predecessor())
        except Exception as e:
            self.log(f"Failed, and don't know what happened... ({e})", 0)


    # find the closest node ID that preceeds the given node_id by searching
    # from the top of the finger table down. if no entries match, return own ID.
    # does not check aliveness or reachability.
    def closest_preceeding_node_id(self, node_id) -> int:
        # FIX: Use circular logic and check finger table properly
        for i in range(self.m, 0, -1):  # Start from highest finger
            if self.finger_table[i] >= 0 and self.finger_table[i] in self.id_to_chordnode_map:
                finger_id = self.finger_table[i]
                if is_in_range(finger_id, self.node_id, node_id, include_start=False,include_end=False):
                    return finger_id
        return self.node_id
    
    
    # find the smallest successor of the given node_id. return your own successor if 
    # node_id is between yours and the successor's. if successor is smaller than node_id,
    # we find the closest preceeding node in our finger table and pass it off to them.
    def find_successor(self, node_id) -> SockAddr:
        if (node_id == self.node_id):
            return self.addr
            
        if is_in_range(node_id, self.node_id, self.successor(), include_end=True,include_start=False):
            if self.can_reach_id(self.successor()):
                return self.id_to_chordnode_map[self.successor()].addr
            else:
                return self.addr
        else:
            n_prime = self.closest_preceeding_node_id(node_id)
            if (n_prime == self.node_id): 
                return self.addr
            if n_prime in self.id_to_chordnode_map:
                try:
                    succ_dict:dict = self.id_to_chordnode_map[n_prime].proxy.find_successor_rpc(node_id) # type: ignore
                    succ = SockAddr_from_dict(succ_dict)
                    return succ
                except FIVE_HORSEMEN_OF_CONN_ERRORS:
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
    
    # be notified by a potential predecessor of their existence
    def notify(self, n_prime_dict:dict) -> None:
        n_prime = SockAddr_from_dict(n_prime_dict)
        node_id = self.add_node_to_map(n_prime)
        if node_id >= 0:
            # Use circular comparison
            if (self.predecessor() < 0 or 
                (is_in_range(node_id, self.predecessor(), self.node_id, include_end=False,include_start=False))):
                self.set_predecessor(node_id)
                self.log(f"Updated predecessor to {node_id}", 1)


    # ========== RPC-specific methods ========== #

    # status ping, returns info about self and network
    def rpc_ping(self) -> dict:
        """
        Simple liveness + metadata check used by tests and other nodes.
        """
        if self.active:
            return {
                "ip": self.addr.ip,
                "port": self.addr.port,
                "m": self.m,
                "r": self.r,
                "id": self.node_id,  # <-- this fixes 'ID: unknown'
            }
        else:
            # When inactive, return empty dict so callers know it's not live
            return {}

        
    # format find_successor return value as dict for RPC
    def find_successor_rpc(self, node_id) -> dict:
        succ = self.find_successor(node_id)
        return succ.get_dict()

    def serve_rpc_stuff(self) -> None:
        # Create server
        self.server.register_introspection_functions()
        # Register an instance; all the methods of the instance are
        # published as XML-RPC methods
        self.server.register_instance(self)
        # Run the server's main loop
        self.server.serve_forever()
