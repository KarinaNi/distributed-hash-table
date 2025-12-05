import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
from xmlrpc.client import ProtocolError
import threading
import chord_rpc
from typing import Optional as optional
import time
from convenience import *
from socket import setdefaulttimeout  # used to set timeout for RPC
from threading import Lock
try:
    from termcolor import cprint
except ImportError:
    # Fallback if termcolor is not installed
    def cprint(text, color=None, **kwargs):
        print(text)


T_COLORS = ["red", "yellow", "green", "cyan", "blue", "magenta"]
SIX_HORSEMEN_OF_CONN_ERRORS = (ConnectionError, ConnectionAbortedError, ConnectionResetError, ConnectionRefusedError, TimeoutError, ProtocolError)
TIMEOUT = 5

class ChordNodeBase:
    node_id:int = -1
    max_id:int = 0  # 2^m - 1
    color = "white"

    def __init__(self, ip:str, port:int, verbose:int=0):
        setdefaulttimeout(TIMEOUT)  # TIMEOUT second timeout, NOTE: this is set globally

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

        self.server = rpc_serv((ip, port), requestHandler=chord_rpc.RequestHandler, bind_and_activate=True, allow_none=True, logRequests=False)
        self.rpc_thread = threading.Thread(target=self.serve_rpc_stuff)
        self.rpc_thread.start()
        self.proxy_lock = Lock()  # this should probably be per-proxy?

        self.log(f"Created new node and started server on {ip}:{port}", 0)
        self.active:bool=False

    # ========== object management ========== #

    def reset(self):
        # init finger table
        self.id_to_chordnode_map.clear()

        for i in range(0, self.m + 1):
            self.finger_table[i] = -1  # Finger entries
        self.max_id = pow(2,self.m)-1
        self.node_id = hashing.get_node_id(self.addr.ip, self.addr.port, self.m)
        self.successor_list = self.r*[-1]

        nCols = len(T_COLORS)
        col_idx = self.node_id % (2*nCols)
        self.color = ""
        if col_idx >= nCols:
            col_idx -= nCols
            self.color = "light_"
        self.color += T_COLORS[col_idx]
        
        self.log(f"Reset node with ID = {self.node_id}", 1)

    # shut down server and join server thread
    def close(self):
        self.log(f"Closing...", 0)
        try:
            self.server.shutdown()
        except SIX_HORSEMEN_OF_CONN_ERRORS as e:
            self.log(f"Failure while closing RPC server: {e}", 0)
        self.rpc_thread.join(timeout=TIMEOUT)
        if self.rpc_thread.is_alive():
            self.log(f"WARN: thread did not terminate properly...", 0)
        self.log(f"Closed successfully.", 0)

    # simple helper to print formatted output. Include verbosity because
    # it's somewhat analagous to priority
    def log(self, s:str, v:int):
        if self.verbose >= v: 
            cprint(f"[{v} | {self.addr.port} | Node {self.node_id} @ {self.lamport}] ", color=self.color, on_color='on_black', end='')
            print(s)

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
        tried = set()

        while len(succ_list) < num_succs and self.active and ref_id not in tried and self.can_reach_id(ref_id):
            succ_node_id = -1
            # try to get the next successor ID
            try:
                tried.add(ref_id)

                succ_node_dict:dict = self.id_to_chordnode_map[ref_id].proxy.get_successor_node() # type: ignore
                succ_node_id = self.add_node_from_dict(succ_node_dict)

                if (succ_node_id in succ_list or succ_node_id == self.node_id):  # looped around
                    break

            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"establish_successors: failed to contact successor #{len(succ_list)+1} (ID {ref_id}): {e}", 1)
                self.rm(ref_id)
            
            # either add ID to list, or skip over the ref_id to get its successor if we couldn't reach it
            if (succ_node_id < 0 or not self.can_reach_id(succ_node_id)):
                ref_id = self.add_node_to_map(self.find_successor(ref_id, allow_rm=False))  # find the successor to this failed ID
            else:
                succ_list.append(succ_node_id)
                ref_id = succ_node_id
                self.log(f"establish_successors: Got ID for successor {len(succ_list)} = {succ_node_id}", 2)

        self.log(f"Final successor list: {succ_list}", 2)
        return succ_list

    # ========== node management ========== #

    # remove a node from the map, finger table, and successor list.
    # update successor list if needed.
    def rm(self, node_id) -> None:
        if not self.can_reach_id(node_id):
            return
        self.log(f"Removing node {node_id}...", 1)
        
        # unless we are removing the predecessor, we want the finger table to have all live entries, so replace with old node's successor.
        # if successor list is used and we are replacing the successor, then use the successor list.
        # if node_id is the predecessor, then either 1. new_entry == self.node_id -> can_reach_id()==False || 2. new_entry != self.node_id -> we weren't the real successor
        # instead of find_successor.
        new_entry = -1
        new_addr = None

        if (self.successor() == node_id and len(self.successor_list) > 0):
            # first, grab the first ID in our successor list that's reachable. we regenerate the list
            # with the new successor as the first element. If the list length is one, skip right to find_successor()
            for i in range(1, len(self.successor_list)):  # start from 1 cause we're skipping the old successor
                this_id = self.successor_list[i]
                if (self.can_reach_id(this_id)) and this_id != node_id:
                    new_entry = self.successor_list[i]
                    break
            
            if new_entry == -1:
                new_addr = self.find_successor(node_id, allow_rm=False)
                new_entry = hashing.get_node_id(*(new_addr.get()), self.m)  # try getting the successor the hard way
            if not self.can_reach_id(new_entry) or new_entry == node_id:
                new_entry = -1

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
            new_addr = self.find_successor(node_id, allow_rm=False)
            new_entry = hashing.get_node_id(*(new_addr.get()), self.m)  # get old node's successor
        
        if not self.can_reach_id(new_entry) or new_entry == node_id:
            new_entry = -1  # if ID to use isn't valid, just fall back to the first live ftable entry

        if new_entry >= 0 and new_addr:
            self.add_node_to_map(new_addr)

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


    # add node to map and init proxy, and return corresponding ID
    def add_node_to_map(self, addr:SockAddr) -> int:
        # it is possible to have multiple calls to this, and we do not want those simultaneously!! i think...
        with self.proxy_lock:
            node_id = hashing.get_node_id(addr.ip, addr.port, self.m)

            if node_id == self.node_id: 
                self.log(f"Tried to add_node_to_map, but the ID {node_id} was ours...", 4)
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
                self.log(f"Tried to add_node_to_map, but already had ID {node_id} in the map...", 4)  # Changed from 1 to 2
                return node_id  # Changed from -1 to node_id
    
    # add a node to the map based on a deserialized dict. return corresponding ID.
    def add_node_from_dict(self, addr_dict:dict) -> int:
        addr = SockAddr_from_dict(addr_dict)
        return self.add_node_to_map(addr)
    

    # whether the ID can be contacted by us (exists, is not us, and is in our map)
    def can_reach_id(self, node_id) -> bool:
        can_reach = node_id >= 0 and node_id in self.id_to_chordnode_map and node_id != self.node_id 
        self.log(f"Can reach ID {node_id} = {can_reach}", 4)
        return can_reach
    
    # check if ID is valid and remove if not.
    # return True if node is alive.
    def check_alive_else_rm(self, node_id) -> bool:
        response:dict = {}

        if self.can_reach_id(node_id):
            try:
                response:dict = self.id_to_chordnode_map[node_id].proxy.rpc_ping()  # type: ignore
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Ping to ID {node_id} failed: {e}.", 0)
            except Exception as e:
                self.log(f"Ping failed and I don't know why!!", 0)

        if len(response) == 0:
            self.log(f"Node {node_id} was not alive, removing...", 2)
            self.rm(node_id)
        else:
            self.log(f"Checked node {node_id} and found that it was alive", 4)

        return len(response) > 0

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
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Connection to referral node failed: {e}", 0)
                return False

        self.reset()
        self.active = True

        ref_node_id = self.add_node_to_map(referral_addr)
        if (ref_node_id < 0):
            self.log(f"Couldn't join: failed to add referral node to the RPC map...", 0)
            return False
        
        self.log(f"Successfully added referral node {ref_node_id} to the RPC map...", 1)
        try:
            succ_node_dict:dict = self.id_to_chordnode_map[ref_node_id].proxy.find_successor(self.get_finger_id(1)) # type: ignore
            succ_node_id = self.add_node_from_dict(succ_node_dict)
            if succ_node_id == self.node_id:
                self.log(f"Can't join; there's already another node with ID {succ_node_id} on the network...", 0)
                return False
            try:
                self.set_successor(succ_node_id)
                self.log(f"Got successor = {self.successor()}", 1)

                p_dict:dict = self.id_to_chordnode_map[succ_node_id].proxy.get_predecessor_node()  # type: ignore
                p_id = self.add_node_from_dict(p_dict)
                self.set_predecessor(p_id)
                self.log(f"Got predecessor = {self.predecessor()}", 1)

                self.id_to_chordnode_map[succ_node_id].proxy.notify(self.addr.get_dict())

                # init finger table
                for i in range(2, self.m+1):
                    if is_in_range(self.get_finger_id(i), self.node_id, self.finger_table[i-1]):
                        self.finger_table[i] = self.finger_table[i-1]
                    else:
                        next_node_dict:dict = self.id_to_chordnode_map[ref_node_id].proxy.find_successor(self.get_finger_id(i)) # type: ignore
                        next_id = self.add_node_from_dict(next_node_dict)
                        # if the returned ID cannot be reached (e.g., because it is our own ID), use the ref ID instead (even if it may not be mathematically quite correct)
                        if not self.can_reach_id(next_id): next_id = ref_node_id
                        self.finger_table[i] = next_id

            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Failed to add successor node: {e}. join may still work - will retry in stabilize", 0)
                # Set successor to referral node temporarily - will be corrected in stabilize
                self.set_successor(ref_node_id)
        except Exception as e:
            self.log(f"Error joining: {e}", 0)
            # On error, set successor to referral node as fallback
            if ref_node_id >= 0:
                self.set_successor(ref_node_id)
        self.update_others()
        return True

    # create new ring
    def create(self, m, r) -> None:
        self.m = m
        self.r = r
        self.reset()
        self.active = True
        self.log(f"Created new ring with node ID = {self.node_id}", 0)

    # leave network with as little disruption as possible
    # note: it is not recommended to keep the node alive after calling this
    def leave(self):
        """Gracefully leave the network"""
        self.log("Leaving network...", 0)
        self.active = False

        # self.check_alive_else_rm(self.predecessor())
        # self.check_alive_else_rm(self.successor())
        
        # Notify predecessor and successor
        # if self.can_reach_id(self.predecessor()) and self.can_reach_id(self.successor()):
            # try:
                # Update predecessor's successor to our successor
                # pred_node = self.id_to_chordnode_map[self.predecessor()]
                # pred_dict = self.id_to_chordnode_map[self.predecessor()].addr.get_dict()
                # succ_node = self.id_to_chordnode_map[self.successor()]
                # Predecessor will update its successor during next stabilize
                # self.log(f"Notified predecessor {self.predecessor()}", 1)

                # succ_node.proxy.notify(pred_dict)
                # self.log(f"Notified successor {self.successor()}", 1)
            # except Exception as e:
                # self.log(f"Error notifying predecessor: {e}", 1)
                # self.log(f"Error notifying successor: {e}", 1)

        self.reset()
        self.log("Left network successfully", 0)

    # ========== chord fundamental algorithm ========== #

    # fully fix and stabilize everything
    def full_stabilize(self) -> None:
        self.stabilize()
        self.fix_fingers()
        self.check_predecessor()
        self.successor_list = self.get_successor_list()

    # convenience func to get the baseline ID for the ith finger
    def get_finger_id(self, i) -> int:
        return (self.node_id + pow(2, i-1)) % (self.max_id + 1)

    # visit each finger in the finger table and update with the result of find_successor
    def fix_fingers(self) -> None:
        for i in range(1, self.m + 1):
            finger_id = self.get_finger_id(i)
            try:
                succ = self.find_successor(finger_id)
                succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
                if succ_id == self.node_id:
                    succ = SockAddr_from_dict(self.get_successor_node())  # we can't have ourselves in the table, so put successor instead

                if self.can_reach_id(succ_id):
                    self.update_finger_table(succ.get_dict(), i)
                    self.log(f"Fixed finger[{i}] = {self.finger_table[i]}", 4)
            except Exception as e:
                self.log(f"Error fixing finger[{i}]: {e}", 2)
    

    # Verify n's immediate successor with error checking and circular logic
    def stabilize(self) -> None:
        self.log(f"Starting stabilize", 3)
        # Handle single-node ring - no stabilization needed
        if not self.active:
            self.log(f"Cannot stabilize: node is not active", 1)
            return
        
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
        except SIX_HORSEMEN_OF_CONN_ERRORS as e:
            # presumably, successor has failed..
            self.log(f"Connection to ID {self.successor()} during stabilize failed: {e}", 0)
            self.rm (self.successor())
            # we're not going to try again. just wait for the next stabilize.
        except Exception as e:
            self.log(f"Error in stabilize: {e}", 1)


    # ping the predecessor to see if it is alive, if not, remove it
    # note: this is now kind of just a wrapper around the more generalized check_alive_else_rm() function
    def check_predecessor(self) -> None:
        if not self.check_alive_else_rm(self.predecessor()):
            # Predecessor has failed
            self.log(f"Predecessor {self.predecessor()} has failed.", 1)

    # find the closest node ID that preceeds the given node_id by searching
    # from the top of the finger table down. if no entries match, return own ID.
    # does not check aliveness or reachability.
    def closest_preceeding_node_id(self, node_id) -> int:
        # FIX: Use circular logic and check finger table properly
        for i in range(self.m, 0, -1):  # Start from highest finger
            if self.can_reach_id(self.finger_table[i]):
                finger_id = self.finger_table[i]
                if is_in_range(finger_id, self.node_id, node_id, include_start=False,include_end=False):
                    return finger_id
        return self.node_id
    

    # return SockAddr dict of closest preceeding node according to this node's finger table
    def closest_preceeding_node(self, tgt_id) -> dict:
        ret_id = self.closest_preceeding_node_id(tgt_id)
        return self.get_addr_from_id(ret_id)

    
    def find_predecessor(self, node_id, allow_rm) -> dict:
        n_prime = self.predecessor()
        n_prime_succ = self.node_id
        tried = set()

        if not self.can_reach_id(self.predecessor()):
            return {}
        n_prime_dict = self.id_to_chordnode_map[self.predecessor()].addr.get_dict()

        # TODO: are we sure this loop always exits?
        while not is_in_range(node_id, n_prime, n_prime_succ, include_start=False, include_end=True) and n_prime not in tried:
            tried.add(n_prime)
            try:
                self.log(f"find_predecessor(): n' = {n_prime}, n' succ = {n_prime_succ} (tgt = {node_id})", 2)
                # ask n' for its closest preceeding node
                n_prime_dict:dict = self.id_to_chordnode_map[n_prime].proxy.closest_preceeding_node(node_id) # type: ignore

                if not len(n_prime_dict):
                    self.log(f"find_predecessor(): closest_preceeding_node() didn't return an address?", 1)
                    return {}

                n_prime = self.add_node_from_dict(n_prime_dict)
                if n_prime == self.node_id:
                    self.log(f"find_predecessor(): returning own address", 3)
                    return self.addr.get_dict()
                
                if n_prime in tried:
                    self.log(f"Found repeat n' ({n_prime}) (checked {tried}), find_predecessor() failed...", 1)
                    return {}

                n_prime_succ:int = self.id_to_chordnode_map[n_prime].proxy.successor()  # type: ignore
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                print(f"Failure during find_predecessor: {e}.")
                if allow_rm:
                    self.rm(n_prime)  # since the RPC calls are done on n_prime
                return {}
            except Exception as e:
                print(f"find_predecessor(): unknown exception: {e}")
                return {}

        self.log(f"find_predecessor() result (target {node_id}): {n_prime_dict}", 2)
        return n_prime_dict
    
    # find the smallest successor of the given node_id. return your own successor if 
    # node_id is between yours and the successor's. if successor is smaller than node_id,
    # we find the closest preceeding node in our finger table and pass it off to them.
    def find_successor(self, node_id, allow_rm:bool=True) -> SockAddr:
        ret = self.do_find_successor(node_id, allow_rm)
        self.log(f"find_successor() result = {ret.get()}", 3)
        return ret

    def do_find_successor(self, node_id, allow_rm:bool) -> SockAddr:
        n_prime_dict = self.find_predecessor(node_id, allow_rm=False)
        
        if not len(n_prime_dict): 
            return self.addr
        else:
            n_prime = self.add_node_from_dict(n_prime_dict)
            if self.can_reach_id(n_prime):
                try:
                    succ_dict:dict = self.id_to_chordnode_map[n_prime].proxy.get_successor_node()  # type: ignore
                    return SockAddr(**succ_dict)
                except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                    self.log(f"Error in do_find_successor(): {e}", 0)
                    return self.addr
            elif n_prime == self.node_id and self.can_reach_id(self.successor()):
                return self.id_to_chordnode_map[self.successor()].addr
            else:
                return self.addr#SockAddr(**n_prime_dict)
        # if is_in_range(node_id, self.predecessor(), self.node_id, include_start=False,include_end=True):
        #     # if self.can_reach_id(self.predecessor()):
        #     #     return self.id_to_chordnode_map[self.predecessor()].addr
        #     # else:
        #         return self.addr
        # else:
        #     n_prime = self.closest_preceeding_node_id(node_id)
        #     if (n_prime == self.node_id): 
        #         return self.addr
        #     if n_prime in self.id_to_chordnode_map:
        #         try:
        #             succ_dict:dict = self.id_to_chordnode_map[n_prime].proxy.find_successor_rpc(node_id) # type: ignore
        #             succ = SockAddr_from_dict(succ_dict)
        #             return succ
        #         except FIVE_HORSEMEN_OF_CONN_ERRORS:
        #             self.log(f"Error in find_successor RPC: connection to ID {n_prime} failed.", 0)
        #             self.rm (n_prime)
        #             preceed_id = self.closest_preceeding_node_id(n_prime)
                    
        #             # now need to restart find_successor...
        #             # FIXME: I'm not sure this works?
        #             self.log(f"Found directly preceeding node {preceed_id}. Retrying find_successor()...", 1)
        #             return self.find_successor(preceed_id)
        #         except Exception as e:
        #             self.log(f"Error in find_successor RPC: {e}", 1)
        #             return self.addr
        #     return self.addr
    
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


    def update_others(self) -> None:
        for i in range(1, self.m+1):
            p = self.find_predecessor((self.node_id - pow(2, i-1)) % self.max_id, allow_rm=False)
            if len(p):
                p_id = self.add_node_from_dict(p)
                if self.can_reach_id(p_id):
                    self.log(f"Updating node {p_id} with my ID {self.node_id}", 1)
                    try:
                        self.id_to_chordnode_map[p_id].proxy.update_finger_table(self.addr.get_dict(), i)
                    except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                        self.log(f"Error trying to update Node {p_id}'s finger table entry {i}: {e}", 0)


    def is_valid_finger_table_value(self, node_id, i):
        return node_id >= 0 and is_in_range(node_id, self.get_finger_id(i), self.node_id, include_start=True) and self.can_reach_id(node_id)

    def update_finger_table(self, node, i):
        # --- Normalize the incoming node to a node_id ---
        if isinstance(node, dict):
            # XML-RPC call with address dict
            sock = SockAddr_from_dict(node)
            node_id = self.add_node_to_map(sock)
        else:
            # Assume it's already a node ID
            node_id = int(node)

        self.log(f"Attempting to add ID {node_id} to finger table at position {i}...", 3)

        # --- Normalize the current finger table entry to a node_id (or -1) ---
        current = self.finger_table.get(i, -1)

        if isinstance(current, dict):
            # Defensively handle the case where a dict leaked into the finger table
            current_id = self.add_node_to_map(SockAddr_from_dict(current))
        else:
            try:
                current_id = int(current)
            except (TypeError, ValueError):
                current_id = -1

        # --- Validity checks using only ints ---
        new_valid = self.is_valid_finger_table_value(node_id, i)
        current_valid = self.is_valid_finger_table_value(current_id, i)

        # Decide whether we should replace the current entry with node_id
        should_update = (
            new_valid and (
                # either the current entry is invalid
                not current_valid
                # or node_id is a better fit in the interval (self.node_id, current_id)
                or is_in_range(node_id, self.node_id, current_id)
            )
        )

        if should_update:
            self.log(f"Updating finger table entry {i} from {current_id} to {node_id}...", 1)
            if i == 1:
                self.set_successor(node_id)
            else:
                self.finger_table[i] = node_id


    # ========== RPC-specific methods ========== #

    # status ping, returns info about self and network
    def rpc_ping(self) -> dict:
        if (self.active):
            return {"ip": self.addr.ip,
                "port": self.addr.port,
                "m": self.m,
                "r": self.r}
        else:
            return {}
        
    # format find_successor return value as dict for RPC
    def find_successor_rpc(self, node_id) -> dict:
        succ = self.find_successor(node_id)
        return succ.get_dict()
    

    def get_addr_from_id(self, node_id) -> dict:
        if node_id == self.node_id:
            return self.addr.get_dict()
        elif self.can_reach_id(node_id):
            return self.id_to_chordnode_map[node_id].addr.get_dict()
        else:
            return {}

    # def get_predecessor_node(self) -> dict:
    #     if self.can_reach_id(self.predecessor()):
    #         return self.id_to_chordnode_map[self.predecessor()].addr.get_dict()
    #     else:
    #         return self.addr.get_dict()


    def validate_finger_table(self) -> bool:
        """
        Validate finger table entries.
        Returns True if all fingers are valid, False otherwise.
        This is a stub that should be overridden by subclasses.
        """
        # Basic validation: check if fingers point to nodes in map
        for i in range(1, self.m + 1):
            finger_id = self.finger_table.get(i, -1)
            if finger_id >= 0 and finger_id not in self.id_to_chordnode_map:
                return False
        return True
    
    def put_file(self, key: str, data: str) -> bool:
        """
        Store a file in the DHT.
        This is a stub that should be overridden by subclasses.
        """
        # Default implementation - should be overridden
        return False
    
    def list_files(self) -> list:
        """
        List all files stored on this node.
        Returns a list of file dictionaries with 'key', 'key_id', 'is_replica', etc.
        This is a stub that should be overridden by subclasses.
        """
        # Default implementation - should be overridden
        return []

    def serve_rpc_stuff(self) -> None:
        # Create server
        self.server.register_introspection_functions()
        # Register an instance; all the methods of the instance are
        # published as XML-RPC methods
        self.server.register_instance(self)
        # Run the server's main loop
        self.server.serve_forever()
