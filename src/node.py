import hashing
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
import threading
import chord_rpc
from typing import Optional as optional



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

    def __init__(self, ip:str, port:int, m:int, verbose:int=0):
        self.addr = ChordNode_Entry(ip, port)
        self.m = m
        self.verbose = verbose
        self.chord_id = hashing.get_node_id(ip, port, m)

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

    def successor(self):
        return self.finger_table[1]
    def set_successor(self, node_id:int):
        self.finger_table[1] = node_id
    def predecessor(self):
        return self.finger_table[0]
    def set_predecessor(self, node_id:int):
        self.finger_table[0] = node_id
    def get_predecessor_node(self):
        return self.id_to_chordnode_map[self.predecessor()]
    def get_successor_node(self):
        return self.id_to_chordnode_map[self.successor()]
    def rm(self, node_id):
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
                self.log("Failed to add proxy with URI = {uri}", 0)
        else:
            self.log(f"Tried to add_node_to_map, but already had ID {node_id} in the map...", 1)
        return -1


    def join(self, referral_node:ChordNode_Entry):
        self.set_predecessor(-1)
        node_id = self.add_node_to_map(referral_node)

        if (node_id < 0):
            self.log(f"Couldn't join: failed to add referral node to the RPC map...", 0)
            return
        
        self.log(f"Successfully added referral node {node_id} to the RPC map...", 1)
        succ_node = self.id_to_chordnode_map[node_id].proxy.get_successor_node(self.node_id)
        succ_node_id = self.add_node_to_map(succ_node)
        self.set_successor(succ_node_id)
        self.log(f"Got successor = {self.successor()}", 1)
    
    # create new ring
    def create(self):
        self.set_predecessor(-1)
        self.set_successor(self.node_id)
    
    # verify n's immediate successor
    def stabilize(self):
        assert(self.successor() in self.id_to_chordnode_map)
        x = self.id_to_chordnode_map[self.successor()].proxy.get_predecessor_node()
        self.add_node_to_map(x)

        if (x > self.node_id and x < self.successor()):
            self.set_successor(x)

        self.id_to_chordnode_map[self.successor()].proxy.notify(self.addr)
        
    def notify(self, n_prime):
        node_id = self.add_node_to_map(n_prime)
        if (self.predecessor() < 0 or (node_id < self.node_id and node_id > self.predecessor())):
            self.set_predecessor(node_id)

    def fix_fingers(self):
        return
    
    def check_predecessor(self):
        if (predecessor_has_failed()):
            self.rm(self.predecessor())  # also resets predecessor to -1

    def closest_preceeding_node_id(self, node_id) -> int:
        for i in range(self.m, 1, -1):
            if (self.finger_table[i]  > self.node_id and self.finger_table[i] > node_id):
                return self.finger_table[i]
        return self.node_id
    
    def find_successor(self, node_id) -> ChordNode_Entry:
        if (node_id >= self.node_id and node_id < self.successor()):  # differs from paper implementation
            return self.id_to_chordnode_map[self.successor()]
        else:
            n_prime = self.closest_preceeding_node_id(node_id)
            if (n_prime == self.node_id): return self.addr  # what to actually do here? 
            return self.id_to_chordnode_map[n_prime].proxy.find_successor(node_id)
    

    def serve_rpc_stuff(self) -> None:
        # Create server
        self.server.register_introspection_functions()

        # Register a function under a different name
        def adder_function(x, y):
            print(f"Add request!!")
            return x + y
        self.server.register_function(adder_function, 'add')
        # self.server.register_function(self.notify, 'notify')


        # Register an instance; all the methods of the instance are
        # published as XML-RPC methods (in this case, just 'mul').
        class MyFuncs:
            def mul(self, x, y):
                return x * y

        self.server.register_instance(self)

        # Run the server's main loop
        self.server.serve_forever()