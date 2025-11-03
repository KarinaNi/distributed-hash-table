import threading
from xmlrpc.server import SimpleXMLRPCServer as RPCServer
from xmlrpc.client import ServerProxy
from typing import Optional
import hashing
import chord_rpc
from ids import in_open, in_open_closed


class ChordNodeEntry:
    def __init__(self, ip: str, port: int, proxy: Optional[ServerProxy] = None):
        self.ip = ip
        self.port = port
        self.proxy = proxy



class ChordNode:
    """Implements the logic for a single Chord peer."""

class ChordNode:
    def __init__(self, ip: str, port: int, m: int = 8, verbose: int = 0):
        self.addr = ChordNodeEntry(ip, port)
        self.m = m
        self.verbose = verbose
        self.node_id = hashing.get_node_id(ip, port, m)

        # per-node state FIRST
        self.id_to_chordnode_map: dict[int, ChordNodeEntry] = {}
        self.finger_table: dict[int, int] = {i: -1 for i in range(m + 1)}

        # start server
        self.server = RPCServer((ip, port), allow_none=True)
        # optional but nice: self.server.register_introspection_functions()
        self.server.register_instance(self)
        self.rpc_thread = threading.Thread(target=self._serve_rpc, daemon=True)
        self.rpc_thread.start()

        # now that server is listening, make loopback proxy WITH RETRY
        self.addr.proxy, _ = chord_rpc.get_uri_proxy(self.addr.ip, self.addr.port)
        if self.addr.proxy is not None:
            self.id_to_chordnode_map[self.node_id] = self.addr
        else:
            self.log("WARNING: failed to create self-proxy; local RPC short-circuit will be used", 0)

        self.log(f"Created node {self.node_id} at {ip}:{port}", 0)


    # Utilities


    def log(self, msg: str, level: int = 0):
        if self.verbose >= level:
            print(f"[Node {self.node_id}] {msg}")

    def close(self):
        self.log("Shutting down RPC server", 0)
        try:
            self.server.shutdown()
        finally:
            self.rpc_thread.join()

    def _serve_rpc(self):
        self.log("RPC server running", 1)
        self.server.serve_forever()

    # Successor / Predecessor helpers

    def successor(self) -> int:
        return self.finger_table[1]

    def set_successor(self, node_id: int):
        self.finger_table[1] = node_id

    def predecessor(self) -> int:
        return self.finger_table[0]

    def set_predecessor(self, node_id: int):
        self.finger_table[0] = node_id

    def get_successor_node(self) -> Optional[ChordNodeEntry]:
        sid = self.successor()
        return None if sid == -1 else self.id_to_chordnode_map[sid]

    def get_predecessor_node(self) -> Optional[ChordNodeEntry]:
        pid = self.predecessor()
        return None if pid == -1 else self.id_to_chordnode_map[pid]

    # Membership map management

    def add_node_to_map(self, node: ChordNodeEntry) -> int:
        node_id = hashing.get_node_id(node.ip, node.port, self.m)
        if node_id not in self.id_to_chordnode_map:
            proxy, uri = chord_rpc.get_uri_proxy(node.ip, node.port)
            if proxy:
                node.proxy = proxy
                self.id_to_chordnode_map[node_id] = node
                self.log(f"Added node {node_id} ({node.ip}:{node.port})", 1)
                return node_id
            self.log(f"Failed to create proxy for {node.ip}:{node.port}", 0)
            return -1
        return node_id

    def rm(self, node_id: int):
        if node_id in self.id_to_chordnode_map:
            del self.id_to_chordnode_map[node_id]
        for k, v in self.finger_table.items():
            if v == node_id:
                self.finger_table[k] = -1

    # Ring operations

    def create(self):
        """Start a new Chord ring."""
        self.set_predecessor(-1)
        self.set_successor(self.node_id)
        self.id_to_chordnode_map[self.node_id] = self.addr
        self.log("Created new ring", 0)

    def join(self, referral: ChordNodeEntry):
        """Join an existing ring via referral node."""
        self.set_predecessor(-1)
        ref_id = self.add_node_to_map(referral)
        if ref_id < 0:
            self.log("Join failed: could not add referral node", 0)
            return
        succ_dict = referral.proxy.rpc_find_successor(self.node_id)
        succ_entry = ChordNodeEntry(
            succ_dict["ip"], succ_dict["port"], ServerProxy(f"http://{succ_dict['ip']}:{succ_dict['port']}", allow_none=True)
        )
        succ_id = self.add_node_to_map(succ_entry)
        self.set_successor(succ_id)
        self.id_to_chordnode_map[self.node_id] = self.addr
        self.log(f"Joined ring. Successor = {succ_id}", 0)

    def stabilize(self):
        succ_id = self.successor()
        if succ_id == -1:
            self.log("No successor", 0); return

        succ = self.id_to_chordnode_map.get(succ_id)

        # get successor's predecessor (locally if needed)
        if succ_id == self.node_id or succ is None or succ.proxy is None:
            x = self.rpc_get_predecessor()
        else:
            x = succ.proxy.rpc_get_predecessor()

        if x:
            x_id = self.add_node_to_map(ChordNodeEntry(x["ip"], x["port"]))
            # SPECIAL CASE: if successor==self and x is someone else, adopt x
            if succ_id == self.node_id and x_id != self.node_id:
                self.set_successor(x_id)
            # normal Chord rule
            elif in_open(x_id, self.node_id, self.successor(), self.m):
                self.set_successor(x_id)

        # notify successor
        if succ_id == self.node_id or succ is None or succ.proxy is None:
            self.rpc_notify({"ip": self.addr.ip, "port": self.addr.port, "id": self.node_id})
        else:
            succ.proxy.rpc_notify({"ip": self.addr.ip, "port": self.addr.port, "id": self.node_id})



    def notify(self, node_dict):
        node_id = self.add_node_to_map(ChordNodeEntry(node_dict["ip"], node_dict["port"]))
        pred = self.predecessor()
        # accept if no predecessor yet, or predecessor==self, or n' ∈ (pred, self)
        if pred == -1 or pred == self.node_id or in_open(node_id, pred, self.node_id, self.m):
            self.set_predecessor(node_id)
            self.log(f"Predecessor set to {node_id}", 1)


    def check_predecessor(self):
        pid = self.predecessor()
        if pid == -1:
            return
        try:
            self.id_to_chordnode_map[pid].proxy.rpc_ping()
        except Exception:
            self.log("Predecessor failed, removing", 0)
            self.rm(pid)
            self.set_predecessor(-1)


    # Lookup logic

    def closest_preceding_node_id(self, id_: int) -> int:
        for i in range(self.m, 1, -1):
            f = self.finger_table.get(i, -1)
            if f != -1 and in_open(f, self.node_id, id_, self.m):
                return f
        return self.successor()

    def find_successor(self, id_: int) -> dict:
        """Return the node responsible for id_."""
        succ = self.successor()
        if succ == -1:
            return {"ip": self.addr.ip, "port": self.addr.port, "id": self.node_id}
        if in_open_closed(id_, self.node_id, succ, self.m):
            n = self.id_to_chordnode_map[succ]
            return {"ip": n.ip, "port": n.port, "id": succ}
        n_prime = self.closest_preceding_node_id(id_)
        if n_prime == self.node_id:
            n = self.id_to_chordnode_map[succ]
            return {"ip": n.ip, "port": n.port, "id": succ}
        return self.id_to_chordnode_map[n_prime].proxy.rpc_find_successor(id_)

    # --------------------------------------------------------------------------
    # RPC-exposed methods
    # --------------------------------------------------------------------------

    def rpc_ping(self) -> bool:
        return True

    def rpc_get_predecessor(self) -> Optional[dict]:
        pid = self.predecessor()
        if pid == -1:
            return None
        n = self.id_to_chordnode_map[pid]
        return {"ip": n.ip, "port": n.port, "id": pid}

    def rpc_get_successor(self) -> Optional[dict]:
        sid = self.successor()
        if sid == -1:
            return None
        n = self.id_to_chordnode_map[sid]
        return {"ip": n.ip, "port": n.port, "id": sid}

    def rpc_notify(self, node_dict):
        self.notify(node_dict)
        return True

    def rpc_find_successor(self, id_: int) -> dict:
        return self.find_successor(id_)
