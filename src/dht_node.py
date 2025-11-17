from typing import Optional as optional
import hashing
from chord_base import ChordNodeBase
from convenience import *
import os
import datetime as dt
import shutil
from glob import glob

DATA_SYNC_SECONDS = 5

class DHTNode(ChordNodeBase):
    REPLICATION_FACTOR = 3


    def __init__(self, ip: str, port: int, m: int, verbose: int = 0):
        super().__init__(ip, port, m, verbose)
        self.data_store:dict = {}  # key_id to key map (file value is not stored in memory)
        self.data_dir = f"shared_dir/{port}/CHORD_ROOT"
        self.cache = f"{self.data_dir}/chord_cache"

        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.cache, exist_ok=True)

        self.reset_data_store(clear_cache=True)

    # store a file in our local storage. return the key (hashed filename).
    # if the file exists already, update our data_store and file contents.
    def _store(self, old_path:str, contents:optional[str]=None) -> tuple[int,str]:
        key = hashing.get_key_id(get_path_with_no_data_dir(old_path), self.m)
        new_path = os.path.join(self.data_dir, get_path_with_no_data_dir(old_path))
        print(f"new path: {new_path}")

        # update file contents if given (very not efficient method)
        if contents is not None:
            with open(new_path, 'w') as f:
                f.write(contents)
        else:
            self.log(f"Given new filepath {new_path} (from {old_path}), but no contents to write to it!!", 0)
        self.data_store[key] = new_path
        return key,new_path

    # stare a new file (need the old path the store it in the right place and get the key)
    def store_replica(self, path: str, contents:str):
        key,path = self._store(path, contents)
        
        self.log(f"Stored replica with key '{key}', path '{path}'", 1)
        return True

    # store a key that actually belongs to us (i.e., not a replica) from a remote destination
    def store_primary(self, path: str):
        contents = ""
        with open(path, 'r') as f:
            contents = f.read()
        key,new_path = self._store(path, contents)

        self.log(f"Stored primary key '{key}' with path '{path}'", 1)
    
        self._replicate_to_successors(new_path, contents)
        return True

        # create replicas of data on the appropriate number of successors
    def _replicate_to_successors(self, path: str, contents:str) -> None:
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
                succ_entry.proxy.store_replica(path, contents)
                self.log(f"Replicated path '{path}' to node {current_id}", 1)

                # Walk to that node's successor to continue the chain
                next_dict = succ_entry.proxy.get_successor_node()
                next_id = self.add_node_from_dict(next_dict)
                
                current_id = next_id
                replicas_needed -= 1
            except Exception as e:
                self.log(f"Error replicating path '{path}' to {current_id}: {e}", 1)
                break

    def put_primary(self, path: str):
        return self.store_primary(path)

    # retrieve the value of a key from your local storage
    def get_from_local(self, path: str) -> optional[str]:
        if path in self.data_store.values():
            value = open(path, 'r').read()
            self.log(f"Retrieved path '{path}' with contents of length '{len(value)}'", 1)
            return value
        else:
            self.log(f"Path '{path}' not found in primary store", 1)
            return None

    # place contents of a path into either your own primary storage, or locate the 
    # # successor to the file key and rpc them the path to copy
    def put(self, path: str) -> bool:
        # TODO: allow more than just the basename
        hash_path = os.path.basename(path)
        key_id = hashing.get_key_id(hash_path, self.m)

        self.log(f"Putting path '{path}' with ID {key_id}", 1)
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.add_node_to_map(SockAddr(succ.ip, succ.port))
        if succ_id == self.node_id:
            return self.put_primary(path)
        else:
            try:
                return self.id_to_chordnode_map[succ_id].proxy.put(path)
            except Exception as e:
                self.log(f"Error in put RPC to node {succ_id}: {e}", 1)
                return False

    # retrieve the contents of a file from your or someone else's storage
    def get(self, path: str) -> optional[str]:
        key_id = hashing.get_key_id(get_path_with_no_data_dir(path), self.m)
        self.log(f"Getting path '{path}' with ID {key_id}", 1)
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.add_node_to_map(SockAddr(succ.ip, succ.port))

        if succ_id == self.node_id:
            return self.get_from_local(os.path.join(self.data_dir, path))
        else:
            try:
                return self.id_to_chordnode_map[succ_id].proxy.get(path)
            except Exception as e:
                self.log(f"Error in get RPC to node {succ_id}: {e}", 1)
                return None


    def absorb_other_data_store(self, other_data_store) -> None:
        for path in other_data_store.values():
            if (os.path.isfile(path)):
                self.store_primary(path)
            else:
                print(f"Couldn't find path {path} to absorb...", 1)


    def sync_data_store(self):
        now = dt.datetime.now()
        # look at all new/modified files in the past 2 epochs
        ago = now-dt.timedelta(seconds=(DATA_SYNC_SECONDS*2))

        for root, dirs, files in os.walk(self.data_dir):  
            for fname in files:
                path = os.path.join(root, fname)
                st = os.stat(path)    
                mtime = dt.datetime.fromtimestamp(st.st_mtime)
                if mtime > ago:
                    # TODO: HANDLE CHANGED FILES/CONSISTENCY AMONG REPLICAS
                    self.log(f"Found new/modified file {path} from {ago} seconds ago... total {len(self.data_store)} files", 1)
                    cache_path = os.path.join(self.cache, os.path.basename(path))
                    shutil.move(path, cache_path)
                    self.put(cache_path)


    def reset_data_store(self, clear_cache:bool=False):
        if clear_cache:
            for f in glob(f"{self.cache}/*"):
                if (not os.path.isdir(f)):
                    os.remove(f)
        
        self.move_to_cache("*") # move all of our files to a temporary spot so that we only keep the ones we're responsible for when we're done
        self.clear_data_dir()

        for root, dirs, files in os.walk(self.cache):  
            for fname in files:
                path = os.path.join(root, fname)
                self.log(f"Found file {path}... total {len(self.data_store)} files", 1)
                self.put(path)


    def move_to_cache(self, f_glob:str) -> None:
        for f in glob(f"{self.data_dir}/{f_glob}"):
            if (not os.path.isdir(f)):
                shutil.move(f, os.path.join(self.cache, get_path_with_no_data_dir(f)))

    def clear_data_dir(self) -> None:
        for f in glob(f"{self.data_dir}/*"):
            if (not os.path.isdir(f)):
                os.remove(f)

    # TODO: TRANSFER KEYS/FILES FORWARD WHEN NEEDED 
    def notify(self, n_prime_dict:dict) -> None:
        super().notify(n_prime_dict)

    def leave(self):
        if (self.successor() >= 0):
            self.id_to_chordnode_map[self.successor()].proxy.absorb_other_data_store(self.data_store)
            self.move_to_cache("*") # just to save 'em
            self.clear_data_dir()
            
        super().leave()