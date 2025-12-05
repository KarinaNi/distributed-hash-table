from typing import Optional as optional
import hashing
from chord_base import ChordNodeBase
from convenience import *
import os
import datetime as dt
import shutil
from glob import glob
from threading import Lock
from xmlrpc.client import ProtocolError


DATA_SYNC_SECONDS = 5
SIX_HORSEMEN_OF_CONN_ERRORS = (ConnectionError, ConnectionAbortedError, ConnectionResetError, ConnectionRefusedError, TimeoutError, ProtocolError)

class DHTNode(ChordNodeBase):
    def __init__(self, ip: str, port: int, verbose: int = 0):
        super().__init__(ip, port, verbose)
        self.data_store:dict = {}  # key_id to key map (file value is not stored in memory)
        self.replicas:list[int] = [] # key_ids that are replicas (hence should not be moved off of our local storage)
        self.data_dir = f"shared_dir/{port}/CHORD_ROOT"

        self.cache:dict[str,str] = {}  # basepath to contents, stored in memory (for fast access, storing in-flight files)
        self.lock = Lock()
        self.nodes_with_replicas = set()

        os.makedirs(self.data_dir, exist_ok=True)
        self.reset_data_store()


    def reset_data_store(self):
        for path in glob(self.data_dir):
            if os.path.isfile(path):
                self.log(f"Found file {path}... total {len(self.data_store)} files", 1)
                self.put(get_base_path(path), fget(path))

        for path in glob(self.data_dir):
            if os.path.isfile(path):
                # idk if we really need to bother locking here?
                if path_to_key(path, self.m) not in self.data_store:
                    # after 'put'-ing all of our files, we remove any files that did
                    # not end up in our data_store (i.e., they belonged to somebody else)
                    self.move_to_cache([path], copy=False)
                    self.log(f"Moved file '{path}' into cache since it was not in our data_store", 1)

    # ========== storing chord keys ========== #

    def put_will_be_primary(self, path) -> bool:
        key_id = hashing.get_key_id(path, self.m)
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)

        return key_id == succ_id

    # place contents of a file into either your own primary storage, or locate the 
    # successor to the file key and rpc them the filename and contents

    def put(self, path: str, contents: str) -> bool:
        key_id = hashing.get_key_id(path, self.m)
        self.log(f"Putting path '{path}' with ID {key_id}", 1)

        succ = self.find_successor(key_id)
        succ_id = self.add_node_to_map(SockAddr(succ.ip, succ.port))

        if succ_id == self.node_id:
            # We are the responsible node: store as primary (and replicate inside put_primary)
            return self.put_primary(path, contents)
        else:
            try:
                # find_successor returns the node responsible for the key, so we can call put_primary()
                return self.id_to_chordnode_map[succ_id].proxy.put_primary(path, contents)  # type: ignore
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Error in put RPC to node {succ_id}: {e}", 1)
                # Fallback: store locally so we don't lose the file
                self.log(
                    f"Falling back to local put_primary for '{path}' "
                    f"(key {key_id}) due to RPC failure",
                    1
                )
                return self.put_primary(path, contents)


    def put_primary(self, path: str, contents:str):
        return self.store_primary(path, contents)

    # store a file in our local storage. return the key (hashed filename).
    # if the file exists already, update our data_store and file contents.
    def store(self, old_path:str, contents:optional[str]=None) -> tuple[int,str]:
        path = get_base_path(old_path)
        key = hashing.get_key_id(path, self.m)
        new_path = os.path.join(self.data_dir, path)
        self.log(f"store(): new path = {new_path}", 2)

        if contents:
            # update file contents if given (very not efficient method)
            if not fput(new_path, contents):
                self.log(f"Failed writing contents to path {new_path}", 0)
            
        with self.lock:
            self.data_store[int(key)] = new_path
        # not only do we know the file is in data_dir, we also know that this entry is now invalid,
        # so we drop it.
        if path in self.cache:
            del self.cache[path]
        self.log(f"Stored file {new_path} with key {key}", 1)

        return key,new_path

    # store a key that actually belongs to us (i.e., not a replica)
    def store_primary(self, path: str, contents:str):
        key,new_path = self.store(path, contents)
        # if the file was previously a replica, make sure it isn't identified that way anymore
        if key in self.replicas:
            self.replicas.remove(key)

        # advance our lamport clock for a local write
        ts = self.bump_lamport()
        self.lamport_map[int(key)] = ts
        self.log(f"Stored primary key '{key}' with path '{new_path}' (lamport={ts})", 1)

        # propagate lamport ts and our node id to replicas
        self.replicate_to_successors(new_path, contents, lamport_ts=ts, origin_node_id=self.node_id)
        return True
    
    # FIXME: TIMESTAMPS ARE VERY WONKY
    def store_replica(self, path: str, contents: str, lamport_ts: int, origin_node_id: int) -> bool:
        """
        Store a replica of a file locally, resolving conflicts with Lamport timestamps.

        Called via XML-RPC from other nodes' replicate_to_successors().
        """

        # Normalize to base path (no CHORD_ROOT)
        base_path = get_base_path(path)
        key = hashing.get_key_id(base_path, self.m)
        if key not in self.replicas:
            self.replicas.append(key)

        # What do we currently know about this key?
        current_ts = self.lamport_map.get(key, None) if key in self.data_store else None

        # CASE 1: We have no local version yet → always accept
        if current_ts is None:
            key2, new_path = self.store(base_path, contents)

            self.lamport_map[key2] = lamport_ts
            self.log(
                f"Stored new replica with key '{key2}', path '{new_path}' "
                f"(lamport={lamport_ts}, origin={origin_node_id})",
                1,
            )
            return True

        # CASE 2: Incoming is strictly newer → overwrite local
        if lamport_ts > current_ts:
            key2, new_path = self.store(base_path, contents)

            self.lamport_map[key2] = lamport_ts
            self.log(
                f"Overwrote replica for key '{key2}' with newer version "
                f"(old_ts={current_ts}, new_ts={lamport_ts}, origin={origin_node_id})",
                1,
            )
            return True

        # CASE 3: Incoming is strictly older → ignore
        if lamport_ts < current_ts:
            self.log(
                f"Ignored older replica for key '{key}' "
                f"(local_ts={current_ts}, incoming_ts={lamport_ts}, origin={origin_node_id})",
                2,
            )
            return True

        # CASE 4: lamport_ts == current_ts → tie-break by origin ID
        # Deterministic rule: higher origin_node_id wins
        if origin_node_id is not None and origin_node_id > self.node_id:
            # Accept incoming contents
            key2, new_path = self.store(base_path, contents)

            self.lamport_map[key2] = lamport_ts
            self.log(
                f"Tie on lamport ({lamport_ts}) for key '{key2}'; "
                f"accepted incoming replica from node {origin_node_id} over local node {self.node_id}",
                1,
            )
            return True
        else:
            # Keep local version
            self.log(
                f"Tie on lamport ({lamport_ts}) for key '{key}'; "
                f"kept local replica on node {self.node_id} over origin {origin_node_id}",
                1,
            )
            return True


    # store a new file (need the old path the store it in the right place and get the key)
    def replicate_to_successors(self, path: str, contents: str, lamport_ts: int, origin_node_id: int) -> None:
        """
        Replicate file `path` to up to (r-1) successors from our successor_list.
        Assumes we (self) are the primary for this key.
        """
        # Get our successor list
        succ_ids = self.get_successor_list()  # e.g. [succ1, succ2, ...]
        if not succ_ids:
            self.log("replicate_to_successors: no successors available", 1)
            return

        # We want r-1 replicas, and we skip the first entry if that is *ourself*
        # depending on how you define successor_list. If successor_list never
        # includes self, just take the first (r-1) entries.
        max_replicas = max(0, self.r)

        # Defensive slice so we don't overrun the list
        candidates = self.successor_list#succ_ids[:max_replicas]
        self.log(f"Candidates for replication: {candidates}", 2)

        for sid in candidates:
            if not self.can_reach_id(sid):
                continue

            proxy = self.id_to_chordnode_map[sid].proxy

            try:
                proxy.store_replica(path, contents, lamport_ts, origin_node_id)
                self.nodes_with_replicas.add(sid)
                self.log(
                    f"Replicated path '{path}' to node {sid} "
                    f"(lamport={lamport_ts}, origin={origin_node_id})",
                    1
                )
            except Exception as e:
                self.log(
                    f"Error replicating path '{path}' to {sid}: {e}",
                    1
                )


    # ========== getting chord keys ========== #

    # retrieve the contents of a file from your or someone else's storage
    def get(self, path: str) -> optional[str]:
        key_id = hashing.get_key_id(get_base_path(path), self.m)
        self.log(f"Getting path '{path}' with ID {key_id}", 1)

        # we check no matter the circumstances; you never know where replicas might end up or
        # what could be leftover in our cache..
        if (path in self.cache):
            self.log(f"get() interrupted; path {path} was found directly in our cache!", 2)
            self.fetch_from_cache([path], overwrite_existing=False)  # this will put the key_id into our data store, so we always pass the next 'if'
        if (key_id in self.data_store):
            self.log(f"get() interrupted; key {key_id} was found directly in our data_store. returning...", 1)
            contents = self.get_from_local(key_id, update_cache=True)
            if contents is not None: 
                return contents
            else:
                self.log(f"Key {key_id} was in our data_store, but the file could not be retrieved from local...", 0)
                # continue on to see if any replicas are available...

        # Find primary
        succ = self.find_successor(key_id)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.add_node_to_map(SockAddr(succ.ip, succ.port))

        # Case 1 — this node is the primary
        if succ_id == self.node_id:
            self.log(f"Key was not found here despite being the primary node..", 1)
            # return self.get_from_local(key_id, update_cache=True)
        else:
            # Case 2 — attempt to read from successor node
            try:
                contents:optional[str] = self.id_to_chordnode_map[succ_id].proxy.get(path) # type: ignore
                if contents is not None:
                    return contents
                else:
                    self.log(f"Key was not found on primary node {succ_id}..", 1)
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Primary node {succ_id} unreachable: {e}", 1)

        # Case 3 — fallback to replicas
        self.log(f"Falling back to replicas for key {key_id}...", 1)

        tried = set([succ_id, self.node_id])
        current_id = succ_id

        for _ in range(self.r - 1):
            # Find next successor
            try:
                # find the node immediately after the one who didn't have the key
                next_info = self.find_successor(current_id)
                # next_info = self.id_to_chordnode_map[current_id].proxy.get_successor_node()
                # next_id = self.add_node_from_dict(next_info)
                next_id = self.add_node_to_map(next_info)
            except SIX_HORSEMEN_OF_CONN_ERRORS:
                self.log(f"Unable to reach successor of {current_id}", 1)
                return None

            # Loop detection / exhaustion
            if next_id is None or next_id in tried:
                self.log(f"No replicas left to try for key {key_id}", 1)
                return None

            tried.add(next_id)

            # Try reading from replica
            try:
                # if next_id == self.node_id:
                #     val = self.get_from_local(key_id, update_cache=True)
                # else:
                val:optional[str] = self.id_to_chordnode_map[next_id].proxy.get(path)  

                if val is not None:
                    self.log(f"Replica for key {key_id} found at node {next_id}", 1)
                    return val
            except SIX_HORSEMEN_OF_CONN_ERRORS:
                self.log(f"Replica node {next_id} unreachable; checking next...", 1)

            current_id = next_id


    # retrieve the value of a key from your local storage
    def get_from_local(self, key:int, update_cache:bool=False) -> optional[str]:
        if key in self.data_store:
            path = self.data_store[key]
            replica_str = "replica" if key in self.replicas else "primary"

            if (path in self.cache):
                self.log(f"Got cached {replica_str} path {path}!", 1)
                return self.cache[path]  # saves us a trip to disk!
            
            value = fget(path)
            cache_msg = " updating cache..." if update_cache else ""
            self.log(f"Retrieved {replica_str} path '{path}' with contents of length '{len(value)}'.{cache_msg}", 1)

            if update_cache:
                self.move_to_cache([path], copy=True)  # cache this, it's a recent access
            return value
        else:
            self.log(f"Key '{key}' not found in primary store...", 1)
            return None

    # ========== file system interfacing ========== #

    # load in the contents of a given path, trim it, and call put()
    # NOTE: THIS SHOULD NOT BE CALLED BY ANYBODY BUT MAIN. This function
    # performs special handling on the filename, as it is presumed to be
    # from outside the chord filesystem (shared_dir/CHORD_ROOT/)
    def put_external_path(self, path_not_trimmed: str) -> bool:
        path = convert_non_chord_path(path_not_trimmed)
        contents = fget(path_not_trimmed, allow_invalid_path=False)
        return self.put(path, contents)


    def has_keys(self, keys_to_find) -> list:
        return [k for k in keys_to_find if k in self.data_store]

    # called via RPC with a list of path, contents to store in our data_store.
    # paths should be "base" paths (i.e., without the "CHORD_ROOT" prefix), however,
    # path_to_key will sanitize it if not
    # return a list of paths that we did NOT successfully 'put' (be it here or elsewhere).
    def absorb_predecessor_files(self, batch:dict, can_fwd:bool) -> list[str]:
        failed_paths = []
        for path, contents in batch.items():
            self.log(f"Absorbing file '{path}'", 2)
            # note that this is OK even if not used by predecessior, it just means that it may take severak
            # stabilize rounds to move the files to the correct node, with O(n) time.
            put_func = self.put if can_fwd else self.put_primary  # FIXME
            if not (put_func(path,contents)):
                failed_paths.append(path)
        if (len(failed_paths)):
            self.log(f"absorb_predecessor_files: {len(failed_paths)} paths could not be moved: {failed_paths}", 0)
        return failed_paths


    def absorb_replica_files(self, batch:dict, ts, origin) -> None:
        for path, contents in batch.items():
            self.log(f"Absorbing replica '{path}'...", 2)
            self.store_replica(path, contents, ts, origin)


    def get_primary_keys(self) -> list:
        return [k for k in self.data_store.keys() if k not in self.replicas]

    # FIXME: it is currently possible for some replicas to become "dangling" and thus can't be cleaned up on delete.
    # however, they will not persist since replicas are removed after nodes are closed, so it's ok
    def remove_replica_files(self, paths:list[str]) -> None:
        # paths = [path for path in paths if (hashing.get_key_id(path, self.m) in self.replicas and path in self.data_store)]
        self.move_to_cache(paths, copy=False)


    def load_local_files_batch(self, keys) -> dict[str,str]:
        paths_to_contents = {}
        for key in keys:
            with self.lock:  # we need these to be atomic since the value at self.data_store[key] needs to stay the same
                contents = self.get_from_local(key)
                if contents is not None:
                    paths_to_contents[get_base_path(self.data_store[key])] = contents
        return paths_to_contents


    # replicate all primary files to the target node (does not check if the target is a successor)
    def replicate_all_to(self, target_id) -> bool:
        if not self.can_reach_id(target_id): return False

        keys = self.get_primary_keys()
        files_to_replicate = self.load_local_files_batch(keys)
        ts = self.bump_lamport()

        try:
            self.id_to_chordnode_map[target_id].proxy.absorb_replica_files(files_to_replicate, ts, self.node_id)
            self.nodes_with_replicas.add(target_id)
        except Exception as e:
            self.log(f"Failed trying to replicate all to node {target_id}: {e}", 0)
            return False
        return True 
    

    def sync_data_store(self):
        self.log(f"Syncing data_store...", 3)
        # now = dt.datetime.now()
        # look at all new/modified files in the past 2 epochs
        # ago = now-dt.timedelta(seconds=(DATA_SYNC_SECONDS*2))
        # for root, dirs, files in os.walk(self.data_dir):  
            # for fname in files:
        for path in glob(f"{self.data_dir}/*"):
            # path = os.path.join(root, fname)
            if (not os.path.isfile(path)): continue  # Limited to only files right now, no dirs
            # st = os.stat(path)    
            # mtime = dt.datetime.fromtimestamp(st.st_mtime)
            # # FIXME: THIS ALWAYS IS TRUE, BECAUSE WE REFRESH THE FILE IF IT'S DETECTED MODIFIED/NEW,
            # # THUS CHANGING THE LAST-MODIFIED TIMESTAMP, SO NEXT TIME AROUND IT IS ALSO MODIFIED
            # if mtime > ago:
            if path_to_key(path, self.m) not in self.data_store:  # DOES NOT HANDLE CHANGED FILES!!
                # TODO: HANDLE CHANGED FILES/CONSISTENCY AMONG REPLICAS
                self.log(f"Found new file {path}... total {len(self.data_store)} files", 1)
                # if put is successful, but key is not in our store, it must belong to somebody else..
                if self.put(get_base_path(path), fget(path)) and (path_to_key(path, self.m) not in self.data_store):
                    self.move_to_cache([path], copy=False)
                

    # return dict of path,contents to successor containing files it is responsible for.
    def get_files_for_succ(self, pred_id) -> dict[str,str]:
        keys = []
        if (not self.can_reach_id(pred_id)):
            self.log(f"get_files_for_succ couldn't reach {pred_id}...", 2)
            return {}
        
        for key,path in self.data_store.items():
            self.log(f"Checking path {path}...", 3)
            # if the file is not this node's problem...
            # we can't just check if the file belongs to the successor, because it may very well not.
            # it may belong to our predecessor, even, so we need to move it, even if it is not for the successor.
            # they'll get passed around to the right place eventually.
            if not is_file_my_problem(key,self.node_id,pred_id) and key not in self.replicas:
                keys.append(key)

        files:dict[str,str] = self.load_local_files_batch(keys)
        if len(files):
            self.log(f"Got files {list(files.keys())} for ID {self.successor()}", 3)
        
        return files
    

    def remove_primary(self, path:str) -> bool:
        key = hashing.get_key_id(path, self.m)

        if key in self.get_primary_keys():
            for n in self.nodes_with_replicas:
                if self.can_reach_id(n):
                    try:
                        self.id_to_chordnode_map[n].proxy.remove_replica_files([path])
                        self.log(f"Removed replica of '{path}' from node {n}...", 2)
                    except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                        self.log(f"Error while removing replica: {e}", 0)
            self.move_to_cache([path], copy=False)
            self.log(f"Removed file '{path}'", 1)
            return True
        return False


    def remove(self, path:str) -> bool:
        key = hashing.get_key_id(path, self.m)

        succ = self.find_successor(key)
        succ_id = hashing.get_node_id(succ.ip, succ.port, self.m)
        self.log(f"Got successor to remove from == {succ_id}", 1)
        self.add_node_to_map(SockAddr(succ.ip, succ.port))

        # Case 1 — this node is the primary
        if succ_id == self.node_id:
            return self.remove_primary(path)
            # return self.get_from_local(key_id, update_cache=True)
        else:
            # Case 2 — attempt to read from successor node
            try:
                return self.id_to_chordnode_map[succ_id].proxy.remove_primary(path) # type: ignore
            except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                self.log(f"Primary node {succ_id} unreachable: {e}", 1)
                return False




    # ========== cache management ========== #

    # save files from local into cache. this is used moreso for fault-tolerance than performance
    def move_to_cache(self, files:list[str], copy:bool=True) -> None:
        for f in files:
            f = get_base_path(f)
            f = f"{self.data_dir}/{f}"  # we don't know if this is included or not cause my code kinda stinks rn
            key = path_to_key(f, self.m)

            if (not os.path.isdir(f)):
                if (os.path.isfile(f)):
                    self.cache[get_base_path(f)] = fget(f)
                    if not copy:
                        os.remove(f)
                with self.lock:
                    if key in self.data_store and not copy: 
                        del self.data_store[key]
                        # we actually don't need to remove the key from self.replicas, because it isn't used
                        # to determine if files exist, it is just a list of files that aren't ours.
                        # if we fetch from cache later, it'll be hard otherwise to tell if a file used to
                        # be a replica. so we just leave the self.replicas list unchanged.

    # put given filename(s) from cache back into data_store, and remove from cache.
    # will recreate actual file in directory if needed. if the file belongs to somebody
    # else, it'll get whisked away soon after this, and land back in our cache again.
    def fetch_from_cache(self, files:list[str], overwrite_existing:bool=False) -> None:
        self.sync_data_store()  # check for any new files, since we use data_store as point of reference
        for f in files:
            f = get_base_path(f)
            key = path_to_key(f, self.m)
            local_path = f"{self.data_dir}/{f}"

            if (f in self.cache):
                # TODO: timestamps? take newest?
                if (not overwrite_existing and key in self.data_store):
                    self.log(f"Target file in cache was already in data_store, dropping cache entry...", 1)
                else:
                    fput(local_path, self.cache[f])  # puts file into data_dir again
                    with self.lock:
                        self.data_store[key] = local_path
                    self.log(f"Moved path {f} back to data_store, dropping cache entry...", 1)
                del self.cache[f]  # either way, the file is back in data_dir now, and to maintain a small-ish cache, we are not keeping it around.
            else:
                self.log(f"Couldn't fetch path {f}, it is no longer in the cache {'(but it is in data_store)' if f in self.data_store.values() else ''}...", 0)

    # ========== chord_base overrides ========== #

    # add logic to pull files from predecessor and push to successor
    def stabilize(self) -> None:
        super().stabilize()
        self.sync_data_store()

        # push files/keys to successor
        if (self.check_alive_else_rm(self.successor())):
            self.log(f"Trying to push files...",3)
            files_to_move = self.get_files_for_succ(self.predecessor())
            if len (files_to_move):
                self.log(f"Got {len(files_to_move.keys())} files for {self.successor()}, pushing...", 1)

                # move files out of local into cache
                self.move_to_cache(list(files_to_move.keys()), copy=False)
                try:
                    failed_paths:list[str] = self.id_to_chordnode_map[self.successor()].proxy.absorb_predecessor_files(files_to_move, True) # type: ignore
                except Exception as e:  # on error, return all keys from cache
                    self.log(f"couldn't move files to successor: {e}", 0)
                    failed_paths:list[str] = list(files_to_move.keys())
                self.fetch_from_cache(failed_paths)  # return files that couldn't be transferred back into local storage

        # if a node isn't on our successor list anymore, we can drop their replicas
        if self.r > 0:
            self.log(f"Nodes with replicas: {self.nodes_with_replicas}", 1)
            # works in theory. RPC seems to bug out a little tho
            remove_nodes = [n for n in self.nodes_with_replicas if n not in self.successor_list and self.can_reach_id(n)]

            primary_keys = self.get_primary_keys()
            primary_files = self.load_local_files_batch(primary_keys)
            ts = self.bump_lamport()  # FIXME

            if len(primary_keys):
                self.log(f"Removing replicas from {remove_nodes}", 1)
                for n in remove_nodes:
                    try:
                        self.id_to_chordnode_map[n].proxy.remove_replica_files(list(primary_files.keys()))
                        self.nodes_with_replicas.remove(n)
                    except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                        self.log(f"Connection error when trying to remove replicas: {e}", 0)
                        self.rm(n)
                    except Exception as e:
                        self.log(f"Error when trying to remove replicas: {e}", 0)
                
                # add_nodes = [n for n in self.successor_list if n not in self.nodes_with_replicas and self.can_reach_id(n)]

                # self.log(f"Adding replicas to {add_nodes}", 1)
                for n in [x for x in self.successor_list]:
                    try:
                        # this code is genuinely revolting
                        has_keys:list = self.id_to_chordnode_map[n].proxy.has_keys(primary_keys)  #type: ignore
                        needs_keys:list = [k for k in primary_keys if k not in has_keys]
                        needs_paths:list = [get_base_path(path) for key,path in self.data_store.items() if key in needs_keys]
                        files_to_replicate = {p:c for p,c in primary_files.items() if p in needs_paths}

                        self.log(f"To replicate to {n}: {needs_paths}", 1)
                        if len(needs_paths):
                            self.id_to_chordnode_map[n].proxy.absorb_replica_files(files_to_replicate, ts, self.node_id)
                            self.nodes_with_replicas.add(n)
                    except SIX_HORSEMEN_OF_CONN_ERRORS as e:
                        self.log(f"Connection error when trying to add replicas: {e}", 0)
                        self.rm(n)
                    except Exception as e:
                        self.log(f"Error when trying to add replicas: {e}", 0)


    def leave(self):
        self.log(f"Starting leave...", 2)
        self.active = False
        
        # delete replicas
        replica_paths:list = [p for k,p in self.data_store.items() if k in self.replicas]
        # self.log(f"Got replicas during leave...", 0)
        self.move_to_cache(replica_paths, copy=False)
        # self.log(f"Moved to cache during leave...", 0)
        if (self.can_reach_id(self.successor())):
            # hand all files over to successor
            # self.sync_data_store()
            keys = [k for k in self.data_store.keys() if k not in self.replicas]  # push only the files we own... owners of other files will manage their own replicas
            files_to_move = self.load_local_files_batch(keys)

            if len(files_to_move):
                self.log(f"Leaving, pushing {len(files_to_move)} files to successor {self.successor()}...",0)

                self.move_to_cache(list(files_to_move.keys()), copy=False)
                # self.log(f"Trying to proxy during leave...", 0)
                try:
                    # we prevent the files from being moved off of the successor (i.e., use put_primary, not put) 
                    # because otherwise the files will just end up back with us
                    failed_paths:list[str] = self.id_to_chordnode_map[self.successor()].proxy.absorb_predecessor_files(files_to_move, False) # type: ignore
                except Exception as e:  # on connection error, return all keys from cache
                    self.log(f"Got exception {e} when trying to move files to successor",0)
                    failed_paths:list[str] = list(files_to_move.keys())
                self.fetch_from_cache(failed_paths)  # keep files that we couldn't transfer in local
                self.log(f"Kept {len(failed_paths)} files in local.", 0)

        # self.log(f"Finished DHT leave...", 0)
        super().leave()
            
    # ========== DHT helpers and convenience ========== #

    # put all files from cache back into local (no overwrite)
    def restore(self) -> None:
        self.fetch_from_cache(list(self.cache.keys()), overwrite_existing=False)


    def print_data_store(self) -> str:
        s = ""
        for key,path in self.data_store.items():
            s += f"{key}: {path}" + (" (replica)" if key in self.replicas else "") + "\n"
        s += f"Cache size = {len(self.cache)}\n"
        return s
    
    # RPC methods for test compatibility
    def put_file(self, key: str, data: str) -> bool:
        """RPC method to store a file (compatibility with test_correctness.py)"""
        return self.put(key, data)
    
    def list_files(self) -> list:
        """RPC method to list files (compatibility with test_correctness.py)"""
        files = []
        for key_id, path in self.data_store.items():
            # Extract key from path
            base_path = get_base_path(path)
            files.append({
                'key': base_path,
                'key_id': key_id,
                'is_replica': key_id in self.replicas,
                'timestamp': 0  # DHTNode doesn't track timestamps
            })
        return files
    
    def validate_finger_table(self) -> bool:
        """Validate finger table entries"""
        for i in range(1, self.m + 1):
            finger_id = self.finger_table.get(i, -1)
            if finger_id >= 0 and not self.can_reach_id(finger_id):
                return False
        return True