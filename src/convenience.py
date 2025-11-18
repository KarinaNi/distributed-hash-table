from xmlrpc.client import ServerProxy
from os import path as os_path
from typing import Optional as optional
import hashing

# major change: ChordNode_Entry should only be used within one's
# id_to_chordnode_map. there is no reason to be passing around proxies.
# nodes always create their own proxy in add_node_to_map. Pass aroung SockAddr
# instead.
class SockAddr:
  def __init__(self, ip:str, port:int):
      self.ip:str = ip
      self.port:int = port

  def get(self) -> tuple[str,int]:
    return self.ip, self.port
  def get_dict(self) -> dict:
     return {'ip': self.ip, 'port': self.port}

def SockAddr_from_dict(d:dict) -> SockAddr:
   return SockAddr(d['ip'], d['port'])

class ChordNode_Entry:
  def __init__(self, ip:str, port:int, proxy:ServerProxy):
    self.addr = SockAddr(ip, port)
    self.proxy:ServerProxy = proxy
      
  def get_addr(self) -> tuple[str,int]:
    return self.addr.get()
  def get_dict(self) -> dict:
    return {'ip': self.addr.ip, 'port': self.addr.port, 'proxy': self.proxy}
  

# Helper function for circular ID space comparison
def is_in_range(key:int, start:int, end:int, include_end:bool=False, include_start:bool=False) -> bool:
    """Check if key is in (start, end) in circular ID space"""
    if key == end: 
       # if start == key == end
       if key == start: return include_start or include_end
       # if start != key == end
       return include_end
    # if start == key != end
    if key == start: return include_start

    if start < end:
        return start < key < end
    else:  # wrap around
        return key > start or key < end

# this is a function in case we decide to do anything fancier
def convert_non_chord_path(path:str) -> str:
   return os_path.basename(path)

def get_base_path(path:str) -> str:
  token = "CHORD_ROOT"
  idx = path.find(token)
  if (idx==-1):
    return path  # assume it's already stripped
  
  to_cut = idx + len(token)
  path = path[to_cut:]
  while (path and path[0] == '/'):
    path = path[1:]  # cut off leading slashes
  return path

# in other words, it is a replica, or is it ours?
def is_file_my_problem(key,node_id,pred_id) -> bool:
   if (pred_id == -1): return True
   return is_in_range(key,pred_id,node_id,include_start=False,include_end=True)
   

# get file contents from a filename
def fget(f:str, allow_invalid_path:bool=True) -> str:
  if not os_path.isfile(f):
    if not allow_invalid_path:
       raise FileNotFoundError(f"Path '{f}' could not be found..")
    return ""
  with open(f, 'r') as file:
    c = file.read()
  return c

# put contents into a file (given a filename)
# we allow c to be none for convenience sake.
# return indicates whether file was accessed.
def fput(f:str, c:optional[str], append:bool=False) -> bool:
  if c is None:
    return False
  with open(f, ('a' if append else 'w')) as file:
    file.write(c)
  return True


# take path from data_store (i.e., not just any random path) and
# get key from it
def path_to_key(path:str, m:int) -> int:
   return hashing.get_key_id(get_base_path(path), m)