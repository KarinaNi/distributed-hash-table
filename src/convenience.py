from xmlrpc.client import ServerProxy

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
def is_in_range(key:int, start:int, end:int, include_end:bool=False) -> bool:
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


def get_path_with_no_data_dir(path:str) -> str:
   token = "CHORD_ROOT/"
   idx = path.find(token)
   if (idx==-1):
      return path  # assume it's already stripped
   
   to_cut = idx + len(token)
   return path[to_cut:]