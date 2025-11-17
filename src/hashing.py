from hashlib import sha1

def get_hash(s:str):
  sha1_hash = sha1(b'0', usedforsecurity=False)
  sha1_hash.update(s.encode('UTF-8'))
  sha1_out = str(int(sha1_hash.hexdigest(), 16))  # digest to hex str, convert to dec int, convert back to str

  return sha1_out

def get_node_id(ip:str, port:int, m:int) -> int:
  return (int(get_hash(f"{ip}:{port}")) % pow(2,m))

def get_key_id(key: str, m: int) -> int:
    """Return an m-bit hash for an application key."""
    if ("CHORD_ROOT" in key):
       print(f"Note! you should exclude the CHORD_ROOT and its prior directories from the hash to ensure a consistent outcome for all nodes.")
    return int(get_hash(key)) % pow(2,m)
