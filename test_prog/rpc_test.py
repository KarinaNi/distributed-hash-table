import socket
import os
import sys
from hashlib import sha1
import argparse
import selectors
import types
import termios
import tty
from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
from xmlrpc.server import SimpleXMLRPCRequestHandler as rpc_rqh
import xmlrpc.client as rpc_cli
import threading
import requests

BUF_SIZE = 65536

# id_to_conn_map:dict = {}
my_rpc_addr=[None, None]
rpc_map:dict = {}

def get_m_bit_hash(s:str, m:int):
  sha1_hash = sha1(b'0', usedforsecurity=False)
  sha1_hash.update(s.encode('UTF-8'))
  sha1_out = str(int(sha1_hash.hexdigest(), 16))  # digest to hex str, convert to dec int, convert back to str

  return sha1_out[:m]

def get_m_bit_sock_addr_hash(ip:str, port:int, m:int) -> int:
  return int(get_m_bit_hash(f"{ip}:{port}", m))


def is_valid_uri(uri:str) -> bool:
  print(f"Checking URI {uri}...")
  try:
    requests.head(uri)  # this will return an error because HEAD is not a supported method, but that's OK!
    return True#(get.status_code == 200)
  except requests.exceptions.RequestException as e:
    print(f"{uri} was not reachable...")
    return False


def add_rpc_entry(ip, port, m) -> int:
  global rpc_map

  new_id = get_m_bit_sock_addr_hash(ip, port, m)

  if (new_id not in rpc_map):
    uri = f"http://{ip}:{port}"
    
    if (is_valid_uri(uri)):
      new_proxy = rpc_cli.ServerProxy(uri, verbose=True)
      print(f"New proxy for URI = '{uri}' with ID = [{new_id}]")
      rpc_map[int(new_id)] = [new_proxy, (ip, port)]  # add proxy and address+port pair to map
      return int(new_id)
      
    else:
      print(f"URI '{uri}' is not valid...")
      return -1
  else:
    print(f"Tried to add RPC entry, but ID {new_id} already exists!")
    return int(new_id)


def handle_join(rpc_serv_ip:str, rpc_serv_port:int, m) -> None:
  new_id = add_rpc_entry(rpc_serv_ip, rpc_serv_port, m)
  if (new_id >= 0):
    print(f"Transferring my own RPC address = '{my_rpc_addr}'")
    global rpc_map
    rpc_map[new_id][0].add_rpc_tgt(my_rpc_addr[0], my_rpc_addr[1])
  else:
    print(f"Join failed...")

def handle_rpc_call(chord_id:int, n1, n2) -> None:
  if (chord_id in rpc_map):
    rpc = rpc_map[chord_id][0]
    if (rpc):
      res = rpc.add(n1,n2)
      print(f"RPC ADD = {res}")
  else:
    print(f"RPC failed: ID not in network")


def handle_close(chord_id:str, sel) -> None:
  if (chord_id in rpc_map):
    print(f"Removing ID = {chord_id} from network")
    del rpc_map[chord_id]

# collect input from stdin and process once newline is encountered
def handle_stdin(key, mask, sel, m) -> None:
  def parse_stdin_cmd(s:str) -> str:
    if not s:
      return "no string provided"
    cmd = s.split(' ')
    action = cmd[0].lower()

    if (action == "close"):
      if len(cmd) != 2:
        return "malformed command: expected 'close [ID]'"
      handle_close(cmd[1], sel)
      return ""
    elif (action == "join"):
      if len(cmd) != 2:
        return "malformed command: expected 'join [PORT]'"
      handle_join("127.0.0.1", int(cmd[1]), m)
      return ""
    elif (action == "add"):
      if len(cmd) != 4:
        return "malformed command: expected 'add [ID] [N1] [N2]'"
      handle_rpc_call(int(cmd[1]), int(cmd[2]), int(cmd[3]))
      return ""
    else: return f"didn't recognize action {cmd[0]}"

  if (mask & selectors.EVENT_READ):
    c = key.fileobj.read(1)
    if (c == '\n'):
      print(f"Got input = {key.data.msg}")
      res = parse_stdin_cmd(key.data.msg)
      if res: print(f"ERROR: {res}")
      key.data.msg = ""
    else:
      key.data.msg += c


  # Restrict to a particular path.
class RequestHandler(rpc_rqh):
    rpc_paths = ('/RPC2',)

def serve_rpc_stuff(ip, port, server, m) -> None:
  print(f"Starting RPC server at {ip}:{port}....")
  # Create server
  server.register_introspection_functions()

  # Register a function under a different name
  def adder_function(x, y):
      print(f"Add request!!")
      return x + y
  server.register_function(adder_function, 'add')

  def add_rpc_tgt(ip, port):
    print(f"Got remote request to add RPC entry {ip}:{port} to my finger table")
    add_rpc_entry(ip, port, m)

  server.register_function(add_rpc_tgt, 'add_rpc_tgt')

  # Register an instance; all the methods of the instance are
  # published as XML-RPC methods (in this case, just 'mul').
  class MyFuncs:
      def mul(self, x, y):
          return x * y

  server.register_instance(MyFuncs())

  # Run the server's main loop
  server.serve_forever()



def main() -> int:
  # settings to collect input from stdin with cbreak mode #
  stdin = sys.stdin.fileno()
  tty.setcbreak(stdin)
  old = termios.tcgetattr(stdin)
  old[3] = old[3] | termios.ECHO
  termios.tcsetattr(stdin, termios.TCSADRAIN, old)
  # ----------------------------------------------------- #

  # argument parsing #
  parser = argparse.ArgumentParser();

  parser.add_argument("-m", type=int, help="number of bits in the identifier", default=5)
  parser.add_argument("--ip", type=str, help="IPv4 address to use", default="127.0.0.1")
  parser.add_argument("--port", type=int, help="port number to use", default=8080)

  args = parser.parse_args()
  print(f"ARGS:\n{args}\n")
  global my_rpc_addr
  my_rpc_addr[0]=args.ip
  my_rpc_addr[1]=args.port
  print(f"RPC ARGS: {my_rpc_addr}")
  # ---------------- #

  sha1_out = get_m_bit_sock_addr_hash(args.ip, args.port, args.m)
  print(f"Hash output (trunc to {args.m} bits): {sha1_out}")

  sel = selectors.DefaultSelector()
 
  # # create listening socket #
  # sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  # sock.bind((args.ip, args.port))
  # sock.setblocking(False)
  # sock.listen()
  # sel.register(sock, selectors.EVENT_READ, data=None)  # listen for read events only on this socket using select()
  # # ---------------------- #
  
  sel.register(fileobj=sys.stdin, events=selectors.EVENT_READ, data=types.SimpleNamespace(msg=""))
  
  server = rpc_serv((args.ip, args.port), requestHandler=RequestHandler, bind_and_activate=True, allow_none=True)
  rpc_thread = threading.Thread(target=serve_rpc_stuff, args=[args.ip, args.port, server, args.m])
  rpc_thread.start()

  try: 
    while True:
      events  = sel.select(timeout=None)

      for key, mask in events:
        # if key.fileobj == sock:  # if the key.data is none, we just registered it, so we still need to accept it
        #   handle_accept(key.fileobj, sel, args.m)  # fileobj is the socket
        if key.fileobj == sys.stdin:
          handle_stdin(key, mask, sel, args.m)
        # else:
        #   handle_event(key, mask, sel)  # mask indicates the event(s) that were raised

  except KeyboardInterrupt:
    print(f"Keyboard interrupt...")
  finally:
    sel.close()
    server.shutdown()
    rpc_thread.join()

  return 0

if __name__ == '__main__':
  main()





