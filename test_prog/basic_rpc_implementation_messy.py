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

BUF_SIZE = 65536

id_to_sock_map:dict = {}
my_rpc_addr=[None, None]

def get_m_bit_sock_addr_hash(ip:str, port:int, m:int):
  return get_m_bit_hash(f"{ip}:{port}", m)

def get_m_bit_hash(s:str, m:int):
  sha1_hash = sha1(b'0', usedforsecurity=False)
  sha1_hash.update(s.encode('UTF-8'))
  sha1_out = str(int(sha1_hash.hexdigest(), 16))  # digest to hex str, convert to dec int, convert back to str

  return sha1_out[:m]

def add_new_conn(conn, addr, sel, m:int) -> int:
  conn.setblocking(False)
  new_id = get_m_bit_sock_addr_hash(addr[0], addr[1], m)  # addr is pair with ip address as first element, port as second element
  data = types.SimpleNamespace(addr=addr, in_bytes=b"", out_bytes=b"", chord_id=new_id)
  events = selectors.EVENT_READ
  sel.register(conn, events, data=data)  # listen for read and write events, make the data above accessible on such events
  
  if (new_id in id_to_sock_map):  # ID should not already be in map
    print(f"WARN: ID {new_id} was already in id_to_sock_map, with socket = {id_to_sock_map[new_id][0]}?")
    return -1
  else:
    print(f"Adding ID = {new_id} into network")
    id_to_sock_map[new_id] = [conn, None]  # socket, RPC
    return int(new_id)
  

def advertise_rpc(sock) -> None:
  print(f"Advertising RPC = {my_rpc_addr}")
  adv_rpc = f"RPC_ADDR={my_rpc_addr[0]}:{my_rpc_addr[1]}"
  sock.send(adv_rpc.encode('UTF-8'))

def add_rpc(addr, chord_id) -> None:
  a = addr.split(":")
  assert(len(a) == 2)
  ip = a[0]
  port = a[1]
  if (chord_id in id_to_sock_map and not id_to_sock_map[chord_id][1]):
    new_proxy = rpc_cli.ServerProxy(f"http://{ip}:{port}")
    print(f"New proxy = {new_proxy}")
    id_to_sock_map[chord_id][1] = new_proxy
  else:
    print(f"Couldn't find ID to add RPC...")


def handle_connect(server_ip:str, server_port:int, sel, m:int) -> None:
  sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  sock.settimeout(5)
  addr = (server_ip,server_port)
  new_id = get_m_bit_sock_addr_hash(server_ip, server_port, m)

  if (new_id not in id_to_sock_map):
    print(f"Attempting connect to {addr}...")
    if (sock.connect_ex(addr)):
      print(f"Connection failed.")
      return
    else:
      add_new_conn(sock, addr, sel, m)
      advertise_rpc(sock)


def handle_accept(sock, sel, m:int) -> None:
  conn, addr = sock.accept()
  print(f"Accepted connection from {addr}")
  conn.settimeout(5)
  add_new_conn(conn, addr, sel, m)
  advertise_rpc(conn)


def handle_rpc_call(chord_id:str, n1, n2) -> None:
  if (chord_id in id_to_sock_map):
    rpc = id_to_sock_map[chord_id][1]
    if (rpc):
      res = rpc.add(n1,n2)
      print(f"RPC ADD = {res}")
  else:
    print(f"RPC failed: ID not in network")


def handle_close(chord_id:str, sel) -> None:
  if (chord_id in id_to_sock_map):
    print(f"Removing ID = {chord_id} from network")
    sock = id_to_sock_map[chord_id][0]
    rpc = id_to_sock_map[chord_id][1]
    if (rpc):
      rpc.close()
    sel.unregister(sock)
    sock.close() 
    del id_to_sock_map[chord_id]


def handle_event(key, mask, sel) -> None:
  sock = key.fileobj
  data = key.data

  if mask & selectors.EVENT_READ:  # event: buffer is full(er), handle new data
    try:
      recv_data = sock.recv(BUF_SIZE)
    except ConnectionResetError:
      recv_data = ""
    if recv_data:
      print(f"RX'ed data = {recv_data}")
      a = recv_data.decode('UTF-8').split('=')
      if (a[0]=="RPC_ADDR"):
        add_rpc(a[1], data.chord_id)
    else:
      print(f"Connection with {data.addr} closed.")
      handle_close(data.chord_id, sel)

  #if mask & selectors.EVENT_WRITE:  # event: buffer is empty(er), fill with new data
    #print(f"write callback")
    # if data.out_bytes:
    #   print(f"Echoing data = '{data.out_bytes}' to {data.addr}")
    #   sent = sock.send(data.out_bytes)
    #   data.out_bytes = data.out_bytes[sent:]  # remove no. of sent bytes from the buffer

# collect input from stdin and process once newline is encountered
def handle_stdin(key, mask, sel, m) -> None:
  def parse_stdin_cmd(s:str) -> str:
    if not s:
      return "no string provided"
    cmd = s.split(' ')
    action = cmd[0].lower()

    if (action == "send"):
      if len(cmd) < 3:
        return "malformed command: expected 'send [ID] [MSG]'"
      chord_id = cmd[1]
      tx_msg = ' '.join(cmd[2:])

      print(f"TX message = {tx_msg}")

      if chord_id not in id_to_sock_map:
        return "Requested ID not in network"
      id_to_sock_map[chord_id][0].send(tx_msg.encode('UTF-8'))
      return ""
    elif (action == "close"):
      if len(cmd) != 2:
        return "malformed command: expected 'close [ID]'"
      handle_close(cmd[1], sel)
      return ""
    elif (action == "conn"):
      if len(cmd) != 3:
        return "malformed command: expected 'conn [IP] [PORT]'"
      handle_connect(cmd[1], int(cmd[2]), sel, m)
      return ""
    elif (action == "add"):
      if len(cmd) != 4:
        return "malformed command: expected 'add [ID] [N1] [N2]'"
      handle_rpc_call(cmd[1], int(cmd[2]), int(cmd[3]))
      return ""
    else: return f"didn't recognize action {cmd[0]}"

  if (mask & selectors.EVENT_READ):
    c = key.fileobj.read(1)
    if (c == '\n'):
      print(f"Got {key.data.msg}")
      res = parse_stdin_cmd(key.data.msg)
      if res: print(f"ERROR: {res}")
      key.data.msg = ""
    else:
      key.data.msg += c


  # Restrict to a particular path.
class RequestHandler(rpc_rqh):
    rpc_paths = ('/RPC2',)

def serve_rpc_stuff(ip, port, server) -> None:
  print(f"Starting RPC server at {ip}:{port+1000}....")
  # Create server
  server.register_introspection_functions()

  # Register a function under a different name
  def adder_function(x, y):
      print(f"Add request!!")
      return x + y
  server.register_function(adder_function, 'add')

  # Register an instance; all the methods of the instance are
  # published as XML-RPC methods (in this case, just 'mul').
  class MyFuncs:
      def mul(self, x, y):
          return x * y

  server.register_instance(MyFuncs())

  # Run the server's main loop
  server.serve_forever()


###
# this is a test program which allows very simple socket communication between nodes
# using hashed IP/port pairs. uses command line inputs as actions. IP address 127.0.0.1 is recommended.
# actions are conn, send, and close. open up two sessions and try the following:
#
# Session 1 (127.0.0.1:8080)                    Session 2 (127.0.0.1:8081)
#                                               conn 127.0.0.1 8080
# TERM:Adding ID = 56 into network              TERM:Adding ID = 10 into network
# send 56 good morning from node 10!
#                                               TERM:RX'ed data: b'good morning from node 10!'
#                                               close 10
# TERM:Removing ID = 56 from network            TERM:Removing ID = 10 from network
###
def main() -> int:
  print(f"Hi!")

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
  my_rpc_addr[0]=args.ip
  my_rpc_addr[1]=args.port+1000
  print(f"RPC ARGS: {my_rpc_addr}")
  # ---------------- #

  sha1_out = get_m_bit_sock_addr_hash(args.ip, args.port, args.m)
  print(f"Hash output (trunc to {args.m} bits): {sha1_out}")

  sel = selectors.DefaultSelector()
 
  # create listening socket #
  sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  sock.bind((args.ip, args.port))
  sock.setblocking(False)
  sock.listen()
  sel.register(sock, selectors.EVENT_READ, data=None)  # listen for read events only on this socket using select()
  # ---------------------- #
  
  sel.register(fileobj=sys.stdin, events=selectors.EVENT_READ, data=types.SimpleNamespace(msg=""))
  
  server = rpc_serv((args.ip, args.port+1000), requestHandler=RequestHandler)
  rpc_thread = threading.Thread(target=serve_rpc_stuff, args=[args.ip, args.port, server])
  rpc_thread.start()

  try: 
    while True:
      events  = sel.select(timeout=None)

      for key, mask in events:
        if key.fileobj == sock:  # if the key.data is none, we just registered it, so we still need to accept it
          handle_accept(key.fileobj, sel, args.m)  # fileobj is the socket
        elif key.fileobj == sys.stdin:
          handle_stdin(key, mask, sel, args.m)
        else:
          handle_event(key, mask, sel)  # mask indicates the event(s) that were raised

  except KeyboardInterrupt:
    print(f"Keyboard interrupt...")
  finally:
    sel.close()
    server.shutdown()
    rpc_thread.join()

  return 0

if __name__ == '__main__':
  main()





