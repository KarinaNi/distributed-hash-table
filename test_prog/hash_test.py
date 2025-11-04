import socket
import os
import sys
from hashlib import sha1
import argparse
import ipaddress
import asyncio
import selectors
import types
import termios
import tty
import errno

BUF_SIZE = 65536

id_to_sock_map:dict = {}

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
  events = selectors.EVENT_READ | selectors.EVENT_WRITE
  sel.register(conn, events, data=data)  # listen for read and write events, make the data above accessible on such events
  
  if (new_id in id_to_sock_map):  # ID should not already be in map
    print(f"WARN: ID {new_id} was already in id_to_sock_map, with socket = {id_to_sock_map[new_id]}?")
    return -1
  else:
    print(f"Adding ID = {new_id} into network")
    id_to_sock_map[new_id] = conn
    return int(new_id)
  

def handle_connect(server_ip:str, server_port:int, sel, m:int) -> None:
  sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  sock.settimeout(5)
  addr = (server_ip,server_port)
  new_id = get_m_bit_sock_addr_hash(server_ip, server_port, m)

  if (new_id not in id_to_sock_map):
    print(f"Attempting connect...")
    if (sock.connect_ex(addr)):
      print(f"Connection failed.")
      return
    else:
      add_new_conn(sock, addr, sel, m)


def handle_accept(sock, sel, m:int) -> None:
  conn, addr = sock.accept()
  add_new_conn(conn, addr, sel, m)


def handle_close(chord_id:str, sel) -> None:
  if (chord_id in id_to_sock_map):
    print(f"Removing ID = {chord_id} from network")
    sock = id_to_sock_map[chord_id]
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
      data.out_bytes += recv_data
      print(f"RX'ed data = {recv_data}")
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
      id_to_sock_map[chord_id].send(tx_msg.encode('UTF-8'))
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
  
  try: 
    while True:
      events  = sel.select(timeout=None)

      for key, mask in events:
        if key.data is None:  # if the key.data is none, we just registered it, so we still need to accept it
          handle_accept(key.fileobj, sel, args.m)  # fileobj is the socket
        elif key.fileobj == sys.stdin:
          handle_stdin(key, mask, sel, args.m)
        else:
          handle_event(key, mask, sel)  # mask indicates the event(s) that were raised

  except KeyboardInterrupt:
    print(f"Keyboard interrupt...")
  finally:
    sel.close()

  return 0

if __name__ == '__main__':
  main()





