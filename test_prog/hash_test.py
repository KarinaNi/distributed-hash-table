import socket
import os
import sys
from hashlib import sha1
import argparse
import ipaddress

m = 5


def main() -> int:
  print(f"Hi!")

  parser = argparse.ArgumentParser();

  parser.add_argument("-m", type=int, help="number of bits in the identifier", default=5)
  parser.add_argument("--ip_addr", help="IPv4 address to use", dest="ip_addr_str", default="10.1.1.1")
  parser.add_argument("--port", help="port number to use", default=8080)

  args = parser.parse_args()

  ip = ipaddress.ip_address(args.ip_addr_str)
  socket_address = f"{ip}:{args.port}"
  socket_address_b = socket_address.encode('UTF-8')

  print(f"Socket address: {socket_address}")

  sha1_hash = sha1(b'0', usedforsecurity=False)
  sha1_hash.update(socket_address_b)
  sha1_out = str(int(sha1_hash.hexdigest(), 16))  # digest to hex str, convert to dec int, convert back to str 

  print(f"Hash output (trunc to {args.m} bits): {sha1_out[:args.m]}")

  return 0

if __name__ == '__main__':
  main()





