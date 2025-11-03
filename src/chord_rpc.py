from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
from xmlrpc.server import SimpleXMLRPCRequestHandler as rpc_rqh
import xmlrpc.client as rpc_cli
import requests
from typing import Optional as optional
from xmlrpc.client import ServerProxy


class RequestHandler(rpc_rqh):
    rpc_paths = ('/RPC2',)


def is_valid_uri(uri:str) -> bool:
  print(f"Checking URI {uri}...")
  try:
    requests.head(uri)  # this will return an error because HEAD is not a supported method, but that's OK!
    return True#(get.status_code == 200)
  except requests.exceptions.RequestException as e:
    print(f"{uri} was not reachable...")
    return False


# chord_rpc.py
import time
from xmlrpc.client import ServerProxy

def get_uri_proxy(ip: str, port: int, retries: int = 12, base_delay: float = 0.05):
    uri = f"http://{ip}:{port}/RPC2"
    last_err = None
    for attempt in range(retries):
        try:
            proxy = ServerProxy(uri, allow_none=True)
            proxy.system.listMethods()
            return proxy, uri
        except Exception as e:
            last_err = e
            time.sleep(base_delay * (attempt + 1))  # tiny backoff
    return None, uri




