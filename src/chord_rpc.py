from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
from xmlrpc.server import SimpleXMLRPCRequestHandler as rpc_rqh
import xmlrpc.client as rpc_cli
import requests
from typing import Optional as optional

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


def get_uri_proxy(ip, port) -> tuple[optional[rpc_cli.ServerProxy], str]:
    uri = f"http://{ip}:{port}"
    
    if (is_valid_uri(uri)):
<<<<<<< HEAD
        new_proxy = rpc_cli.ServerProxy(uri, verbose=False)  # Changed from True to False
=======
        new_proxy = rpc_cli.ServerProxy(uri, verbose=True)
>>>>>>> upstream/main
        return new_proxy, uri
        
    else:
        return None, uri


