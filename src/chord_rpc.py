from xmlrpc.server import SimpleXMLRPCServer as rpc_serv
from xmlrpc.server import SimpleXMLRPCRequestHandler as rpc_rqh
import xmlrpc.client as rpc_cli
from typing import Optional as optional

class RequestHandler(rpc_rqh):
    rpc_paths = ('/RPC2',)


def get_uri_proxy(ip, port) -> tuple[optional[rpc_cli.ServerProxy], str]:
    """Create an XML-RPC proxy to a remote node. No URI validation; connection errors caught during RPC calls."""
    uri = f"http://{ip}:{port}"
    try:
        new_proxy = rpc_cli.ServerProxy(uri, verbose=False)
        return new_proxy, uri
    except Exception as e:
        return None, uri


