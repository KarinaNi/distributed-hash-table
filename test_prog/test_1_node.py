#!/usr/bin/env python3
import xmlrpc.client as rpc_cli

URL = "http://127.0.0.1:9000"

def main():
    print("Testing single node on port 9000...")
    try:
        proxy = rpc_cli.ServerProxy(URL, verbose=False)
        info = proxy.rpc_ping()
        print("Success! rpc_ping returned:", info)
    except Exception as e:
        print("Failed:", e)

if __name__ == "__main__":
    main()
