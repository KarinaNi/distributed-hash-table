#!/usr/bin/env python3
"""
Script for bulk testing a large, unwieldy number of nodes that are otherwise not practical to
simulate via separate terminal sessions.
"""

import sys
import os
import argparse
from threading import Thread, Lock
import time
import selectors
import termios
import tty
import types
from typing import Optional as optional

# Add src directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from convenience import *
from dht_node import DHTNode
import hashing

def print_status(node:DHTNode):
    """Print current node status"""
    print("\n" + "="*40)
    print(f"Node ID: {node.node_id}")
    print(f"Address: {node.addr.ip}:{node.addr.port}")
    print(f"Max ID: {node.max_id} (m={node.m})")
    print(f"Predecessor: {node.predecessor()}")
    print(f"Successor: {node.successor()}")
    print(f"Successor list: {node.successor_list}")
    print(f"\nFinger Table:")
    for i in range(0, node.m + 1):
        if i == 0:
            print(f"  [{i}] Predecessor: {node.finger_table.get(i, -1)}")
        else:
            print(f"  [{i}] Finger[{node.get_finger_id(i)}]: {node.finger_table.get(i, -1)}")
    print(f"\nKnown Nodes: {len(node.id_to_chordnode_map)}")
    for node_id, entry in node.id_to_chordnode_map.items():
        print(f"  ID {node_id}: {entry.addr.ip}:{entry.addr.port}")
    print(f"Files:")
    print(node.print_data_store())
    print("="*40 + "\n")


class ChordNodeRunner:
    def __init__(self, node, stabilization_interval=5):
        self.node:DHTNode = node
        self.stabilization_interval = stabilization_interval
        self.running = True
        self.stabilization_thread = None
        
    def start_stabilization(self):
        """Start periodic stabilization and finger table updates"""
        def stabilize_loop():
            while self.running:
                time.sleep(self.stabilization_interval)
                if self.running and self.node.active:
                    try:
                        self.node.full_stabilize()
                        if self.node.verbose >= 2:
                            print_status(self.node)
                    except Exception as e:
                        print(f"[Stabilization Error] {e}")
        
        self.stabilization_thread = Thread(target=stabilize_loop, daemon=True)
        self.stabilization_thread.start()
        print(f"Started periodic stabilization (every {self.stabilization_interval}s)")
    
    def stop(self):
        """Stop stabilization and close node"""
        self.running = False
        if self.stabilization_thread:
            self.stabilization_thread.join(timeout=self.stabilization_interval*2)
        self.node.close()


def parse_command(cmd_str:str, node_runners:dict[int,ChordNodeRunner], args):
    """Parse and execute command"""
    cmd = cmd_str.strip().split()
    nodes:list[DHTNode] = []

    # prior to most commands, you should specify one or more targets (port numbers)
    # for which the action should be performed on
    # TODO: multithread?
    targets:list[str] = []

    while len(cmd) and cmd[0][0] == '@':  # syntax: @8080 @8081 status
        target_str = cmd[0][1:]
        targets.append(target_str)
        cmd.pop(0)

    if not len(cmd):
            return
    action = cmd[0].lower()
    print()

    # wildcard ability to target all nodes on the network
    # in case of exit, we shut down all nodes
    if "*" in targets or action == "exit":
        for runner in node_runners.values():
                nodes.append(runner.node)
    # list of zero or more ports
    else:
        for target_str in targets:
            target:int = int(target_str)
        
            if target in node_runners:
                nodes.append(node_runners[target].node)
            elif args.verbose:
                print(f"Skipping node {target} because it is not in the network")
        
    

    if action == "help" or action == "h":
        print("\nAvailable Commands:")
        print("  status, s          - Show node status")
        print("  add <port>         - Add a new node to the network")
        print("  stabilize, stab    - Run stabilization manually")
        print("  find               - Find successor for given ID")
        print("  get                - Find file and display its contents, if it exists")
        print("  put                - Add an existing file to the chord filesystem")
        # TODO: create new file (as done in Shreya's main.py)
        print("  close, leave       - Shutdown node")
        print("  help, h            - Show this help")
        print()
        return
            
            
    # Add a new node  TODO: use same notation as other commands?
    if action == "add":
        try:
            if len(cmd) != 2:
                print("Usage: add <port>")
                return
            
            port = int(cmd[1])
            if port in node_runners:
                print(f"Didn't add node {port} because it is already in the network")
                return
            
            new_node = DHTNode(args.ip, port, args.verbose)

            if len(node_runners):
                ref_addr:SockAddr = list(node_runners.values())[0].node.addr
                if new_node.join(ref_addr):
                    print(f"Added new node ({port}) to network via {ref_addr.ip}:{ref_addr.port}...")
                else:
                    print(f"Couldn't join...")
                    new_node.close()
                    return
            else:
                new_node.create(args.m, args.r)  # FIXME
                print(f"Added new node ({port}) to new network...")

            node_runners[port] = ChordNodeRunner(new_node, args.stab_interval)
            if args.stab_interval:
                node_runners[port].start_stabilization()
            print("Add completed. Use 'status' to check.")
            return
        except Exception as e:
            print(f"Error adding node: {e}")
            return
    
    # all other commands are on a per-node basis
    if not len(nodes):
        if action == "exit":
            return "exit"
        print(f"No nodes to operate on, need to @ at least one port number (e.g., `@8080 status`)")
        return

    for node in nodes:
        node_name = node.addr.port

        try:
            if action == "status" or action == "s":
                if len(cmd) != 1:
                    print("Usage: status")
                    return
                
                print_status(node)
            

            elif action == "ls":
                if len(cmd) != 1:
                    print("Usage: ls")
                    return
                
                print(f" -- Files on node {node_name} (ID {node.node_id}) -- ")
                # we do it like this so that we can have the filenames indented by a tab
                files = node.print_data_store().split('\n')
                for file in files:
                    print(f"\t{file}")
                print(f" {25*'-'} ")
                        
            elif action == "stabilize" or action == "stab":
                if len(cmd) != 1:
                    print("Usage: stabilize")
                    return
                
                print("Running stabilization...")
                node.full_stabilize()
                print("Stabilization completed.")
            
            elif action == "leave" or action == "close" or action == "exit":
                if len(cmd) != 1:
                    print("Usage: leave | close")
                    return
                
                print(f"Shutting down node {node_name}...")
                node_runners[node_name].stop()
                node.leave()
                # node.close()  # done in ChordNodeRunner
                del node_runners[node_name]
                print(f"Node {node_name} closed.")
            
            elif action == "find" or action == "f":
                if len(cmd) != 2:
                    print("Usage: find <target>")
                    return
                
                target_id = int(cmd[1])
                print(f"Finding successor for node ID {target_id}...")
                succ = node.find_successor(target_id)
                succ_id = hashing.get_node_id(succ.ip, succ.port, node.m)
                print(f"Successor: {succ.ip}:{succ.port} (ID: {succ_id})")

            elif action == "get" or action == "g":
                if len(cmd) != 2:
                    print(f"Usage: get <filepath>")
                    return
                fpath = cmd[1]
                print(f"Getting file '{fpath}'...")
                contents = node.get(fpath)
                if contents:
                    print(f"Got file with contents:\n{contents}")
                else:
                    print(f"File {fpath} was not found")
                
            elif action == "put" or action == "p":
                if len(cmd) != 2:
                    print(f"Usage: put <filepath>")
                    return
                fpath = cmd[1]
                print(f"Putting file '{fpath}'...")
                if node.put_external_path(fpath):
                    print(f"Success.")
                else:
                    print(f"Failed.")

            elif action == "remove" or action == "del":
                if len(cmd) != 2:
                    print(f"Usage: del <path>")
                fpath = cmd[1]
                print(f"Deleting file {fpath}...")
                if node.remove(fpath):
                    print(f"Success.")
                else:
                    print(f"Failed.")

            elif action == "restore":
                if len(cmd) != 1:
                    print("Usage: restore")
                    return
                print(f"Restoring cached files...")
                node.restore()
            else:
                print(f"Unknown command: {action}. Type 'help' for available commands.")
                return
            
        except Exception as e:
            print(f"Error executing command: {e}")
    
    if action == "exit":
        return "exit"  # TODO: there's gotta be a better way man
            

def main():
    parser = argparse.ArgumentParser(
        description='Chord DHT Node - Distributed Hash Table Implementation',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Create a new ring
  python main.py --port 8080 -m 5
  
  # Join an existing network
  python main.py --port 8081 -m 5 --join 127.0.0.1 8080
  
  # Run with verbose output
  python main.py --port 8082 -m 5 --join 127.0.0.1 8080 -v 2
        """
    )
    
    parser.add_argument('--ip', type=str, default='127.0.0.1',
                       help='IP address to bind to (default: 127.0.0.1)')
    parser.add_argument('-m', type=int, default=5,
                       help='Number of bits in identifier space (default: 5)')
    parser.add_argument('-r', type=int, default=0,
                       help='Replica factor (default: 0)')
    parser.add_argument('-v', '--verbose', action='count', default=0,
                       help='Verbosity level: 0=minimal, 1=normal, 2=debug, 3=all (use format -v, -vv, -vvv)')
    parser.add_argument('--stab_interval', type=int, default=5,
                       help='Stabilization interval in seconds (default: 5)')
    
    args = parser.parse_args()
    node_runners:dict[int,ChordNodeRunner] = {}
    
    # print("="*60)
    # print("Chord DHT Nodes")
    # print("="*60)
    # print(f"Starting node on {args.ip}:{args.port}")
    # # print(f"Identifier space: {2**args.m} (m={args.m})")
    # print("="*60)
    
    # Create node
    try:
        # Use the DHT-specific node implementation
        # node = DHTNode(args.ip, args.port, args.verbose)
        # runner = ChordNodeRunner(node, args.stabilize_interval)
        # node_runners[args.port] = runner

        # print("\nCreating new ring...")
        # node.create(int(args.m), 0) 
        # print("Ring created.")

        
        # Create ring or join network

        # join_ip, join_port = args.join
        # join_port = int(join_port)
        # print(f"\nJoining network via {join_ip}:{join_port}...")
        # referral = SockAddr(join_ip, join_port)
        # if not node.join(referral):
        #     print(f"Join failed. Aborting...")
        #     exit(1)
        # print("Join completed.")

            
        # Start periodic stabilization
        # if args.stabilize_interval:
        #     runner.start_stabilization()
        
        # Wait a bit for server to start
        # time.sleep(1)
        
        # Interactive command interface
        print("\n" + "="*60)
        print("Interactive Mode")
        print("Type 'help' for commands or 'exit' to quit")
        print("="*60 + "\n")
        
        # Setup stdin for non-blocking input (Unix/Mac only)
        if sys.platform != 'win32':
            stdin = sys.stdin.fileno()
            old_settings = termios.tcgetattr(stdin)
            tty.setcbreak(stdin)
            sel = selectors.DefaultSelector()
            sel.register(sys.stdin, selectors.EVENT_READ, 
                        data=types.SimpleNamespace(msg=""))
            
            try:
                while True:
                    events = sel.select(timeout=1.0)
                    for key, mask in events:
                        if key.fileobj == sys.stdin:
                            c = key.fileobj.read(1)  # type: ignore
                            if c == '\n':
                                cmd_str = key.data.msg
                                key.data.msg = ""
                                if cmd_str.strip():
                                    result = parse_command(cmd_str, node_runners, args)
                                    if result == "exit":
                                        return
                            else:
                                key.data.msg += c
                                # Echo character
                                sys.stdout.write(c)
                                sys.stdout.flush()
                    
                    # # Check if we should exit
                    # if not runner.running:
                    #     break
                        
            except KeyboardInterrupt:
                print("\n\nKeyboard interrupt received...")
            finally:
                termios.tcsetattr(stdin, termios.TCSADRAIN, old_settings)
                sel.close()
        else:
            os.system('color')
            # Windows: use simple blocking input
            try:
                while True:
                    cmd_str = input("chord> ")
                    if cmd_str.strip():
                        result = parse_command(cmd_str, node, runner)
                        if result == "exit":
                            break
            except KeyboardInterrupt:
                print("\n\nKeyboard interrupt received...")
            except EOFError:
                pass
        
        # Cleanup
        # runner.stop()
        
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    finally:
        parse_command("exit", node_runners, args)
        print("\nExiting...")


if __name__ == '__main__':
    main()