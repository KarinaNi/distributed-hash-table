#!/usr/bin/env python3
"""
Main entry point for Chord DHT node.
Supports creating new rings, joining existing networks, and interactive commands.
"""

import sys
import os
import argparse
import threading
import time
import selectors
import termios
import tty
import types

# Add src directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from convenience import *
from dht_node import DHTNode

import hashing


class ChordNodeRunner:
    def __init__(self, node, stabilization_interval=5):
        self.node = node
        self.stabilization_interval = stabilization_interval
        self.running = True
        self.stabilization_thread = None
        
    def start_stabilization(self):
        """Start periodic stabilization and finger table updates"""
        def stabilize_loop():
            while self.running:
                time.sleep(self.stabilization_interval)
                if self.running:
                    try:
                        self.node.stabilize()
                        self.node.fix_fingers()
                        self.node.check_predecessor()
                    except Exception as e:
                        print(f"[Stabilization Error] {e}")
        
        self.stabilization_thread = threading.Thread(target=stabilize_loop, daemon=True)
        self.stabilization_thread.start()
        print(f"Started periodic stabilization (every {self.stabilization_interval}s)")
    
    def stop(self):
        """Stop stabilization and close node"""
        self.running = False
        if self.stabilization_thread:
            self.stabilization_thread.join(timeout=2)
        self.node.close()


def print_status(node):
    """Print current node status"""
    print("\n" + "="*60)
    print(f"Node ID: {node.node_id}")
    print(f"Address: {node.addr.ip}:{node.addr.port}")
    print(f"Max ID: {node.max_id} (m={node.m})")
    print(f"Predecessor: {node.predecessor()}")
    print(f"Successor: {node.successor()}")
    print(f"\nFinger Table:")
    for i in range(0, node.m + 1):
        if i == 0:
            print(f"  [{i}] Predecessor: {node.finger_table.get(i, -1)}")
        else:
            print(f"  [{i}] Finger[{i}]: {node.finger_table.get(i, -1)}")
    print(f"\nKnown Nodes: {len(node.id_to_chordnode_map)}")
    for node_id, entry in node.id_to_chordnode_map.items():
        print(f"  ID {node_id}: {entry.addr.ip}:{entry.addr.port}")
        # Show successor list (helpful for debugging replication / successor behavior)
        try:
            print(f"Successor List: {node.successor_list}")
        except Exception:
            pass

        print(f"Files:")
    print(node.print_data_store())
    print("="*60 + "\n")


def parse_command(cmd_str, node, runner):
    """Parse and execute command"""
    if not cmd_str or not cmd_str.strip():
        return
    
    cmd = cmd_str.strip().split()
    action = cmd[0].lower()
    
    try:
        if action == "status" or action == "s":
            print_status(node)
        
        elif action == "join" or action == "j":
            if len(cmd) < 3:
                print("Usage: join <ip> <port>")
                return
            ip = cmd[1]
            port = int(cmd[2])
            referral = SockAddr(ip, port)
            print(f"Joining network via {ip}:{port}...")
            node.join(referral)
            print("Join completed. Use 'status' to check.")
        
        elif action == "create" or action == "c":
            print("Creating new ring...")
            node.create()
            print("Ring created. Use 'status' to check.")
        
        elif action == "stabilize" or action == "stab":
            print("Running stabilization...")
            node.stabilize()
            node.fix_fingers()
            node.check_predecessor()
            print("Stabilization completed.")
        
        elif action == "leave" or action == "l":
            print("Leaving network...")
            node.leave()
            print("Left network. Node still running.")
        
        elif action == "close" or action == "exit" or action == "quit":
            print("Shutting down node...")
            runner.stop()
            node.leave()
            print("Node closed. Exiting.")
            return "exit"
        
        elif action == "find" or action == "f":
            if len(cmd) < 2:
                print("Usage: find <node_id>")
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
            print(f"Got file with contents:\n{contents}")
            
        elif action == "put" or action == "p":
            if len(cmd) != 2:
                print(f"Usage: put <filepath>")
                return
            fpath = cmd[1]
            print(f"Putting file '{fpath}'...")
            node.put_external_path(fpath)

        elif action == "restore":
            print(f"Restoring cached files...")
            node.restore()
        
        elif action == "help" or action == "h":
            print("\nAvailable Commands:")
            print("  status, s          - Show node status")
            print("  join <ip> <port>   - Join network via existing node")
            print("  create, c          - Create new ring")
            print("  stabilize, stab    - Run stabilization manually")
            print("  leave, l            - Leave network gracefully")
            print("  find <node_id>     - Find successor for given ID")
            print("  close, exit, quit  - Shutdown node")
            print("  help, h            - Show this help")
            print()
        
        else:
            print(f"Unknown command: {action}. Type 'help' for available commands.")
    
    except Exception as e:
        print(f"Error executing command: {e}")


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
    parser.add_argument('--port', type=int, required=True,
                       help='Port number to bind to (required)')
    # parser.add_argument('-m', type=int, default=5,
    #                    help='Number of bits in identifier space (default: 5)')
    parser.add_argument('-v', '--verbose', action='count', default=0,
                       help='Verbosity level: 0=minimal, 1=normal, 2=debug, 3=all (use format -v, -vv, -vvv)')
    parser.add_argument('--stabilize-interval', type=int, default=5,
                       help='Stabilization interval in seconds (default: 5)')
    parser.add_argument('--no-auto-stabilize', action='store_true',
                       help='Disable automatic periodic stabilization')
    
    init_action = parser.add_mutually_exclusive_group(required=True)
    init_action.add_argument('--join', nargs=2, metavar=('IP', 'PORT'),
                       help='Join existing network via IP:PORT')
    init_action.add_argument("--create", type=int, metavar='m', help="Create a new ring given a value of m")

    args = parser.parse_args()

    if args.create:
        setattr(args, 'm', args.create)

    print("="*60)
    print("Chord DHT Node")
    print("="*60)
    print(f"Starting node on {args.ip}:{args.port}")
    # print(f"Identifier space: {2**args.m} (m={args.m})")
    print("="*60)
    
    # Create node
    try:
        # Use the DHT-specific node implementation
        node = DHTNode(args.ip, args.port, args.verbose)
        runner = ChordNodeRunner(node, args.stabilize_interval)
        
        # Create ring or join network
        if args.join:
            join_ip, join_port = args.join
            join_port = int(join_port)
            print(f"\nJoining network via {join_ip}:{join_port}...")
            referral = SockAddr(join_ip, join_port)
            if not node.join(referral):
                print(f"Join failed. Aborting...")
                exit(1)
            print("Join completed.")
        else:
            print("\nCreating new ring...")
            node.create(int(args.m), node.r)  # r comes from node's default (2)
            print("Ring created.")
        
        # Start periodic stabilization
        if not args.no_auto_stabilize:
            runner.start_stabilization()
        
        # Wait a bit for server to start
        time.sleep(1)
        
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
                            c = key.fileobj.read(1) # type: ignore
                            if c == '\n':
                                cmd_str = key.data.msg
                                key.data.msg = ""
                                if cmd_str.strip():
                                    result = parse_command(cmd_str, node, runner)
                                    if result == "exit":
                                        break
                            else:
                                key.data.msg += c
                                # Echo character
                                sys.stdout.write(c)
                                sys.stdout.flush()
                    
                    # Check if we should exit
                    if not runner.running:
                        break
                        
            except KeyboardInterrupt:
                print("\n\nKeyboard interrupt received...")
            finally:
                termios.tcsetattr(stdin, termios.TCSADRAIN, old_settings)
                sel.close()
        else:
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
        runner.stop()
        print("\nExiting...")
        
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()