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
                        self.node.fix_fingers()  # Incremental update (one finger per call)
                        self.node.check_predecessor()
                        # Periodically validate finger table (every 5th stabilization)
                        # if hasattr(self, '_stab_count'):
                        #     self._stab_count += 1
                        # else:
                        #     self._stab_count = 1
                        # if self._stab_count % 5 == 0:
                        #     self.node.validate_finger_table()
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
    print(f"Files stored: {len(node.file_storage)}")
    print(f"\nFinger Table:")
    print(f"  [0] Predecessor: {node.finger_table.get(0, -1)}")
    for i in range(1, node.m + 1):
        target_id = (node.node_id + pow(2, i-1)) % (node.max_id + 1)
        finger_id = node.finger_table.get(i, -1)
        valid = "✓" if (finger_id >= 0 and finger_id in node.id_to_chordnode_map) else "✗"
        print(f"  [{i}] Finger[{i}]: target={target_id}, node={finger_id} {valid}")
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
        
        elif action == "fingers" or action == "ft":
            print("Validating finger table...")
            is_valid = node.validate_finger_table()
            if is_valid:
                print("All finger table entries are valid.")
            else:
                print("Some finger table entries need repair. Running fix_fingers...")
                node.fix_fingers(fix_all=True)
            print_status(node)
        
        elif action == "put":
            if len(cmd) < 3:
                print("Usage: put <key> <data>")
                print("Example: put myfile.txt 'Hello, World!'")
                return
            key = cmd[1]
            data = ' '.join(cmd[2:])  # Join remaining args as data
            print(f"Storing file with key='{key}'...")
            success = node.put_file(key, data)
            if success:
                print(f"File '{key}' stored successfully.")
            else:
                print(f"Failed to store file '{key}'.")
        
        elif action == "get":
            if len(cmd) < 2:
                print("Usage: get <key>")
                return
            key = cmd[1]
            print(f"Retrieving file with key='{key}'...")
            data = node.get_file(key)
            if data:
                print(f"File '{key}': {data}")
            else:
                print(f"File '{key}' not found.")
        
        elif action == "delete" or action == "del":
            if len(cmd) < 2:
                print("Usage: delete <key>")
                return
            key = cmd[1]
            print(f"Deleting file with key='{key}'...")
            success = node.delete_file(key)
            if success:
                print(f"File '{key}' deleted successfully.")
            else:
                print(f"Failed to delete file '{key}' (may not exist).")
        
        elif action == "list" or action == "ls":
            print("Files stored on this node:")
            files = node.list_files()
            if files:
                for file_info in files:
                    replica_str = " [REPLICA]" if file_info.get('is_replica', False) else ""
                    print(f"  - {file_info['key']} (key_id={file_info['key_id']}){replica_str}")
                print(f"\nTotal: {len(files)} file(s)")
            else:
                print("  No files stored on this node.")
        
        elif action == "metrics" or action == "m":
            summary = node.metrics.get_summary()
            print("\n" + "="*60)
            print("METRICS SUMMARY")
            print("="*60)
            print(f"Uptime: {summary['uptime_formatted']}")
            print(f"\nNode Count:")
            print(f"  Current: {summary['node_count']['current']}")
            print(f"  Max Seen: {summary['node_count']['max_seen']}")
            print(f"\nOperation Counts:")
            print(f"  Total Lookups: {summary['operation_counts']['total_lookups']}")
            print(f"  Total RPC Calls: {summary['operation_counts']['total_rpc_calls']}")
            print(f"  Total Stabilizations: {summary['operation_counts']['total_stabilizations']}")
            
            # Churn Rate
            churn = summary['churn_rate']
            print(f"\nChurn Rate (last {churn['window_seconds']:.0f}s):")
            print(f"  Join Rate: {churn['join_rate']:.4f} nodes/sec")
            print(f"  Leave Rate: {churn['leave_rate']:.4f} nodes/sec")
            print(f"  Failure Rate: {churn['failure_rate']:.4f} nodes/sec")
            print(f"  Total Churn: {churn['total_churn_rate']:.4f} nodes/sec")
            print(f"  Joins: {churn['joins_in_window']}, Leaves: {churn['leaves_in_window']}, Failures: {churn['failures_in_window']}")
            
            # Failure Rate
            failures = summary['failure_rate']
            print(f"\nFailure Rates:")
            print(f"  RPC Failure Rate: {failures['rpc_failure_rate']:.2f}% ({failures['rpc_failures']}/{failures['rpc_total']})")
            for op, rate in failures['file_op_failure_rates'].items():
                total = failures['file_op_successes'][op] + failures['file_op_failures'][op]
                if total > 0:
                    print(f"  {op.upper()} Failure Rate: {rate:.2f}% ({failures['file_op_failures'][op]}/{total})")
            
            # Latency Stats
            latencies = summary['latency_stats']
            print(f"\nLatency Statistics (ms):")
            for op_name, stats in latencies.items():
                if stats['count'] > 0:
                    print(f"  {op_name.replace('_', ' ').title()}:")
                    print(f"    Min: {stats['min']*1000:.2f}ms, Max: {stats['max']*1000:.2f}ms")
                    print(f"    Avg: {stats['avg']*1000:.2f}ms, Median: {stats['median']*1000:.2f}ms")
                    print(f"    Samples: {stats['count']}")
            print("="*60 + "\n")
        
        elif action == "churn" or action == "c":
            window = 60.0
            if len(cmd) > 1:
                try:
                    window = float(cmd[1])
                except:
                    print(f"Invalid window size, using default 60s")
            churn = node.metrics.get_churn_rate(window)
            print(f"\nChurn Rate (last {window:.0f} seconds):")
            print(f"  Join Rate: {churn['join_rate']:.4f} nodes/sec")
            print(f"  Leave Rate: {churn['leave_rate']:.4f} nodes/sec")
            print(f"  Failure Rate: {churn['failure_rate']:.4f} nodes/sec")
            print(f"  Total Churn: {churn['total_churn_rate']:.4f} nodes/sec")
            print(f"  Events: {churn['joins_in_window']} joins, {churn['leaves_in_window']} leaves, {churn['failures_in_window']} failures\n")
        
        elif action == "latency" or action == "l":
            latencies = node.metrics.get_latency_stats()
            print("\n" + "="*60)
            print("LATENCY STATISTICS")
            print("="*60)
            for op_name, stats in latencies.items():
                if stats['count'] > 0:
                    print(f"\n{op_name.replace('_', ' ').title()}:")
                    print(f"  Samples: {stats['count']}")
                    print(f"  Min: {stats['min']*1000:.2f}ms")
                    print(f"  Max: {stats['max']*1000:.2f}ms")
                    print(f"  Average: {stats['avg']*1000:.2f}ms")
                    print(f"  Median: {stats['median']*1000:.2f}ms")
            print("="*60 + "\n")
        
        elif action == "help" or action == "h":
            print("\nAvailable Commands:")
            print("  status, s          - Show node status")
            print("  join <ip> <port>   - Join network via existing node")
            print("  create, c          - Create new ring")
            print("  stabilize, stab    - Run stabilization manually")
            print("  leave, l            - Leave network gracefully")
            print("  find <node_id>     - Find successor for given ID")
            print("  fingers, ft        - Validate and display finger table")
            print("  put <key> <data>   - Store a file in the DHT")
            print("  get <key>          - Retrieve a file from the DHT")
            print("  delete <key>       - Delete a file from the DHT")
            print("  list, ls           - List files stored on this node")
            print("  metrics, m         - Show comprehensive metrics summary")
            print("  churn [seconds]    - Show churn rate (default: 60s window)")
            print("  latency, l         - Show latency statistics")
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
        node:DHTNode = DHTNode(args.ip, args.port, args.verbose)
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
            node.create(int(args.m), 0)  # r comes from node's default (2)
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
        runner.stop()
        print("\nExiting...")
        
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()