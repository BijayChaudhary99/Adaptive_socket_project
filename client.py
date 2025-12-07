#!/usr/bin/env python3
"""
Simple client that:
- connects to balancer (by default localhost:8000)
- periodically sends "PING\n" and expects "PONG ..." responses
- on disconnect or timeout it will reconnect (to be reassigned)

Usage:
    python client.py --balancer-host 127.0.0.1 --balancer-port 8000 --id c1 --interval 1.0
"""
import argparse
import socket
import time
import threading

def run_client(balancer_host, balancer_port, client_id, interval):
    while True:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            print(f"[{client_id}] Connecting to balancer at {balancer_host}:{balancer_port} ...")
            sock.connect((balancer_host, balancer_port))
            f = sock.makefile('rwb')
            print(f"[{client_id}] Connected. Sending periodic PINGs every {interval}s.")
            while True:
                msg = f"PING from {client_id}\n"
                f.write(msg.encode('utf-8')); f.flush()
                # wait for response with a timeout
                start = time.time()
                line = f.readline()
                if not line:
                    # server/connection closed
                    print(f"[{client_id}] connection closed by remote.")
                    break
                resp = line.decode('utf-8','ignore').strip()
                rtt = (time.time() - start) * 1000.0
                print(f"[{client_id}] got reply: {resp} (rtt={rtt:.1f}ms)")
                time.sleep(interval)
        except Exception as e:
            print(f"[{client_id}] connection error: {e}. Reconnecting in 1s...")
            try:
                sock.close()
            except:
                pass
            time.sleep(1.0)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--balancer-host", default="127.0.0.1")
    parser.add_argument("--balancer-port", type=int, default=8000)
    parser.add_argument("--id", default="client1")
    parser.add_argument("--interval", type=float, default=1.0)
    args = parser.parse_args()
    run_client(args.balancer_host, args.balancer_port, args.id, args.interval)

if __name__ == "__main__":
    main()
