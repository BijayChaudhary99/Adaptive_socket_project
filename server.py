 #!/usr/bin/env python3
"""
Lightweight server that:
- listens for proxied client connections (TCP).
- handles simple requests (line-oriented): expects "PING" and replies "PONG from <server_id>".
- simulates congestion: configurable processing delay and drop probability.
- periodically sends metrics over UDP to the balancer.

Usage:
    python server.py --id s1 --host 127.0.0.1 --port 9001 --balancer-host 127.0.0.1 --balancer-metrics-port 10000 --delay 0.05 --drop 0.0
"""
import argparse
import socket
import threading
import time
import json
import random
from datetime import datetime

def handle_client(client_sock, addr, server_id, processing_delay, drop_prob, stats):
    with client_sock:
        try:
            # line-oriented simple protocol
            f = client_sock.makefile('rwb')
            while True:
                line = f.readline()
                if not line:
                    break
                start = time.time()
                text = line.decode('utf-8','ignore').strip()
                # simulate processing delay
                time.sleep(processing_delay)
                # simulate drop
                if random.random() < drop_prob:
                    stats['failed_requests'] += 1
                    # pretend we dropped: just close connection or skip responding
                    # Here we skip responding to simulate packet drop (client will timeout)
                    print(f"[{server_id}] Simulating drop for request: {text}")
                    continue
                # process request
                if text.upper().startswith("PING"):
                    response = f"PONG from {server_id}\n"
                else:
                    response = f"OK from {server_id}: received {text}\n"
                f.write(response.encode('utf-8'))
                f.flush()
                elapsed = (time.time() - start) * 1000.0
                # update stats
                stats['total_requests'] += 1
                stats['total_latency_ms'] += elapsed
        except Exception as e:
            print(f"[{server_id}] client handler exception: {e}")

def metrics_reporter(server_id, host, port, balancer_host, balancer_metrics_port, stats, report_interval=1.0):
    """
    Sends periodic UDP JSON metric reports to the balancer.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    while True:
        total = max(1, stats['total_requests'])
        avg_latency = stats['total_latency_ms'] / total if total > 0 else 0.0
        failure_rate = stats['failed_requests'] / total if total > 0 else 0.0
        # load heuristic: number of concurrent handled connections (approx)
        load = stats['concurrent_connections'] / (stats.get('max_capacity', 10))
        report = {
            "server_id": server_id,
            "host": host,
            "port": port,
            "timestamp": time.time(),
            "avg_latency_ms": avg_latency,
            "load": load,
            "failure_rate": failure_rate
        }
        try:
            sock.sendto(json.dumps(report).encode('utf-8'), (balancer_host, balancer_metrics_port))
        except Exception as e:
            print(f"[{server_id}] metrics send error: {e}")
        time.sleep(report_interval)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="server id (e.g., s1)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--balancer-host", default="127.0.0.1")
    parser.add_argument("--balancer-metrics-port", type=int, default=10000)
    parser.add_argument("--delay", type=float, default=0.05, help="processing delay seconds per request")
    parser.add_argument("--drop", type=float, default=0.0, help="drop probability (0-1)")
    parser.add_argument("--max-capacity", type=int, default=10, help="used to compute 'load' metric")
    args = parser.parse_args()

    server_id = args.id
    host = args.host
    port = args.port
    processing_delay = args.delay
    drop_prob = args.drop

    stats = {
        "total_requests": 0,
        "total_latency_ms": 0.0,
        "failed_requests": 0,
        "concurrent_connections": 0,
        "max_capacity": int(args.max_capacity)
    }

    # Start metrics reporter
    t = threading.Thread(target=metrics_reporter, args=(server_id, host, port, args.balancer_host, args.balancer_metrics_port, stats), daemon=True)
    t.start()

    # Start TCP server to accept proxied client connections
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(50)
    print(f"[{server_id}] Listening on {host}:{port} (delay={processing_delay}s drop={drop_prob})")
    try:
        while True:
            client_sock, addr = srv.accept()
            stats['concurrent_connections'] += 1
            print(f"[{server_id}] Connection from {addr}, concurrent={stats['concurrent_connections']}")
            th = threading.Thread(target=handle_client, args=(client_sock, addr, server_id, processing_delay, drop_prob, stats))
            th.daemon = True
            th.start()
            # decrement concurrent when thread ends — we'll attach a watcher
            def watcher(thread, stats_ref):
                thread.join()
                stats_ref['concurrent_connections'] -= 1
            watch = threading.Thread(target=watcher, args=(th, stats))
            watch.daemon = True
            watch.start()
    except KeyboardInterrupt:
        print(f"[{server_id}] Shutting down.")
    finally:
        srv.close()

if __name__ == "__main__":
    main()
