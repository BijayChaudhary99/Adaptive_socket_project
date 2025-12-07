#!/usr/bin/env python3
"""
Async load generator.

Usage:
  python loadgen.py --balancer-host 127.0.0.1 --balancer-port 8000 --clients 50 --pings 20 --interval 0.2 --out stats.csv

This opens N concurrent client tasks. Each client:
 - connects to balancer
 - sends M PING messages (line-oriented)
 - records RTT per ping
 - reconnects if connection dies
At the end, writes CSV with columns: client_id, ping_index, rtt_ms, timestamp, reply
"""
import argparse
import asyncio
import csv
import time
import random

async def client_task(cid, balancer_host, balancer_port, pings, interval, out_q):
    for i in range(pings):
        try:
            reader, writer = await asyncio.open_connection(balancer_host, balancer_port)
            msg = f"PING from loadgen_{cid}\n".encode('utf-8')
            start = time.time()
            writer.write(msg)
            await writer.drain()
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            rtt = (time.time() - start) * 1000.0
            if not line:
                # connection closed
                await out_q.put((cid, i, None, time.time(), "CLOSED"))
            else:
                resp = line.decode('utf-8','ignore').strip()
                await out_q.put((cid, i, rtt, time.time(), resp))
            writer.close()
            try:
                await writer.wait_closed()
            except:
                pass
        except Exception as e:
            await out_q.put((cid, i, None, time.time(), f"ERR:{e}"))
        await asyncio.sleep(interval + random.random()*0.01)

async def consumer_write_csv(out_q, csv_path, total_expected):
    written = 0
    with open(csv_path, "w", newline='') as f:
        w = csv.writer(f)
        w.writerow(["client_id","ping_index","rtt_ms","timestamp","reply"])
        while written < total_expected:
            item = await out_q.get()
            cid, i, rtt, ts, reply = item
            w.writerow([cid, i, "" if rtt is None else f"{rtt:.3f}", ts, reply])
            written += 1

async def main_async(args):
    out_q = asyncio.Queue()
    tasks = []
    total = args.clients * args.pings
    for c in range(args.clients):
        t = asyncio.create_task(client_task(c, args.balancer_host, args.balancer_port, args.pings, args.interval, out_q))
        tasks.append(t)
        # small stagger to avoid exact simultaneous connect storm
        await asyncio.sleep(0.01)
    writer_t = asyncio.create_task(consumer_write_csv(out_q, args.out, total))
    await asyncio.gather(*tasks)
    await writer_t
    print(f"All done — results written to {args.out}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--balancer-host", default="127.0.0.1")
    parser.add_argument("--balancer-port", type=int, default=8000)
    parser.add_argument("--clients", type=int, default=50)
    parser.add_argument("--pings", type=int, default=20)
    parser.add_argument("--interval", type=float, default=0.2)
    parser.add_argument("--out", default="loadgen_stats.csv")
    args = parser.parse_args()
    asyncio.run(main_async(args))

if __name__ == "__main__":
    main()
