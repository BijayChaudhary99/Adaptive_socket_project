Adaptive Sockets:

Files are
balancer_async.py : Adaptive async load balancer with dashboard
server.py         : Congestion-simulating server
client.py         : TCP client with RTT logging
loadgen.py        : Load testing script

Requirements are
Python 3.8 or higher
Python standard libraries (socket, asyncio, threading)
Required external dependency (for dashboard only): pip install aiohttp

To Run the Project: 
Step 1: Start the Load Balancer
Open Terminal 1:
python balancer_async.py \--host 127.0.0.1 \--client-port 8000 \--metrics-port 10000 \--dashboard-port 5000

Step 2: Start Backend Servers
Open Terminal 2, 3, and 4 (one per server):
python server.py --id s1 --port 9001 --delay 0.05 --drop 0.0
python server.py --id s2 --port 9002 --delay 0.1 --drop 0.2
python server.py --id s3 --port 9003 --delay 0.02 --drop 0.0

Step 3: Start Clients
Open Terminal 5+ and run one or more clients:
python client.py --id c1 --interval 0.5
python client.py --id c2 --interval 0.5
python client.py --id c3 --interval 0.5


The dashboard shows the server status (UP/DOWN), predicted latency vs average latency, current load and failure rate and time-series charts of performance trends

To simulate heavy traffic, run the load generator.
Open a new terminal:
python loadgen.py \--balancer-host 127.0.0.1 \--balancer-port 8000 \--clients 50 \--pings 40 \--interval 0.2 \--out load_results.csv


This will launches 50 concurrent clients, Records RTT and responses and writes results to load_results.csv

Expected Output are
Clients print RTT values and server responses
Load balancer logs routing decisions
Servers log congestion simulation and drops
Dashboard updates every second
Load generator produces a CSV file