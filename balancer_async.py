import argparse
import asyncio
import json
import time
import math
from collections import deque, defaultdict

SERVER_TIMEOUT = 5.0
HISTORY_LEN = 20
PREDICT_HORIZON = 1.0

def ema(prev, value, alpha):
    if prev is None:
        return value
    return alpha * value + (1 - alpha) * prev

class ServerInfo:
    def __init__(self, server_id, host, port):
        self.server_id = server_id
        self.host = host
        self.port = port
        self.last_report = 0.0
        self.avg_latency_ms = float('inf')
        self.load = 1.0
        self.failure_rate = 1.0
        self.lat_hist = deque(maxlen=HISTORY_LEN)  # (ts, lat)
        self.ema_latency = None
        self.up = False

    def update_from_report(self, r):
        ts = r.get("timestamp", time.time())
        lat = r.get("avg_latency_ms", self.avg_latency_ms)
        self.last_report = ts
        self.avg_latency_ms = lat
        self.load = r.get("load", self.load)
        self.failure_rate = r.get("failure_rate", self.failure_rate)
        self.up = True
        self.lat_hist.append((ts, lat))
        self.ema_latency = ema(self.ema_latency, lat, 0.25)

    def is_alive(self):
        return (time.time() - self.last_report) <= SERVER_TIMEOUT and self.up

    def predict_latency(self, horizon=PREDICT_HORIZON):
        if not self.lat_hist:
            return self.avg_latency_ms if self.avg_latency_ms != float('inf') else 1e6
        if len(self.lat_hist) >= 3:
            xs = [t for (t, l) in self.lat_hist]
            ys = [l for (t, l) in self.lat_hist]
            t0 = xs[0]
            xs_n = [(x - t0) for x in xs]
            n = len(xs_n)
            sx = sum(xs_n); sy = sum(ys)
            sxx = sum(x*x for x in xs_n)
            sxy = sum(x*y for x,y in zip(xs_n, ys))
            denom = (n * sxx - sx*sx)
            if abs(denom) > 1e-12:
                slope = (n * sxy - sx * sy) / denom
                intercept = (sy - slope * sx) / n
                last_t = xs_n[-1]
                pred = intercept + slope * (last_t + horizon)
                ema_val = self.ema_latency if self.ema_latency is not None else ys[-1]
                pred_blend = 0.6 * pred + 0.4 * ema_val
                return max(0.0, pred_blend)
        return max(0.0, self.ema_latency if self.ema_latency is not None else self.avg_latency_ms)

class BalancerAsync:
    def __init__(self, host, client_port, metrics_port, loss_prob=0.0, dashboard_port=None):
        self.host = host
        self.client_port = client_port
        self.metrics_port = metrics_port
        self.loss_prob = float(loss_prob)
        self.servers = {}  # server_id -> ServerInfo
        self.lock = asyncio.Lock()
        self.dashboard_port = dashboard_port  
        self._ws_clients = set()  # set of websocket response writer coroutines
        # keep time-series for dashboard: server_id -> deque of (ts, predicted_lat, load)
        self.ts_series = defaultdict(lambda: deque(maxlen=120))

    # ---------- metrics UDP listener ----------
    class UDPMetricsProtocol(asyncio.DatagramProtocol):
        def __init__(self, bal):
            self.bal = bal
        def datagram_received(self, data, addr):
            try:
                report = json.loads(data.decode('utf-8'))
            except Exception as e:
                print("[metrics] invalid JSON", e); return
            sid = report.get("server_id")
            if not sid: return
            asyncio.create_task(self.bal._update_server_from_report(sid, report))

    async def _update_server_from_report(self, sid, report):
        async with self.lock:
            if sid not in self.servers:
                self.servers[sid] = ServerInfo(sid, report.get("host","127.0.0.1"), report.get("port",9001))
            si = self.servers[sid]
            si.host = report.get("host", si.host)
            si.port = report.get("port", si.port)
            si.update_from_report(report)
            # update time-series for dashboard
            self.ts_series[sid].append((time.time(), float(si.predict_latency()), float(si.load)))

    async def start_metrics_listener(self):
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(lambda: BalancerAsync.UDPMetricsProtocol(self), local_addr=(self.host, self.metrics_port))
        print(f"[balancer] UDP metrics listening on {self.host}:{self.metrics_port}")
        # keep transport alive until cancelled
        return transport

    # ---------- server cleanup ----------
    async def cleanup_task(self):
        while True:
            async with self.lock:
                for sid, si in list(self.servers.items()):
                    if not si.is_alive():
                        if si.up:
                            print(f"[balancer] marking {sid} down (last={si.last_report})")
                        si.up = False
            await asyncio.sleep(1.0)

    # ---------- server selection (predictive) ----------
    async def choose_server(self):
        best = None; best_score = float('inf')
        async with self.lock:
            for sid, si in self.servers.items():
                if not si.is_alive(): continue
                pred = si.predict_latency()
                lat_w = 0.55; load_w = 220.0; fail_w = 480.0
                score = pred * lat_w + si.load * load_w + si.failure_rate * fail_w
                if score < best_score:
                    best_score = score; best = si
        return best

    # ---------- optional simulated drop ----------
    def _maybe_drop(self):
        if self.loss_prob <= 0.0:
            return False
        import random
        return random.random() < self.loss_prob

    # ---------- proxying (async) ----------
    async def handle_client(self, reader, writer):
        peer = writer.get_extra_info('peername')
        try:
            si = await self.choose_server()
            if si is None:
                writer.write(b"NO_SERVERS_AVAILABLE\n")
                await writer.drain()
                writer.close(); await writer.wait_closed(); return
            # connect to chosen server
            try:
                srv_reader, srv_writer = await asyncio.open_connection(si.host, si.port)
            except Exception as e:
                print(f"[balancer] cannot connect to server {si.server_id} at {si.host}:{si.port}: {e}")
                async with self.lock:
                    si.up = False
                writer.write(b"SERVER_UNAVAILABLE\n")
                await writer.drain()
                writer.close(); await writer.wait_closed(); return
            print(f"[balancer] Proxying {peer} -> {si.server_id} ({si.host}:{si.port}); loss={self.loss_prob}")
            # forward tasks
            async def forward(src_reader, dst_writer, direction):
                try:
                    while True:
                        data = await src_reader.read(4096)
                        if not data:
                            break
                        if self._maybe_drop():
                            # simulate drop: skip sending chunk
                            #print(f"[balancer] simulated drop {direction} len={len(data)}")
                            continue
                        dst_writer.write(data)
                        try:
                            await dst_writer.drain()
                        except Exception:
                            break
                except Exception:
                    pass
                finally:
                    try:
                        dst_writer.write_eof()
                    except Exception:
                        pass

            t1 = asyncio.create_task(forward(reader, srv_writer, "c->s"))
            t2 = asyncio.create_task(forward(srv_reader, writer, "s->c"))
            await asyncio.wait([t1, t2], return_when=asyncio.ALL_COMPLETED)
        except Exception as e:
            print("[balancer] handle_client error:", e)
        finally:
            try:
                writer.close(); await writer.wait_closed()
            except:
                pass

    # ---------- TCP client listener ----------
    async def start_client_listener(self):
        server = await asyncio.start_server(self.handle_client, self.host, self.client_port)
        addr = server.sockets[0].getsockname()
        print(f"[balancer] client listener on {addr}")
        async with server:
            await server.serve_forever()

    # ---------- dashboard (aiohttp + websocket) ----------
    async def _ws_notify_loop(self):
        # periodically push snapshot to all websocket clients
        while True:
            snapshot = []
            async with self.lock:
                for sid, si in self.servers.items():
                    snapshot.append({
                        "server_id": si.server_id,
                        "host": si.host,
                        "port": si.port,
                        "avg_latency_ms": float(si.avg_latency_ms if si.avg_latency_ms != float('inf') else 0.0),
                        "load": float(si.load),
                        "failure_rate": float(si.failure_rate),
                        "up": bool(si.is_alive()),
                        "predicted_latency_ms": float(si.predict_latency())
                    })
            # also include simple time-series values
            ts_data = {}
            async with self.lock:
                for sid, dq in self.ts_series.items():
                    ts_data[sid] = list(dq)
            payload = json.dumps({"servers": snapshot, "timeseries": ts_data})
            # send to all websockets
            to_remove = []
            for ws in list(self._ws_clients):
                try:
                    await ws.send_str(payload)
                except Exception:
                    to_remove.append(ws)
            for r in to_remove:
                self._ws_clients.discard(r)
            await asyncio.sleep(1.0)

    async def start_dashboard(self):
        if self.dashboard_port is None:
            return
        from aiohttp import web
        # simple HTML page with Chart.js and websocket client
        HTML = """<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>Adaptive Sockets — Dashboard</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
</head>
<body>
  <h2>Adaptive Sockets Dashboard</h2>
  <div id="servers"></div>
  <div id="charts"></div>
  <script>
    const ws = new WebSocket("ws://" + location.host + "/ws");
    const serversDiv = document.getElementById("servers");
    const chartsDiv = document.getElementById("charts");
    const charts = {}; // sid -> Chart
    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      const servers = msg.servers;
      const ts = msg.timeseries;
      serversDiv.innerHTML = '';
      chartsDiv.innerHTML = '';
      servers.forEach(s => {
        const d = document.createElement('div');
        d.style = "border:1px solid #ccc;padding:8px;margin:6px;";
        d.innerHTML = `<b>${s.server_id}</b> ${s.host}:${s.port} — <span style="color:${s.up ? 'green' : 'red'}">${s.up? 'UP':'DOWN'}</span>
        <br/>predicted: ${s.predicted_latency_ms.toFixed(1)} ms | avg: ${s.avg_latency_ms.toFixed(1)} ms | load: ${s.load.toFixed(2)} | fail: ${s.failure_rate.toFixed(2)}`;
        serversDiv.appendChild(d);
        // create a small canvas for time-series
        const canvas = document.createElement('canvas');
        canvas.id = 'chart_' + s.server_id;
        canvas.width = 600; canvas.height = 200;
        chartsDiv.appendChild(canvas);
        const data_points = ts[s.server_id] || [];
        const labels = data_points.map(p=>new Date(p[0]*1000).toLocaleTimeString());
        const latvals = data_points.map(p=>p[1]);
        const loadvals = data_points.map(p=>p[2]);
        new Chart(canvas.getContext('2d'), {
          type: 'line',
          data: {
            labels: labels,
            datasets: [
              { label: 'predicted_latency_ms', data: latvals, fill:false, tension:0.2 },
              { label: 'load', data: loadvals, fill:false, tension:0.2, yAxisID: 'y1' }
            ]
          },
          options: {
            interaction: { mode: 'index', intersect: false },
            scales: {
              y: { type: 'linear', position: 'left' },
              y1: { type: 'linear', position: 'right', grid: { drawOnChartArea:false } }
            },
            plugins: { legend: { display: true } }
          }
        });
      });
    };
    ws.onopen = ()=>console.log("ws open");
    ws.onclose = ()=>console.log("ws closed");
  </script>
</body>
</html>"""
        async def index(request):
            return web.Response(text=HTML, content_type='text/html')

        async def websocket_handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            self._ws_clients.add(ws)
            try:
                async for msg in ws:
                    # no inbound expected; ignore
                    pass
            finally:
                self._ws_clients.discard(ws)
            return ws

        app = web.Application()
        app.router.add_get('/', index)
        app.router.add_get('/ws', websocket_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.dashboard_port)
        await site.start()
        print(f"[balancer] Dashboard running at http://{self.host}:{self.dashboard_port}/")
        # spawn notifier loop
        asyncio.create_task(self._ws_notify_loop())

    # ---------- run everything ----------
    async def run(self):
        # start UDP metrics listener
        transport = await self.start_metrics_listener()
        # periodic cleanup
        asyncio.create_task(self.cleanup_task())
        # start dashboard if requested
        if self.dashboard_port is not None:
            await self.start_dashboard()
        # start client TCP listener (this blocks)
        try:
            await self.start_client_listener()
        finally:
            transport.close()

# ---------- entrypoint ----------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--client-port", type=int, default=8000)
    parser.add_argument("--metrics-port", type=int, default=10000)
    parser.add_argument("--loss", type=float, default=0.0)
    parser.add_argument("--dashboard-port", type=int, default=5000)
    args = parser.parse_args()
    bal = BalancerAsync(args.host, args.client_port, args.metrics_port, loss_prob=args.loss, dashboard_port=args.dashboard_port)
    try:
        asyncio.run(bal.run())
    except KeyboardInterrupt:
        print("Shutting down...")

if __name__ == "__main__":
    main()
