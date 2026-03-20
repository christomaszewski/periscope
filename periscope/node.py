#!/usr/bin/env python3
"""
PERISCOPE — ROS2 graph visualization and topic inspection dashboard.

Lightweight single-node backend: discovers the ROS2 computation graph
(nodes, topics, publishers, subscribers), streams incremental updates
to a browser via WebSocket, and serves the built-in web frontend.

Dependencies: rclpy, rosidl_runtime_py, websockets (pip)
"""

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
from collections import deque
from functools import partial
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path
from typing import Any, Optional

from ament_index_python.packages import get_package_share_directory

import rclpy
from rclpy.node import Node
from rclpy.qos import (
    QoSProfile,
    QoSReliabilityPolicy,
    QoSHistoryPolicy,
    QoSDurabilityPolicy,
)
from rclpy.serialization import serialize_message
from rosidl_runtime_py.utilities import get_message, get_service

import websockets
from websockets.server import serve as ws_serve

# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO, format="[%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("periscope")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DISCOVERY_INTERVAL = 2.0
STATS_BROADCAST_INTERVAL = 1.0
STATS_WINDOW = 5.0
MAX_SNAPSHOTS = 50
WS_PORT = 9090
HTTP_PORT = 8080

BEST_EFFORT = QoSProfile(
    reliability=QoSReliabilityPolicy.BEST_EFFORT,
    history=QoSHistoryPolicy.KEEP_LAST, depth=1,
    durability=QoSDurabilityPolicy.VOLATILE,
)
RELIABLE = QoSProfile(
    reliability=QoSReliabilityPolicy.RELIABLE,
    history=QoSHistoryPolicy.KEEP_LAST, depth=5,
    durability=QoSDurabilityPolicy.VOLATILE,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def msg_to_dict(msg: Any) -> dict:
    from rosidl_runtime_py import message_to_ordereddict
    import collections

    def _conv(obj):
        if isinstance(obj, (collections.OrderedDict, dict)):
            return {k: _conv(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [_conv(i) for i in obj]
        if isinstance(obj, bytes):
            return f"<{len(obj)} bytes>" if len(obj) > 256 else list(obj)
        if isinstance(obj, (int, float, str, bool, type(None))):
            return obj
        return str(obj)

    return _conv(message_to_ordereddict(msg))


def cdr_size(msg: Any) -> int:
    try:
        return len(serialize_message(msg))
    except Exception:
        return 0


def try_resolve(type_str: str) -> type | None:
    try:
        return get_message(type_str)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# TopicStats
# ---------------------------------------------------------------------------
class TopicStats:
    __slots__ = ("_ts", "_sz", "_w")

    def __init__(self, window: float = STATS_WINDOW):
        self._ts: deque[float] = deque()
        self._sz: deque[int] = deque()
        self._w = window

    def record(self, size: int) -> None:
        now = time.monotonic()
        self._ts.append(now)
        self._sz.append(size)
        self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self._w
        while self._ts and self._ts[0] < cutoff:
            self._ts.popleft()
            self._sz.popleft()

    def snapshot(self) -> dict:
        now = time.monotonic()
        self._prune(now)
        n = len(self._ts)
        if n < 2:
            return {"hz": 0.0, "jitter_ms": 0.0, "avg_size": 0, "bw_kbps": 0.0}
        ivs = [self._ts[i] - self._ts[i - 1] for i in range(1, n)]
        mean_iv = sum(ivs) / len(ivs)
        hz = 1.0 / mean_iv if mean_iv > 0 else 0.0
        jitter = sum(abs(v - mean_iv) for v in ivs) / len(ivs) * 1000.0
        avg_sz = sum(self._sz) // n
        bw = hz * avg_sz * 8 / 1000.0  # kbps
        return {
            "hz": round(hz, 2),
            "jitter_ms": round(jitter, 3),
            "avg_size": avg_sz,
            "bw_kbps": round(bw, 1),
        }


# ---------------------------------------------------------------------------
# PeriscopeNode
# ---------------------------------------------------------------------------
class PeriscopeNode(Node):

    def __init__(self, msg_paths: list[str] | None = None):
        super().__init__("periscope")

        # Extend AMENT_PREFIX_PATH for custom message resolution
        if msg_paths:
            existing = os.environ.get("AMENT_PREFIX_PATH", "")
            os.environ["AMENT_PREFIX_PATH"] = ":".join(msg_paths) + ":" + existing
            logger.info("AMENT_PREFIX_PATH extended with: %s", ", ".join(msg_paths))

        # Graph state
        self._graph_nodes: dict[str, dict] = {}   # full_name -> {ns, name}
        self._graph_topics: dict[str, dict] = {}   # topic -> {types, pubs, subs}
        self._disc_services: dict[str, dict] = {}  # srv_name -> {types}

        # Subscription state
        self._topic_subs: dict[str, Any] = {}
        self._stats: dict[str, TopicStats] = {}
        self._snapshots: dict[str, deque] = {}
        self._type_cache: dict[str, type | None] = {}

        # WS clients
        self._ws_clients: set = set()
        self._ws_topic_subs: dict[str, set] = {}  # topic -> {ws clients}

        self._lock = threading.Lock()
        self._client_cache: dict[tuple, Any] = {}

        self.create_timer(DISCOVERY_INTERVAL, self._discover)

    # ---- Graph Discovery ----------------------------------------------------

    def _discover(self) -> None:
        """Build the full ROS2 graph and broadcast changes."""
        nodes = {}
        for name, ns in self.get_node_names_and_namespaces():
            full = f"{ns.rstrip('/')}/{name}" if ns != "/" else f"/{name}"
            if full.startswith("/periscope"):
                continue
            nodes[full] = {"ns": ns, "name": name}

        topics = {}
        for topic_name, type_list in self.get_topic_names_and_types():
            if topic_name.startswith("/periscope"):
                continue

            pubs = []
            try:
                for info in self.get_publishers_info_by_topic(topic_name):
                    node_full = f"{info.node_namespace.rstrip('/')}/{info.node_name}" \
                        if info.node_namespace != "/" else f"/{info.node_name}"
                    if not node_full.startswith("/periscope"):
                        pubs.append(node_full)
            except Exception:
                pass

            subs = []
            try:
                for info in self.get_subscriptions_info_by_topic(topic_name):
                    node_full = f"{info.node_namespace.rstrip('/')}/{info.node_name}" \
                        if info.node_namespace != "/" else f"/{info.node_name}"
                    if not node_full.startswith("/periscope"):
                        subs.append(node_full)
            except Exception:
                pass

            topics[topic_name] = {
                "types": type_list,
                "pubs": list(set(pubs)),
                "subs": list(set(subs)),
            }

        services = {}
        for srv_name, type_list in self.get_service_names_and_types():
            if srv_name.startswith("/periscope"):
                continue
            services[srv_name] = {"types": type_list, "servers": [], "clients": []}

        # Discover service servers and clients per node
        for node_full, node_info in nodes.items():
            n_name = node_info["name"]
            n_ns = node_info["ns"]
            try:
                for srv_name, _ in self.get_service_names_and_types_by_node(n_name, n_ns):
                    if srv_name in services:
                        services[srv_name]["servers"].append(node_full)
            except Exception:
                pass
            try:
                for srv_name, _ in self.get_client_names_and_types_by_node(n_name, n_ns):
                    if srv_name in services:
                        services[srv_name]["clients"].append(node_full)
            except Exception:
                pass

        # Deduplicate
        for srv_info in services.values():
            srv_info["servers"] = list(set(srv_info["servers"]))
            srv_info["clients"] = list(set(srv_info["clients"]))

        changed = False
        with self._lock:
            if nodes != self._graph_nodes or topics != self._graph_topics or services != self._disc_services:
                self._graph_nodes = nodes
                self._graph_topics = topics
                self._disc_services = services
                changed = True

        if changed:
            msg = self._build_graph_msg()
            asyncio.get_event_loop().call_soon_threadsafe(
                asyncio.ensure_future, self._broadcast(msg)
            )

    def _build_graph_msg(self) -> str:
        with self._lock:
            nodes = dict(self._graph_nodes)
            topics = dict(self._graph_topics)
            services = dict(self._disc_services)
            stats = {k: v.snapshot() for k, v in self._stats.items()}
            sub_topics = list(self._topic_subs.keys())
        return json.dumps({
            "type": "graph",
            "nodes": nodes,
            "topics": topics,
            "services": services,
            "stats": stats,
            "subscribed": sub_topics,
        })

    # ---- Topic Subscription -------------------------------------------------

    def _resolve_type(self, type_str: str) -> type | None:
        if type_str not in self._type_cache:
            self._type_cache[type_str] = try_resolve(type_str)
        return self._type_cache[type_str]

    def subscribe_topic(self, topic: str) -> dict:
        with self._lock:
            if topic in self._topic_subs:
                return {"ok": True}
            info = self._graph_topics.get(topic)
            if not info:
                return {"ok": False, "error": "Topic not found"}
            type_str = info["types"][0] if info["types"] else None
            if not type_str:
                return {"ok": False, "error": "No type info available"}

        msg_class = self._resolve_type(type_str)
        if msg_class is None:
            return {
                "ok": False,
                "error": f"Cannot load message type '{type_str}'. "
                         f"Ensure the compiled message package is available "
                         f"(use --msg-paths or mount the workspace install directory).",
            }

        with self._lock:
            self._stats[topic] = TopicStats()
            self._snapshots[topic] = deque(maxlen=MAX_SNAPSHOTS)

        cb = partial(self._on_msg, topic=topic, type_str=type_str)
        try:
            sub = self.create_subscription(msg_class, topic, cb, BEST_EFFORT)
        except Exception:
            sub = self.create_subscription(msg_class, topic, cb, RELIABLE)

        with self._lock:
            self._topic_subs[topic] = sub

        logger.info("Subscribed: %s [%s]", topic, type_str)
        return {"ok": True}

    def unsubscribe_topic(self, topic: str) -> None:
        with self._lock:
            sub = self._topic_subs.pop(topic, None)
        if sub:
            self.destroy_subscription(sub)
            logger.info("Unsubscribed: %s", topic)

    def _on_msg(self, msg: Any, topic: str, type_str: str) -> None:
        try:
            data = msg_to_dict(msg)
        except Exception:
            data = {"_error": "deserialization failed"}

        size = cdr_size(msg)

        with self._lock:
            if topic in self._stats:
                self._stats[topic].record(size)
            if topic in self._snapshots:
                self._snapshots[topic].append({
                    "ts": time.time(), "data": data, "size": size,
                })
            clients = set(self._ws_topic_subs.get(topic, set()))

        if clients:
            stats = self._stats[topic].snapshot() if topic in self._stats else {}
            payload = json.dumps({
                "type": "topic_msg",
                "topic": topic,
                "msg_type": type_str,
                "data": data,
                "size": size,
                "stats": stats,
            })
            asyncio.get_event_loop().call_soon_threadsafe(
                asyncio.ensure_future, self._send_to(clients, payload)
            )

    # ---- Service Schema & Calling -------------------------------------------

    def _get_service_schema(self, srv_name: str) -> dict:
        with self._lock:
            info = self._disc_services.get(srv_name)
        if not info:
            return {"ok": False, "error": "Service not found"}
        type_list = info.get("types", [])
        if not type_list:
            return {"ok": False, "error": "No type info for service"}
        srv_type_str = type_list[0]
        try:
            srv_class = get_service(srv_type_str)
            req = srv_class.Request()
            defaults = msg_to_dict(req)
            try:
                field_types = {k: str(v) for k, v in req.get_fields_and_field_types().items()}
            except Exception:
                field_types = {}
            return {
                "ok": True,
                "srv_type": srv_type_str,
                "request_defaults": defaults,
                "request_fields": field_types,
            }
        except Exception as e:
            return {"ok": False, "error": str(e)}

    async def _call_service_async(self, ws, srv_name: str, request_data: dict) -> None:
        def _fail(msg):
            return json.dumps({"type": "service_result", "service": srv_name, "ok": False, "error": msg})

        with self._lock:
            info = self._disc_services.get(srv_name)
        if not info:
            await ws.send(_fail("Service not found"))
            return
        type_list = info.get("types", [])
        if not type_list:
            await ws.send(_fail("No type info for service"))
            return
        srv_type_str = type_list[0]
        try:
            srv_class = get_service(srv_type_str)
            key = (srv_type_str, srv_name)
            with self._lock:
                if key not in self._client_cache:
                    self._client_cache[key] = self.create_client(srv_class, srv_name)
                client = self._client_cache[key]

            for _ in range(50):
                if client.service_is_ready():
                    break
                await asyncio.sleep(0.1)
            if not client.service_is_ready():
                await ws.send(_fail("Service not ready (timeout 5s)"))
                return

            req = srv_class.Request()
            for field, value in (request_data or {}).items():
                if hasattr(req, field):
                    try:
                        setattr(req, field, value)
                    except Exception:
                        pass

            future = client.call_async(req)
            for _ in range(100):
                if future.done():
                    break
                await asyncio.sleep(0.1)
            if not future.done():
                await ws.send(_fail("Call timed out (10s)"))
                return

            exc = future.exception()
            if exc:
                await ws.send(_fail(str(exc)))
                return

            resp = future.result()
            await ws.send(json.dumps({
                "type": "service_result", "service": srv_name,
                "ok": True, "response": msg_to_dict(resp),
            }))
        except Exception as e:
            await ws.send(_fail(str(e)))

    def export_snapshots(self, topic: str) -> list:
        with self._lock:
            return list(self._snapshots.get(topic, []))

    # ---- WebSocket ----------------------------------------------------------

    async def _broadcast(self, msg: str) -> None:
        if self._ws_clients:
            await asyncio.gather(
                *(c.send(msg) for c in self._ws_clients),
                return_exceptions=True,
            )

    async def _send_to(self, clients: set, msg: str) -> None:
        await asyncio.gather(
            *(c.send(msg) for c in clients if c in self._ws_clients),
            return_exceptions=True,
        )

    async def ws_handler(self, ws) -> None:
        self._ws_clients.add(ws)
        logger.info("WS +1 (%d total)", len(self._ws_clients))
        try:
            # Send current graph immediately (even if empty on first connect)
            await ws.send(self._build_graph_msg())
            async for raw in ws:
                await self._handle_cmd(ws, raw)
        except websockets.ConnectionClosed:
            pass
        finally:
            self._ws_clients.discard(ws)
            with self._lock:
                for s in self._ws_topic_subs.values():
                    s.discard(ws)
            logger.info("WS -1 (%d left)", len(self._ws_clients))

    async def _handle_cmd(self, ws, raw: str) -> None:
        try:
            cmd = json.loads(raw)
        except json.JSONDecodeError:
            return

        action = cmd.get("action")

        if action == "subscribe":
            topic = cmd.get("topic", "")
            result = self.subscribe_topic(topic)
            if result.get("ok"):
                with self._lock:
                    self._ws_topic_subs.setdefault(topic, set()).add(ws)
            await ws.send(json.dumps({"type": "sub_ack", "topic": topic, **result}))

        elif action == "unsubscribe":
            topic = cmd.get("topic", "")
            with self._lock:
                s = self._ws_topic_subs.get(topic, set())
                s.discard(ws)
                if not s:
                    self.unsubscribe_topic(topic)
            await ws.send(json.dumps({"type": "unsub_ack", "topic": topic}))

        elif action == "export":
            topic = cmd.get("topic", "")
            snaps = self.export_snapshots(topic)
            await ws.send(json.dumps({
                "type": "export", "topic": topic, "snapshots": snaps,
            }))

        elif action == "get_schema":
            srv_name = cmd.get("service", "")
            result = self._get_service_schema(srv_name)
            await ws.send(json.dumps({"type": "service_schema", "service": srv_name, **result}))

        elif action == "call_service":
            srv_name = cmd.get("service", "")
            request_data = cmd.get("request", {})
            await self._call_service_async(ws, srv_name, request_data)

        elif action == "refresh":
            self._discover()
            await ws.send(self._build_graph_msg())

    # ---- Stats broadcast ----------------------------------------------------

    async def stats_loop(self) -> None:
        while True:
            await asyncio.sleep(STATS_BROADCAST_INTERVAL)
            with self._lock:
                stats = {k: v.snapshot() for k, v in self._stats.items()}
            if stats and self._ws_clients:
                await self._broadcast(json.dumps({
                    "type": "stats", "stats": stats,
                }))


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------
def start_http(static_dir: Path, port: int) -> HTTPServer:
    class H(SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(static_dir), **kw)
        def log_message(self, *a):
            pass

    srv = HTTPServer(("0.0.0.0", port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    logger.info("HTTP ::%d → %s", port, static_dir)
    return srv


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
async def spin_ros2(node: PeriscopeNode) -> None:
    while rclpy.ok():
        rclpy.spin_once(node, timeout_sec=0.01)
        await asyncio.sleep(0.001)


async def run(args) -> None:
    rclpy.init()
    node = PeriscopeNode(msg_paths=args.msg_paths)

    # Resolve static dir
    static = Path(args.static_dir) if args.static_dir else Path(__file__).parent.parent / "static"
    http = start_http(static, args.http_port)

    ws = await ws_serve(node.ws_handler, "0.0.0.0", args.ws_port,
                        ping_interval=20, ping_timeout=20)
    logger.info("WS ::%d", args.ws_port)
    logger.info("=== PERISCOPE === http://localhost:%d", args.http_port)

    try:
        await asyncio.gather(spin_ros2(node), node.stats_loop())
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        ws.close()
        http.shutdown()
        node.destroy_node()
        rclpy.shutdown()


def main():
    default_static_dir = Path(get_package_share_directory('periscope')) / "static"
    p = argparse.ArgumentParser(description="PERISCOPE — ROS2 Graph & Topic Inspector")
    p.add_argument("--ws-port", type=int, default=WS_PORT)
    p.add_argument("--http-port", type=int, default=HTTP_PORT)
    p.add_argument("--static-dir", type=str, default=default_static_dir)
    p.add_argument("--msg-paths", type=str, nargs="*", default=None,
                   help="Extra workspace install paths for message types")
    args = p.parse_args()

    loop = asyncio.new_event_loop()
    signal.signal(signal.SIGINT, lambda *_: loop.stop())
    signal.signal(signal.SIGTERM, lambda *_: loop.stop())
    try:
        loop.run_until_complete(run(args))
    except (KeyboardInterrupt, RuntimeError):
        pass


if __name__ == "__main__":
    main()
