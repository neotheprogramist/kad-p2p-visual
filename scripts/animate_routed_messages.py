#!/usr/bin/env python3
"""Generate animations of AODV-routed message propagation from P2P network logs.

Visualizes how messages are routed through the network by parsing container
logs for message events. Shows hop-by-hop message forwarding with directional
arrows indicating the path taken.

Usage:
    ./animate_routed_messages.py compose.yaml -o output/
    ./animate_routed_messages.py --from-json events.json -o output/
"""

import argparse
import json
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.request import Request, urlopen

import matplotlib.animation as animation
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import networkx as nx
import numpy as np


@dataclass
class MessageState:
    """State of a routed message."""
    message_id: int
    source: str
    destination: str
    current_hop: str
    hops: int = 0
    status: str = "in_flight"
    path: list[str] = field(default_factory=list)
    completed_edges: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class AnimationFrame:
    """Single animation frame showing one hop."""
    timestamp: datetime
    nodes: dict[str, dict]
    network_edges: set[tuple[str, str]]
    active_hop: tuple[str, str, int] | None
    messages: dict[int, MessageState]
    event_description: str


def parse_logs(log_text: str, container: str) -> list[dict]:
    """Extract JSON visualization events from container logs."""
    events = []
    for line in log_text.split("\n"):
        clean = re.sub(r"\x1b\[[0-9;]*m", "", line)
        if '{"event_type"' in clean:
            try:
                event = json.loads(clean[clean.find('{"event_type"'):])
                event["_container"] = container
                events.append(event)
            except json.JSONDecodeError:
                pass
    return events


def http_request(port: int, path: str, method: str = "GET", data: dict | None = None):
    """Make an HTTP request to a peer."""
    try:
        req = Request(f"http://localhost:{port}{path}", method=method)
        if data:
            req.add_header("Content-Type", "application/json")
            req.data = json.dumps(data).encode()
        with urlopen(req, timeout=5) as r:
            body = r.read()
            return json.loads(body) if body else {"status": "ok"}
    except Exception:
        return None


def trigger_routed_messages(base_port: int, num_peers: int, delay: float = 0.5) -> int:
    """Trigger routed messages between peers for visualization."""
    peers = []
    for i in range(num_peers):
        port = base_port + i
        info = http_request(port, "/info")
        if info and info.get("peer_id"):
            peers.append((port, info["peer_id"], info.get("container", f"peer{i+1}")))

    if len(peers) < 2:
        print(f"  Only {len(peers)} peers discovered, need at least 2")
        return 0

    print(f"  Discovered {len(peers)} peers")
    messages_sent = 0
    total = len(peers) * (len(peers) - 1)

    print(f"  Sending {total} messages...")
    for sender_port, _, sender_name in peers:
        for receiver_port, receiver_id, receiver_name in peers:
            if sender_port != receiver_port:
                messages_sent += 1
                print(f"    [{messages_sent}/{total}] {sender_name} → {receiver_name}")
                http_request(sender_port, "/send", "POST", {"destination": receiver_id, "message": f"msg_{messages_sent}"})
                time.sleep(delay)

    return messages_sent


def collect_logs(compose_file: str, trigger_messages: bool = True) -> list[dict]:
    """Run containers and collect logs."""
    import yaml

    with open(compose_file) as f:
        compose_data = yaml.safe_load(f)
        services = compose_data.get("services", {})
    project = Path(compose_file).resolve().parent.name

    base_port = 10000
    first_svc = list(services.values())[0] if services else None
    if first_svc and "ports" in first_svc:
        port_mapping = first_svc["ports"][0]
        if isinstance(port_mapping, str):
            base_port = int(port_mapping.split(":")[0])

    print(f"Starting {len(services)} containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "up", "-d"], capture_output=True)
    print("Waiting 5s for network to stabilize...")
    time.sleep(5.0)

    if trigger_messages:
        print("Triggering routed messages...")
        trigger_routed_messages(base_port, len(services))

    print("Waiting 2s for final delivery...")
    time.sleep(2.0)

    print("Collecting logs...")
    all_events = []
    for svc, svc_config in services.items():
        # Use explicit container_name if specified, otherwise use podman-compose naming
        container = svc_config.get("container_name", f"{project}_{svc}_1")
        result = subprocess.run(["podman", "logs", container], capture_output=True, text=True)
        events = parse_logs(result.stdout + result.stderr, svc)
        all_events.extend(events)
        print(f"  {svc}: {len(events)} events")

    print("Stopping containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "down"], capture_output=True)
    all_events.sort(key=lambda e: e.get("timestamp", ""))
    print(f"Total: {len(all_events)} events")
    return all_events


def build_timeline(events: list[dict]) -> list[AnimationFrame]:
    """Build animation frames from message events."""
    if not events:
        return []

    for e in events:
        try:
            e["_ts"] = datetime.fromisoformat(e.get("timestamp", "").replace("Z", "+00:00"))
        except ValueError:
            e["_ts"] = datetime.now()

    network_events = [e for e in events if e.get("event_type") in ("node_start", "peer_connected", "peer_disconnected")]
    message_events = [e for e in events if e.get("event_type", "").startswith("routed_message")]

    if not message_events:
        print("No routed message events found")
        return []

    nodes: dict[str, dict] = {}
    container_to_peer: dict[str, str] = {}
    network_edges: set[tuple[str, str]] = set()

    def make_edge(a: str, b: str) -> tuple[str, str]:
        return (a, b) if a < b else (b, a)

    for e in network_events:
        etype, pid, container = e.get("event_type", ""), e.get("peer_id", ""), e.get("_container", "")
        if etype == "node_start" and pid:
            nodes[pid] = {"peer_id": pid, "container": container}
            container_to_peer[container] = pid
        elif etype == "peer_connected" and pid and (src := container_to_peer.get(container)) and pid != src:
            network_edges.add(make_edge(src, pid))
        elif etype == "peer_disconnected" and pid and (src := container_to_peer.get(container)):
            network_edges.discard(make_edge(src, pid))

    print(f"Network: {len(nodes)} nodes, {len(network_edges)} edges")

    messages: dict[int, MessageState] = {}
    frames: list[AnimationFrame] = []

    def copy_messages():
        return {mid: MessageState(m.message_id, m.source, m.destination, m.current_hop,
                                  m.hops, m.status, list(m.path), list(m.completed_edges))
                for mid, m in messages.items()}

    for e in message_events:
        etype, container, ts = e.get("event_type", ""), e.get("_container", ""), e["_ts"]
        src = container_to_peer.get(container)

        if etype == "routed_message_forwarded":
            msg_id, next_hop, hops = e.get("message_id", 0), e.get("next_hop", ""), e.get("hops", 0)
            if src and next_hop:
                if msg_id not in messages:
                    messages[msg_id] = MessageState(msg_id, src, "?", src, 0, "in_flight", [src], [])
                msg = messages[msg_id]
                prev_hop = msg.current_hop
                src_name = nodes.get(prev_hop, {}).get("container", prev_hop[:8])
                dst_name = nodes.get(next_hop, {}).get("container", next_hop[:8])
                frames.append(AnimationFrame(ts, dict(nodes), set(network_edges), (prev_hop, next_hop, msg_id),
                                            copy_messages(), f"Msg {msg_id}: {src_name} → {dst_name}"))
                msg.completed_edges.append((prev_hop, next_hop))
                msg.current_hop, msg.hops = next_hop, hops
                msg.path.append(next_hop)

        elif etype == "routed_message_received":
            msg_id, source, hops = e.get("message_id", 0), e.get("source", ""), e.get("hops", 0)
            dest = src
            if msg_id in messages:
                messages[msg_id].status, messages[msg_id].destination = "delivered", dest or messages[msg_id].destination
            else:
                messages[msg_id] = MessageState(msg_id, source, dest or "?", dest or "?", hops, "delivered",
                                               [source, dest] if dest else [source],
                                               [(source, dest)] if source and dest else [])
            dest_name = nodes.get(dest or "", {}).get("container", (dest or "?")[:8])
            frames.append(AnimationFrame(ts, dict(nodes), set(network_edges), None, copy_messages(),
                                        f"Msg {msg_id}: DELIVERED to {dest_name} ({hops} hops)"))

        elif etype == "routed_message_failed":
            msg_id, reason = e.get("message_id", 0), e.get("reason", "unknown")
            if msg_id in messages:
                messages[msg_id].status = f"failed: {reason}"
            frames.append(AnimationFrame(ts, dict(nodes), set(network_edges), None, copy_messages(),
                                        f"Msg {msg_id}: FAILED - {reason}"))

    print(f"Created {len(frames)} animation frames")
    return frames


def generate_animation(frames: list[AnimationFrame], output: str, title: str = "Routed Messages", fps: int = 2) -> None:
    """Generate matplotlib animation from frames."""
    if not frames:
        print("No frames to animate")
        return

    plt.style.use("dark_background")
    fig, (ax_graph, ax_stats) = plt.subplots(1, 2, figsize=(16, 9), gridspec_kw={"width_ratios": [3, 1]})
    fig.patch.set_facecolor("#0d1117")

    colors: Any = plt.get_cmap("tab10")(np.linspace(0, 1, 10))
    color_map: dict = {}

    G_init = nx.Graph()
    for pid in frames[0].nodes:
        G_init.add_node(pid)
    pos = nx.spring_layout(G_init, k=2, iterations=200)

    def animate(frame_idx: int) -> list:
        frame = frames[frame_idx]
        ax_graph.clear()
        ax_stats.clear()
        ax_graph.set_facecolor("#161b22")
        ax_stats.set_facecolor("#161b22")

        G = nx.Graph()
        for pid, info in frame.nodes.items():
            G.add_node(pid, **info)
            if pid not in color_map:
                color_map[pid] = colors[len(color_map) % len(colors)]

        if G.nodes():
            # Draw network edges (dim background)
            for a, b in frame.network_edges:
                if a in pos and b in pos:
                    ax_graph.plot([pos[a][0], pos[b][0]], [pos[a][1], pos[b][1]], color="#30363d", lw=2, alpha=0.4)

            # Draw completed paths
            for msg in frame.messages.values():
                for from_n, to_n in msg.completed_edges:
                    if from_n in pos and to_n in pos:
                        color = "#238636" if msg.status == "delivered" else "#da3633" if "failed" in msg.status else "#58a6ff"
                        ax_graph.annotate("", xy=pos[to_n], xytext=pos[from_n],
                                         arrowprops=dict(arrowstyle="-|>", color=color, lw=2.5, alpha=0.7,
                                                        connectionstyle="arc3,rad=0.15", mutation_scale=15, shrinkA=15, shrinkB=15))

            # Draw active hop
            if frame.active_hop:
                from_n, to_n, _ = frame.active_hop
                if from_n in pos and to_n in pos:
                    ax_graph.annotate("", xy=pos[to_n], xytext=pos[from_n],
                                     arrowprops=dict(arrowstyle="-|>", color="#f0883e", lw=4,
                                                    connectionstyle="arc3,rad=0.15", mutation_scale=25, shrinkA=15, shrinkB=15))
                    ax_graph.scatter(*pos[from_n], s=1200, c="#f0883e", alpha=0.5)
                    ax_graph.scatter(*pos[to_n], s=1000, c="#f0883e", alpha=0.4)

            # Draw nodes
            nx.draw_networkx_nodes(G, pos, ax=ax_graph, node_color=[color_map.get(n, colors[0]) for n in G],
                                   node_size=800, edgecolors="white", linewidths=2)
            labels = {n: f":{frame.nodes[n].get('container', n[:8])}" for n in G}
            nx.draw_networkx_labels(G, pos, labels=labels, ax=ax_graph, font_size=9, font_color="white")

        ax_graph.set_xlim(-1.5, 1.5)
        ax_graph.set_ylim(-1.5, 1.5)
        ax_graph.axis("off")
        elapsed = (frame.timestamp - frames[0].timestamp).total_seconds()
        ax_graph.set_title(f"{title}\nFrame {frame_idx+1}/{len(frames)} | +{elapsed:.2f}s\n{frame.event_description}",
                          fontsize=12, color="#f0883e")

        ax_stats.axis("off")
        in_flight = sum(1 for m in frame.messages.values() if m.status == "in_flight")
        delivered = sum(1 for m in frame.messages.values() if m.status == "delivered")
        failed = sum(1 for m in frame.messages.values() if "failed" in m.status)
        ax_stats.text(0.1, 0.95, f"MESSAGE STATS\n\nIn Flight: {in_flight}\nDelivered: {delivered}\nFailed: {failed}\n"
                     f"Total: {len(frame.messages)}\n\nNODES: {len(frame.nodes)}\n\n{frame.event_description}\n\n"
                     f"TIME\n{frame.timestamp.strftime('%H:%M:%S.%f')[:-3]}",
                     transform=ax_stats.transAxes, fontsize=10, color="#c9d1d9", va="top", fontfamily="monospace")

        legend = [mpatches.Patch(facecolor="#f0883e", edgecolor="white", label="Active"),
                  mpatches.Patch(facecolor="#58a6ff", edgecolor="white", label="In-Flight"),
                  mpatches.Patch(facecolor="#238636", edgecolor="white", label="Delivered"),
                  mpatches.Patch(facecolor="#da3633", edgecolor="white", label="Failed")]
        ax_stats.legend(handles=legend, loc="lower left", framealpha=0.8, facecolor="#21262d", edgecolor="#30363d")
        plt.tight_layout()
        return []

    print(f"Generating animation with {len(frames)} frames...")
    anim = animation.FuncAnimation(fig, animate, frames=len(frames), interval=1000 // fps, blit=False)
    out = output if output.endswith(".gif") else output + ".gif"
    anim.save(out, writer="pillow", fps=fps, dpi=100)
    plt.close()
    print(f"Saved: {out}")


def main() -> None:
    p = argparse.ArgumentParser(description="Generate animations of AODV-routed message propagation")
    p.add_argument("compose_file", nargs="?", help="Docker Compose file to run")
    p.add_argument("-o", "--output-dir", default=".", help="Output directory")
    p.add_argument("--fps", type=int, default=2, help="Animation FPS")
    p.add_argument("--from-json", help="Generate from existing JSON events file")
    args = p.parse_args()

    Path(args.output_dir).mkdir(parents=True, exist_ok=True)

    if args.from_json:
        with open(args.from_json) as f:
            events = json.load(f)
        name = Path(args.from_json).stem.replace("_events", "")
        generate_animation(build_timeline(events), f"{args.output_dir}/{name}_routed.gif",
                          f"{name.title()} - Routed Messages", args.fps)
        return

    if not args.compose_file:
        print("Error: compose_file required (or use --from-json)")
        sys.exit(1)

    name = Path(args.compose_file).stem
    print(f"\n{'='*60}\n{name.upper()} - ROUTED MESSAGES\n{'='*60}")

    events = collect_logs(args.compose_file)
    with open(f"{args.output_dir}/{name}_events.json", "w") as f:
        json.dump(events, f, indent=2, default=str)
    print(f"Events saved: {args.output_dir}/{name}_events.json")

    frames = build_timeline(events)
    generate_animation(frames, f"{args.output_dir}/{name}_routed.gif",
                      f"{name.title()} - Routed Messages", args.fps)


if __name__ == "__main__":
    main()
