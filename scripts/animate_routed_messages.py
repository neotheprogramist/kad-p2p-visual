#!/usr/bin/env python3
"""Generate matplotlib animations of Kademlia-routed message propagation from P2P network logs."""

import argparse, json, re, subprocess, sys, time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import matplotlib.animation as animation
import matplotlib.patches as mpatches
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
    status: str = "in_flight"  # in_flight, delivered, failed
    path: list[str] = field(default_factory=list)
    completed_edges: list[tuple[str, str]] = field(default_factory=list)  # Edges already traversed

@dataclass
class AnimationFrame:
    """Single animation frame showing one hop."""
    timestamp: datetime
    nodes: dict[str, dict]
    network_edges: set[tuple[str, str]]  # Actual network topology edges
    active_hop: tuple[str, str, int] | None  # (from, to, msg_id) - current hop being animated
    messages: dict[int, MessageState]  # All message states with their completed paths
    event_description: str  # What's happening in this frame


def parse_logs(log_text: str, container: str) -> list[dict]:
    """Extract JSON visualization events from container logs."""
    events = []
    for line in log_text.split("\n"):
        clean = re.sub(r"\x1b\[[0-9;]*m", "", line)  # Remove ANSI codes
        if '{"event_type"' in clean:
            try:
                event = json.loads(clean[clean.find('{"event_type"'):])
                event["_container"] = container
                events.append(event)
            except json.JSONDecodeError:
                pass
    return events


def http_request(port: int, path: str, method: str = "GET", data: dict | None = None, host: str = "localhost"):
    """Make an HTTP request to a peer."""
    import urllib.request
    try:
        req = urllib.request.Request(f"http://{host}:{port}{path}", method=method)
        if data:
            req.add_header("Content-Type", "application/json")
            req.data = json.dumps(data).encode()
        with urllib.request.urlopen(req, timeout=5) as r:
            body = r.read()
            return json.loads(body) if body else {"status": "ok"}
    except Exception:
        return None


def trigger_routed_messages(base_port: int, num_peers: int, delay_between_messages: float = 0.5) -> int:
    """Trigger routed messages systematically - one message at a time for clear visualization.

    Pattern: peer1 → peer2, peer1 → peer3, ..., peer2 → peer1, peer2 → peer3, ...
    Each message is sent with a delay to allow the path to be visualized before the next.
    """
    # First, discover peer IDs
    peers = []
    for i in range(num_peers):
        port = base_port + i
        info = http_request(port, "/info")
        if info and info.get("peer_id"):
            peers.append((port, info["peer_id"], info.get("container", f"peer{i+1}")))

    if len(peers) < 2:
        print(f"  Only {len(peers)} peers discovered, need at least 2")
        return 0

    print(f"  Discovered {len(peers)} peers:")
    for port, pid, name in peers:
        print(f"    [{port}] {name}")

    messages_sent = 0
    total_messages = len(peers) * (len(peers) - 1)

    # Send messages systematically: from each peer to every other peer, one at a time
    print(f"  Sending {total_messages} messages (one at a time)...")
    for sender_port, sender_id, sender_name in peers:
        for receiver_port, receiver_id, receiver_name in peers:
            if sender_port != receiver_port:
                messages_sent += 1
                msg = f"msg_{messages_sent}_{sender_name}_to_{receiver_name}"
                print(f"    [{messages_sent}/{total_messages}] {sender_name} → {receiver_name}")

                result = http_request(sender_port, "/send", "POST", {
                    "destination": receiver_id,
                    "message": msg
                })

                if not result:
                    print(f"      FAILED to send!")

                # Wait between messages so each path can be visualized
                time.sleep(delay_between_messages)

    print(f"  Sent {messages_sent} routed messages")
    return messages_sent


def collect_logs(compose_file: str, duration: float = 10.0, trigger_messages: bool = True, message_delay: float = 0.5) -> list[dict]:
    """Run topology containers and collect all logs."""
    import yaml
    with open(compose_file) as f:
        compose_data = yaml.safe_load(f)
        services = list(compose_data.get("services", {}).keys())
    project = Path(compose_file).resolve().parent.name

    # Extract base port from first service
    base_port = 10000
    first_svc = list(compose_data.get("services", {}).values())[0]
    if first_svc and "ports" in first_svc:
        port_mapping = first_svc["ports"][0]
        if isinstance(port_mapping, str):
            base_port = int(port_mapping.split(":")[0])

    print(f"Starting {len(services)} containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "up", "-d"], capture_output=True)

    # Wait for network to stabilize
    stabilize_time = 5.0
    print(f"Waiting {stabilize_time:.1f}s for network to stabilize...")
    time.sleep(stabilize_time)

    if trigger_messages:
        print("Triggering routed messages systematically...")
        trigger_routed_messages(base_port, len(services), delay_between_messages=message_delay)

    # Wait a bit more for final message propagation
    print("Waiting 2s for final message delivery...")
    time.sleep(2.0)

    print("Collecting logs...")
    all_events = []
    for svc in services:
        result = subprocess.run(["podman", "logs", f"{project}_{svc}_1"], capture_output=True, text=True)
        events = parse_logs(result.stdout + result.stderr, svc)
        all_events.extend(events)
        print(f"  {svc}: {len(events)} events")

    print("Stopping containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "down"], capture_output=True)
    all_events.sort(key=lambda e: e.get("timestamp", ""))
    print(f"Total: {len(all_events)} events")
    return all_events


def build_timeline(events: list[dict], step_ms: int = 100) -> list[AnimationFrame]:
    """Build animation frames - one frame per message hop for progressive visualization."""
    if not events:
        return []

    # Parse timestamps
    for e in events:
        try:
            e["_ts"] = datetime.fromisoformat(e.get("timestamp", "").replace("Z", "+00:00"))
        except ValueError:
            e["_ts"] = datetime.now()

    # Separate network formation events from message routing events
    network_events = [e for e in events if e.get("event_type") in ("node_start", "peer_connected", "peer_disconnected")]
    message_events = [e for e in events if e.get("event_type", "").startswith("routed_message")]

    if not message_events:
        print("No routed message events found")
        return []

    # Build node map and network edges from formation events
    nodes: dict[str, dict] = {}
    container_to_peer: dict[str, str] = {}
    network_edges: set[tuple[str, str]] = set()

    def make_edge(a: str, b: str) -> tuple[str, str]:
        return (a, b) if a < b else (b, a)

    for e in network_events:
        etype = e.get("event_type", "")
        pid, container = e.get("peer_id", ""), e.get("_container", "")
        if etype == "node_start" and pid:
            nodes[pid] = {"peer_id": pid, "container": container}
            container_to_peer[container] = pid
        elif etype == "peer_connected" and pid:
            src = container_to_peer.get(container)
            if src and pid != src:
                network_edges.add(make_edge(src, pid))
        elif etype == "peer_disconnected" and pid:
            src = container_to_peer.get(container)
            if src:
                network_edges.discard(make_edge(src, pid))

    def find_source(container: str) -> str | None:
        return container_to_peer.get(container)

    print(f"Network: {len(nodes)} nodes, {len(network_edges)} edges")

    # Track message states across all events
    messages: dict[int, MessageState] = {}
    frames: list[AnimationFrame] = []

    # Process each message event and create a frame for each hop
    for e in message_events:
        etype = e.get("event_type", "")
        container = e.get("_container", "")
        timestamp = e["_ts"]

        if etype == "routed_message_forwarded":
            msg_id = e.get("message_id", 0)
            next_hop = e.get("next_hop", "")
            hops = e.get("hops", 0)
            src = find_source(container)

            if src and next_hop:
                # Get or create message state
                if msg_id not in messages:
                    messages[msg_id] = MessageState(
                        message_id=msg_id, source=src, destination="?",
                        current_hop=src, hops=0, path=[src], completed_edges=[]
                    )

                msg = messages[msg_id]
                prev_hop = msg.current_hop

                # Create frame showing this hop in progress
                src_container = nodes.get(prev_hop, {}).get("container", prev_hop[:8])
                dst_container = nodes.get(next_hop, {}).get("container", next_hop[:8])
                frames.append(AnimationFrame(
                    timestamp=timestamp,
                    nodes=dict(nodes),
                    network_edges=set(network_edges),
                    active_hop=(prev_hop, next_hop, msg_id),
                    messages={mid: MessageState(
                        m.message_id, m.source, m.destination, m.current_hop,
                        m.hops, m.status, list(m.path), list(m.completed_edges)
                    ) for mid, m in messages.items()},
                    event_description=f"Msg {msg_id}: {src_container} → {dst_container}"
                ))

                # Update message state after frame creation
                msg.completed_edges.append((prev_hop, next_hop))
                msg.current_hop = next_hop
                msg.hops = hops
                msg.path.append(next_hop)

        elif etype == "routed_message_received":
            msg_id = e.get("message_id", 0)
            source = e.get("source", "")
            hops = e.get("hops", 0)
            dest = find_source(container)

            if msg_id in messages:
                msg = messages[msg_id]
                msg.status = "delivered"
                msg.destination = dest or msg.destination
                msg.hops = hops
            else:
                # Message received without seeing forwards (direct delivery)
                messages[msg_id] = MessageState(
                    message_id=msg_id, source=source, destination=dest or "?",
                    current_hop=dest or "?", hops=hops, status="delivered",
                    path=[source, dest] if dest else [source],
                    completed_edges=[(source, dest)] if source and dest else []
                )

            # Create frame for delivery
            dest_container = nodes.get(dest or "", {}).get("container", (dest or "?")[:8])
            frames.append(AnimationFrame(
                timestamp=timestamp,
                nodes=dict(nodes),
                network_edges=set(network_edges),
                active_hop=None,
                messages={mid: MessageState(
                    m.message_id, m.source, m.destination, m.current_hop,
                    m.hops, m.status, list(m.path), list(m.completed_edges)
                ) for mid, m in messages.items()},
                event_description=f"Msg {msg_id}: DELIVERED to {dest_container} ({hops} hops)"
            ))

        elif etype == "routed_message_failed":
            msg_id = e.get("message_id", 0)
            reason = e.get("reason", "unknown")
            if msg_id in messages:
                messages[msg_id].status = f"failed: {reason}"

            # Create frame for failure
            frames.append(AnimationFrame(
                timestamp=timestamp,
                nodes=dict(nodes),
                network_edges=set(network_edges),
                active_hop=None,
                messages={mid: MessageState(
                    m.message_id, m.source, m.destination, m.current_hop,
                    m.hops, m.status, list(m.path), list(m.completed_edges)
                ) for mid, m in messages.items()},
                event_description=f"Msg {msg_id}: FAILED - {reason}"
            ))

    print(f"Created {len(frames)} animation frames from {len(message_events)} message events")
    return frames


def generate_animation(frames: list[AnimationFrame], output: str, title: str = "Routed Messages", fps: int = 10) -> None:
    """Generate matplotlib animation of routed message propagation with progressive paths."""
    if not frames:
        print("No frames to animate")
        return

    plt.style.use("dark_background")
    fig, (ax_graph, ax_stats) = plt.subplots(1, 2, figsize=(16, 9), gridspec_kw={"width_ratios": [3, 1]})
    fig.patch.set_facecolor("#0d1117")

    colors: Any = plt.get_cmap("tab10")(np.linspace(0, 1, 10))
    pos_cache: dict = {}
    color_map: dict = {}

    # Pre-compute node positions using first frame
    if frames[0].nodes:
        G_init = nx.Graph()
        for pid in frames[0].nodes:
            G_init.add_node(pid)
        pos_cache = nx.spring_layout(G_init, k=2, iterations=200)

    def animate(frame_idx: int) -> list:
        frame = frames[frame_idx]
        ax_graph.clear()
        ax_stats.clear()
        ax_graph.set_facecolor("#161b22")
        ax_stats.set_facecolor("#161b22")

        # Build node graph (no edges - we draw paths manually)
        G = nx.Graph()
        for pid, info in frame.nodes.items():
            G.add_node(pid, **info)
            if pid not in color_map:
                color_map[pid] = colors[len(color_map) % len(colors)]

        if G.nodes():
            # Use cached positions for stability
            pos = pos_cache if pos_cache else nx.spring_layout(G, k=2, iterations=100)

            # Draw network topology edges as dim background (actual connections)
            for a, b in frame.network_edges:
                if a in pos and b in pos:
                    x1, y1 = pos[a]
                    x2, y2 = pos[b]
                    ax_graph.plot([x1, x2], [y1, y2], color="#30363d", lw=2, alpha=0.4, zorder=1)

            # Draw completed path edges for all messages with clear directional arrows
            for msg in frame.messages.values():
                for from_node, to_node in msg.completed_edges:
                    if from_node in pos and to_node in pos:
                        x1, y1 = pos[from_node]
                        x2, y2 = pos[to_node]
                        # Different colors based on message status
                        if msg.status == "delivered":
                            edge_color = "#238636"  # Green for delivered
                            alpha = 0.8
                        elif "failed" in msg.status:
                            edge_color = "#da3633"  # Red for failed
                            alpha = 0.6
                        else:
                            edge_color = "#58a6ff"  # Blue for in-flight completed hops
                            alpha = 0.7
                        # Draw clear directional arrow with visible arrowhead
                        ax_graph.annotate("", xy=(x2, y2), xytext=(x1, y1),
                                         arrowprops=dict(arrowstyle="-|>", color=edge_color, lw=2.5, alpha=alpha,
                                                        connectionstyle="arc3,rad=0.15",
                                                        mutation_scale=15, shrinkA=15, shrinkB=15))

            # Draw the active hop (bright orange with animated pulse effect)
            if frame.active_hop:
                from_node, to_node, msg_id = frame.active_hop
                if from_node in pos and to_node in pos:
                    x1, y1 = pos[from_node]
                    x2, y2 = pos[to_node]
                    # Outer glow for the arrow path
                    ax_graph.annotate("", xy=(x2, y2), xytext=(x1, y1),
                                     arrowprops=dict(arrowstyle="-", color="#f0883e", lw=8, alpha=0.3,
                                                    connectionstyle="arc3,rad=0.15"))
                    # Main arrow with large, clear arrowhead
                    ax_graph.annotate("", xy=(x2, y2), xytext=(x1, y1),
                                     arrowprops=dict(arrowstyle="-|>", color="#f0883e", lw=4,
                                                    connectionstyle="arc3,rad=0.15",
                                                    mutation_scale=25, shrinkA=15, shrinkB=15))
                    # Highlight source node (sending)
                    ax_graph.scatter(*pos[from_node], s=1200, c="#f0883e", alpha=0.5, marker='o')
                    # Highlight destination node (receiving)
                    ax_graph.scatter(*pos[to_node], s=1000, c="#f0883e", alpha=0.4, marker='o')

            # Highlight delivered message destinations (green glow)
            for msg in frame.messages.values():
                if msg.status == "delivered" and msg.destination in pos:
                    ax_graph.scatter(*pos[msg.destination], s=1200, c="#238636", alpha=0.5)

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

        # Stats panel
        ax_stats.axis("off")

        # Count message states
        in_flight = sum(1 for m in frame.messages.values() if m.status == "in_flight")
        delivered = sum(1 for m in frame.messages.values() if m.status == "delivered")
        failed = sum(1 for m in frame.messages.values() if "failed" in m.status)

        stats_text = (
            f"MESSAGE STATS\n\n"
            f"In Flight: {in_flight}\n"
            f"Delivered: {delivered}\n"
            f"Failed: {failed}\n"
            f"Total: {len(frame.messages)}\n\n"
            f"NETWORK\n"
            f"Nodes: {len(frame.nodes)}\n\n"
            f"CURRENT EVENT\n{frame.event_description}\n\n"
            f"TIME\n{frame.timestamp.strftime('%H:%M:%S.%f')[:-3]}"
        )
        ax_stats.text(0.1, 0.95, stats_text, transform=ax_stats.transAxes, fontsize=10,
                     color="#c9d1d9", va="top", fontfamily="monospace")

        # Legend
        legend_patches = [
            mpatches.Patch(facecolor="#f0883e", edgecolor="white", label="Active Hop"),
            mpatches.Patch(facecolor="#58a6ff", edgecolor="white", label="In-Flight Path"),
            mpatches.Patch(facecolor="#238636", edgecolor="white", label="Delivered"),
            mpatches.Patch(facecolor="#da3633", edgecolor="white", label="Failed"),
        ]
        ax_stats.legend(handles=legend_patches, loc="lower left", framealpha=0.8,
                       facecolor="#21262d", edgecolor="#30363d")
        plt.tight_layout()
        return []

    print(f"Generating animation with {len(frames)} frames...")
    anim = animation.FuncAnimation(fig, animate, frames=len(frames), interval=1000 // fps, blit=False)
    out = output if output.endswith(".gif") else output + ".gif"
    anim.save(out, writer="pillow", fps=fps, dpi=100)
    plt.close()
    print(f"Animation saved to {out}")


def run_topology(compose_file: str, output_dir: str, duration: float = 10.0, fps: int = 10) -> tuple[str, bool]:
    """Run topology and generate routed message animation."""
    name = Path(compose_file).stem
    print(f"\n{'='*60}\n{name.upper()} TOPOLOGY - ROUTED MESSAGES\n{'='*60}")

    events = collect_logs(compose_file, duration)
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    with open(f"{output_dir}/{name}_events.json", "w") as f:
        json.dump(events, f, indent=2, default=str)
    print(f"Events saved to {output_dir}/{name}_events.json")

    states = build_timeline(events, step_ms=100)
    print(f"Built {len(states)} timeline states")

    # Count routed message events
    msg_events = sum(1 for e in events if e.get("event_type", "").startswith("routed_message"))
    print(f"Found {msg_events} routed message events")

    generate_animation(states, f"{output_dir}/{name}_routed.gif", f"{name.title()} - Routed Messages", fps=fps)
    return name, msg_events > 0


def main() -> None:
    p = argparse.ArgumentParser(description="Generate animations of Kademlia-routed message propagation")
    p.add_argument("compose_files", nargs="*", help="Compose files to test")
    p.add_argument("-o", "--output-dir", default="animations", help="Output directory")
    p.add_argument("-d", "--duration", type=float, default=10.0, help="Test duration (seconds)")
    p.add_argument("--fps", type=int, default=1, help="Animation FPS")
    p.add_argument("--from-json", help="Generate from existing JSON events file")
    args = p.parse_args()

    if args.from_json:
        with open(args.from_json) as f:
            events = json.load(f)
        name = Path(args.from_json).stem.replace("_events", "")
        Path(args.output_dir).mkdir(parents=True, exist_ok=True)
        generate_animation(build_timeline(events), f"{args.output_dir}/{name}_routed.gif",
                          f"{name.title()} - Routed Messages", args.fps)
        return

    compose_files = args.compose_files or sorted(Path("topologies").glob("*.yaml"))
    if not compose_files:
        print("No compose files found")
        sys.exit(1)

    results = [run_topology(str(cf), args.output_dir, args.duration, args.fps) for cf in compose_files]
    print(f"\n{'='*60}\nSUMMARY\n{'='*60}")
    for name, ok in results:
        print(f"  {name}: {'OK' if ok else 'NO ROUTED MESSAGES'}")


if __name__ == "__main__":
    main()
