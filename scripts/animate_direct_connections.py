#!/usr/bin/env python3
"""Generate matplotlib animations of direct TCP/UDP connections from P2P network logs."""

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
class NetworkState:
    """Network state at a point in time."""
    timestamp: datetime
    nodes: dict[str, dict] = field(default_factory=dict)
    edges: set[tuple[str, str]] = field(default_factory=set)
    events: list[dict] = field(default_factory=list)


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


def collect_logs(compose_file: str, duration: float = 10.0) -> list[dict]:
    """Run topology containers and collect all logs."""
    import yaml
    with open(compose_file) as f:
        services = list(yaml.safe_load(f).get("services", {}).keys())
    project = Path(compose_file).resolve().parent.name

    print(f"Starting {len(services)} containers...")
    subprocess.run(["podman", "compose", "-f", compose_file, "up", "-d"], capture_output=True)
    print(f"Waiting {duration}s for network activity...")
    time.sleep(duration)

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


def build_timeline(events: list[dict], step_ms: int = 100) -> list[NetworkState]:
    """Build network state timeline from direct connection events."""
    if not events:
        return []

    # Parse timestamps
    for e in events:
        try:
            e["_ts"] = datetime.fromisoformat(e.get("timestamp", "").replace("Z", "+00:00"))
        except ValueError:
            e["_ts"] = datetime.now()

    start, end = min(e["_ts"] for e in events), max(e["_ts"] for e in events)
    current = NetworkState(timestamp=start)
    states, idx = [], 0

    def find_source(container: str) -> str | None:
        return next((nid for nid, info in current.nodes.items() if info.get("container") == container), None)

    def make_edge(a: str, b: str) -> tuple[str, str]:
        return (a, b) if a < b else (b, a)

    t, step = start.timestamp(), step_ms / 1000.0
    while t <= end.timestamp() + step:
        # Apply events up to this time
        while idx < len(events) and events[idx]["_ts"].timestamp() <= t:
            e, etype = events[idx], events[idx].get("event_type", "")
            pid, container = e.get("peer_id", ""), e.get("_container", "")

            if etype == "node_start" and pid:
                current.nodes[pid] = {"peer_id": pid, "container": container, "total_peers": 0}
            elif etype == "peer_connected" and (src := find_source(container)) and pid and src != pid:
                # Direct TCP/UDP connection established
                current.edges.add(make_edge(src, pid))
                # Update peer count
                if src in current.nodes:
                    current.nodes[src]["total_peers"] = e.get("total_peers", len(current.edges))
            elif etype == "peer_disconnected" and (src := find_source(container)) and pid:
                # Direct connection lost
                current.edges.discard(make_edge(src, pid))
                if src in current.nodes:
                    current.nodes[src]["total_peers"] = e.get("total_peers", max(0, len(current.edges)))
            elif etype == "direct_connection_upgrade" and (src := find_source(container)) and pid:
                # Relay connection upgraded to direct - ensure edge exists
                current.edges.add(make_edge(src, pid))

            current.events.append(e)
            idx += 1

        states.append(NetworkState(
            timestamp=datetime.fromtimestamp(t, tz=start.tzinfo),
            nodes=dict(current.nodes), edges=set(current.edges), events=list(current.events[-10:])
        ))
        t += step

    return states


def generate_animation(states: list[NetworkState], output: str, title: str = "Direct Connections", fps: int = 10) -> None:
    """Generate matplotlib animation of direct connections from timeline states."""
    if not states:
        print("No states to animate")
        return

    plt.style.use("dark_background")
    fig, (ax_graph, ax_stats) = plt.subplots(1, 2, figsize=(16, 9), gridspec_kw={"width_ratios": [3, 1]})
    fig.patch.set_facecolor("#0d1117")

    colors: Any = plt.get_cmap("tab10")(np.linspace(0, 1, 10))
    pos_cache: dict = {}
    color_map: dict = {}

    def animate(frame: int) -> list:
        nonlocal pos_cache
        state = states[frame]
        ax_graph.clear()
        ax_stats.clear()
        ax_graph.set_facecolor("#161b22")
        ax_stats.set_facecolor("#161b22")

        # Build and layout graph
        G = nx.Graph()
        for pid, info in state.nodes.items():
            G.add_node(pid, **info)
            if pid not in color_map:
                color_map[pid] = colors[len(color_map) % len(colors)]
        for a, b in state.edges:
            if a in G and b in G:
                G.add_edge(a, b)

        if G.nodes():
            pos = nx.spring_layout(G, pos=pos_cache or None, k=2, iterations=50 if pos_cache else 100)
            pos_cache = pos

            if G.edges():
                # Blue solid lines for direct TCP/UDP connections
                nx.draw_networkx_edges(G, pos, ax=ax_graph, edge_color="#58a6ff", width=2.5, alpha=0.8)
            nx.draw_networkx_nodes(G, pos, ax=ax_graph, node_color=[color_map.get(n, colors[0]) for n in G],
                                   node_size=800, edgecolors="white", linewidths=2)
            labels = {n: f":{state.nodes[n].get('container', n[:8])}" for n in G}
            nx.draw_networkx_labels(G, pos, labels=labels, ax=ax_graph, font_size=9, font_color="white")

        ax_graph.set_xlim(-1.5, 1.5)
        ax_graph.set_ylim(-1.5, 1.5)
        ax_graph.axis("off")
        elapsed = (state.timestamp - states[0].timestamp).total_seconds()
        ax_graph.set_title(f"{title}\nFrame {frame+1}/{len(states)} | +{elapsed:.1f}s", fontsize=14, color="#58a6ff")

        # Stats panel
        ax_stats.axis("off")
        recent = "\n".join(f"  {e.get('event_type', '?')[:18]}" for e in state.events[-6:])
        ax_stats.text(0.1, 0.95, f"CONNECTION STATS\n\nNodes: {len(state.nodes)}\nConnections: {len(state.edges)}\n\n"
                      f"TIME\n{state.timestamp.strftime('%H:%M:%S.%f')[:-3]}\n\nRECENT EVENTS\n{recent}",
                      transform=ax_stats.transAxes, fontsize=10, color="#c9d1d9", va="top", fontfamily="monospace")

        legend: Any = [mpatches.Patch(facecolor=color_map.get(p, colors[0]), edgecolor="white",
                                      label=f":{info.get('container', p[:8])}")
                       for p, info in list(state.nodes.items())[:6]]
        if legend:
            ax_stats.legend(handles=legend, loc="lower left", framealpha=0.8, facecolor="#21262d", edgecolor="#30363d")
        plt.tight_layout()
        return []

    print(f"Generating animation with {len(states)} frames...")
    anim = animation.FuncAnimation(fig, animate, frames=len(states), interval=1000 // fps, blit=False)
    out = output if output.endswith(".gif") else output + ".gif"
    anim.save(out, writer="pillow", fps=fps, dpi=100)
    plt.close()
    print(f"Animation saved to {out}")


def run_topology(compose_file: str, output_dir: str, duration: float = 10.0, fps: int = 10) -> tuple[str, bool]:
    """Run topology and generate log-based animation of direct connections."""
    name = Path(compose_file).stem
    print(f"\n{'='*60}\n{name.upper()} TOPOLOGY - DIRECT CONNECTIONS\n{'='*60}")

    events = collect_logs(compose_file, duration)
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    with open(f"{output_dir}/{name}_events.json", "w") as f:
        json.dump(events, f, indent=2, default=str)
    print(f"Events saved to {output_dir}/{name}_events.json")

    states = build_timeline(events, step_ms=100)
    print(f"Built {len(states)} timeline states")
    generate_animation(states, f"{output_dir}/{name}_direct.gif", f"{name.title()} - Direct Connections", fps=fps)
    return name, len(events) > 0


def main() -> None:
    p = argparse.ArgumentParser(description="Generate animations of direct TCP/UDP connections from P2P network logs")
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
        generate_animation(build_timeline(events), f"{args.output_dir}/{name}_direct.gif", f"{name.title()} - Direct Connections", args.fps)
        return

    compose_files = args.compose_files or sorted(Path("topologies").glob("*.yaml"))
    if not compose_files:
        print("No compose files found")
        sys.exit(1)

    results = [run_topology(str(cf), args.output_dir, args.duration, args.fps) for cf in compose_files]
    print(f"\n{'='*60}\nSUMMARY\n{'='*60}")
    for name, ok in results:
        print(f"  {name}: {'OK' if ok else 'FAILED'}")


if __name__ == "__main__":
    main()
