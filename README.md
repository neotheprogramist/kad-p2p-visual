# kad-p2p-visual

A P2P network visualization tool built with libp2p. Demonstrates Kademlia DHT, GossipSub pub/sub, and mDNS peer discovery with animated network topology visualizations.

## Features

- **libp2p networking**: Kademlia DHT, GossipSub, mDNS, Relay, AutoNAT, DCUTR
- **HTTP API**: Health checks, peer info, message publishing, event collection
- **Topology generator**: Create mesh, star, ring, line, tree, and cluster topologies
- **Animation generator**: Visualize network formation from container logs

## Prerequisites

- **Rust** 1.80+ (edition 2024)
- **Python** 3.10+
- **Podman** with compose plugin (or Docker)

## Quick Start

### 1. Build the peer image

```bash
podman build -t kad-peer .
```

### 2. Generate a topology

```bash
python3 scripts/generate_topology.py mesh -n 5 -o topologies/mesh.yaml
```

Available topologies:
| Topology | Description |
|----------|-------------|
| `mesh` | All peers on same network, full mDNS discovery |
| `star` | Central hub connects to all spokes |
| `ring` | Circular chain, each peer sees 2 neighbors |
| `line` | Linear chain from peer1 to peerN |
| `tree` | Binary tree structure |
| `clusters` | Grouped peers with bridge connections |

### 3. Run and generate animation

```bash
python3 scripts/animate_from_logs.py topologies/mesh.yaml -d 15 -o animations
```

This will:
1. Start the containers
2. Wait for network activity (15 seconds)
3. Collect JSON visualization events from logs
4. Generate an animated GIF showing network formation

Output:
- `animations/mesh_events.json` - Raw event data
- `animations/mesh.gif` - Animated visualization

### 4. Generate from existing events

```bash
python3 scripts/animate_from_logs.py --from-json animations/mesh_events.json -o animations
```

## Project Structure

```
kad-p2p-visual/
├── crates/
│   ├── peer/              # Peer node binary with HTTP API
│   │   └── src/
│   │       ├── api/       # Axum HTTP routes
│   │       └── bin/peer.rs
│   └── shared/            # Shared networking library
│       └── src/
│           └── network/   # libp2p behaviour, config, events
├── scripts/
│   ├── animate_from_logs.py   # Log-based animation generator
│   ├── generate_topology.py   # Compose file generator
│   └── test_topology.py       # HTTP API tester
├── Dockerfile             # Multi-stage build for peer binary
└── requirements.txt       # Python dependencies
```

## CLI Options

### Peer Binary

```bash
peer --help
```

| Option | Env | Default | Description |
|--------|-----|---------|-------------|
| `-l, --listen-addr` | `LISTEN_ADDR` | `/ip4/0.0.0.0/udp/0/quic-v1` | libp2p listen address |
| `--http-addr` | `HTTP_ADDR` | `0.0.0.0:8080` | HTTP API address |
| `-b, --bootstrap-peers` | `BOOTSTRAP_PEERS` | - | Comma-separated bootstrap multiaddrs |
| `--max-connections` | `MAX_CONNECTIONS` | `50` | Maximum peer connections |
| `--k-bucket-size` | `K_BUCKET_SIZE` | `20` | Kademlia K value |
| `--topic` | `TOPIC` | `kad-p2p-visual` | GossipSub topic |

### Topology Generator

```bash
python3 scripts/generate_topology.py --help
```

| Option | Default | Description |
|--------|---------|-------------|
| `topology` | - | mesh, star, ring, line, tree, clusters |
| `-n, --peers` | 5 | Number of peers |
| `-o, --output` | compose.yaml | Output file path |
| `--base-port` | 10000 | Starting HTTP port |
| `--cluster-size` | 3 | Peers per cluster (clusters only) |

### Animation Generator

```bash
python3 scripts/animate_from_logs.py --help
```

| Option | Default | Description |
|--------|---------|-------------|
| `compose_files` | topologies/*.yaml | Compose files to process |
| `-o, --output-dir` | animations | Output directory |
| `-d, --duration` | 10.0 | Container runtime (seconds) |
| `--fps` | 10 | Animation frame rate |
| `--from-json` | - | Generate from existing events file |

## HTTP API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/healthz` | GET | Health check |
| `/info` | GET | Peer ID and connection count |
| `/peers` | GET | Connected peer list |
| `/publish` | POST | Publish message to GossipSub |
| `/events` | GET | Collected visualization events |

## Visualization Events

The peer binary emits JSON events to stdout for visualization:

```json
{"event_type":"node_start","peer_id":"12D3Koo...","timestamp":"2024-..."}
{"event_type":"peer_connected","peer_id":"12D3Koo...","xor_distance":"abc...","timestamp":"..."}
{"event_type":"peer_disconnected","peer_id":"12D3Koo...","reason":"timeout","timestamp":"..."}
{"event_type":"gossipsub_message","topic":"kad-p2p-visual","source":"12D3Koo...","timestamp":"..."}
```

## Development

### Build locally

```bash
cargo build --release
```

### Run tests

```bash
cargo test
```

### Run single peer

```bash
RUST_LOG=info cargo run --bin peer
```

### Install Python dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Example: Generate All Topologies

```bash
mkdir -p topologies animations

for topo in mesh star ring line tree clusters; do
    python3 scripts/generate_topology.py $topo -n 5 -o topologies/$topo.yaml
done

python3 scripts/animate_from_logs.py topologies/*.yaml -d 15 -o animations
```

## License

MIT
