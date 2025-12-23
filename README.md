# kad-p2p-visual

A P2P network visualization tool built with libp2p. Demonstrates Kademlia DHT, GossipSub pub/sub, and mDNS peer discovery with animated network topology visualizations.

## Features

- **libp2p networking**: Kademlia DHT, GossipSub, mDNS, Relay, AutoNAT, DCUTR
- **HTTP API**: Health checks, peer info, message publishing, event collection
- **Topology generator**: Create mesh, star, ring, line, tree, and cluster topologies
- **Animation generators**: Visualize Kademlia DHT routing and direct connections from container logs

## Prerequisites

- **Rust** 1.80+ (edition 2024)
- **Python** 3.10+
- **Podman** with compose plugin (or Docker)

## Quick Start

### 1. Build the peer image

```bash
podman build -t localhost/kad-peer .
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

### 3. Run and generate animations

Two animation scripts are available:

**Kademlia DHT Routing** (virtual connections in DHT routing table):
```bash
python3 scripts/animate_kademlia.py topologies/mesh.yaml -o animations
```

**Direct Connections** (actual TCP/UDP connections):
```bash
python3 scripts/animate_direct_connections.py topologies/mesh.yaml -o animations
```

Both scripts will:
1. Start the containers
2. Wait for network activity (10 seconds by default)
3. Collect JSON visualization events from logs
4. Generate an animated GIF showing network formation

Output:
- `animations/mesh_events.json` - Raw event data
- `animations/mesh_kademlia.gif` - Kademlia DHT routing visualization (purple dashed lines)
- `animations/mesh_direct.gif` - Direct connections visualization (blue solid lines)

### 4. Generate from existing events

```bash
# Kademlia DHT routing
python3 scripts/animate_kademlia.py --from-json animations/mesh_events.json -o animations

# Direct connections
python3 scripts/animate_direct_connections.py --from-json animations/mesh_events.json -o animations
```

### 5. Test topology connectivity

```bash
# Start containers manually
podman compose -f topologies/mesh.yaml up -d

# Run tests (peer discovery, connectivity, message propagation)
python3 scripts/test_topology.py -n 5 --base-port 10000 -o results.json

# Stop containers
podman compose -f topologies/mesh.yaml down
```

The test verifies that messages sent from each peer are received by all other peers.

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
│   ├── animate_kademlia.py          # Kademlia DHT routing animation
│   ├── animate_direct_connections.py # Direct TCP/UDP connections animation
│   ├── generate_topology.py         # Compose file generator
│   └── test_topology.py             # HTTP API tester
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

### Animation Generators

Both animation scripts share the same CLI options:

```bash
python3 scripts/animate_kademlia.py --help           # Kademlia DHT
python3 scripts/animate_direct_connections.py --help  # Direct connections
```

| Option | Default | Description |
|--------|---------|-------------|
| `compose_files` | topologies/*.yaml | Compose files to process |
| `-o, --output-dir` | animations | Output directory |
| `-d, --duration` | 10.0 | Container runtime (seconds) |
| `--fps` | 1 | Animation frame rate |
| `--from-json` | - | Generate from existing events file |

| Script | Events Used | Visual Style | Output Suffix |
|--------|-------------|--------------|---------------|
| `animate_kademlia.py` | `kademlia_routing_updated`, `peer_pruned` | Purple dashed lines | `_kademlia.gif` |
| `animate_direct_connections.py` | `peer_connected`, `peer_disconnected` | Blue solid lines | `_direct.gif` |

### Topology Tester

```bash
python3 scripts/test_topology.py --help
```

| Option | Default | Description |
|--------|---------|-------------|
| `-n, --num-peers` | - | Number of peers (required) |
| `--base-port` | 10000 | Starting HTTP port |
| `--host` | localhost | Host address |
| `-o, --output` | - | Output JSON file |
| `--discover-only` | false | Only run peer discovery |
| `--wait` | 0 | Wait seconds before testing |

Tests performed:
- **Discovery**: Check all peers are healthy via `/healthz`
- **Connectivity**: Verify each peer has expected number of connections
- **Message propagation**: Send from each peer, verify all others receive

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
{"event_type":"node_start","peer_id":"12D3Koo...","timestamp":"..."}
{"event_type":"peer_connected","peer_id":"12D3Koo...","addr":"...","xor_distance":"abc...","timestamp":"..."}
{"event_type":"peer_disconnected","peer_id":"12D3Koo...","reason":"timeout","timestamp":"..."}
{"event_type":"kademlia_routing_updated","peer_id":"12D3Koo...","is_new_peer":true,"bucket_index":5,"timestamp":"..."}
{"event_type":"peer_pruned","peer_id":"12D3Koo...","reason":"bucket_full","timestamp":"..."}
{"event_type":"gossipsub_message","topic":"kad-p2p-visual","source":"12D3Koo...","timestamp":"..."}
{"event_type":"direct_connection_upgrade","peer_id":"12D3Koo...","timestamp":"..."}
```

| Event Type | Description | Used By |
|------------|-------------|---------|
| `node_start` | Node started with peer ID | Both |
| `peer_connected` | Direct TCP/UDP connection established | `animate_direct_connections.py` |
| `peer_disconnected` | Direct connection lost | `animate_direct_connections.py` |
| `kademlia_routing_updated` | Peer added to DHT routing table | `animate_kademlia.py` |
| `peer_pruned` | Peer removed from DHT routing table | `animate_kademlia.py` |
| `gossipsub_message` | Message received on pub/sub topic | Stats only |
| `direct_connection_upgrade` | Relay connection upgraded to direct | `animate_direct_connections.py` |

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

# Generate topology files
for topo in mesh star ring line tree clusters; do
    python3 scripts/generate_topology.py $topo -n 5 -o topologies/$topo.yaml
done

# Generate both Kademlia and direct connection animations
python3 scripts/animate_kademlia.py topologies/*.yaml -o animations
python3 scripts/animate_direct_connections.py topologies/*.yaml -o animations
```

This produces for each topology:
- `{name}_events.json` - Raw event data
- `{name}_kademlia.gif` - Kademlia DHT routing table visualization
- `{name}_direct.gif` - Direct TCP/UDP connection visualization

## License

MIT
