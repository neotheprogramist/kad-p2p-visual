# kad-p2p-visual

P2P network visualization with libp2p. Demonstrates Kademlia DHT, GossipSub, NAT traversal with relay and hole punching.

## Architecture

```
                +------------------------------------------+
                |        INTERNET (10.0.0.0/24)            |
                |   +-----------+   +-----------+          |
                |   | bootstrap |   | bootstrap |          |
                |   |    .10    |   |    .11    |          |
                +---+-----+-----+---+-----+-----+----------+
                          |               |
                     +----+----+     +----+----+
                     | gateway |     | gateway |  (NAT)
                     +----+----+     +----+----+
                          |               |
                   +------+------+ +------+------+
                   |   home1     | |   home2     |
                   | 192.168.1.x | | 192.168.2.x |
                   |   peer1     | |   peer2     |
                   +-------------+ +-------------+
```

## Quick Start

```bash
# Build containers
podman build -t localhost/kad-peer .
podman build -t localhost/nat-gateway configs/frr/

# Generate topology (mesh, star, ring, line, tree, clusters)
python3 scripts/generate_topology.py mesh -n 5 -o topologies/mesh.yaml

# Run and animate
python3 scripts/animate_kademlia.py topologies/mesh.yaml -o animations

# Or run manually
podman compose -f topologies/mesh.yaml up -d
sleep 10
python3 scripts/test_topology.py -n 6 --base-port 10000
podman compose -f topologies/mesh.yaml down
```

## Scripts

| Script | Purpose |
|--------|---------|
| `generate_topology.py` | Generate compose files with NAT infrastructure |
| `animate_kademlia.py` | Visualize Kademlia DHT routing (purple dashed) |
| `animate_direct_connections.py` | Visualize direct connections (blue solid) |
| `animate_routed_messages.py` | Visualize Kademlia-routed messages |
| `test_topology.py` | Test discovery, connectivity, messaging |

## HTTP API

| Endpoint | Description |
|----------|-------------|
| `GET /healthz` | Health check |
| `GET /info` | Peer ID and stats |
| `GET /peers` | Connected peers |
| `POST /publish` | Publish to GossipSub |
| `POST /send` | Send Kademlia-routed message |
| `GET /events` | Visualization events |

## Development

```bash
cargo build --release
cargo test
RUST_LOG=info cargo run --bin peer
```

## License

MIT
