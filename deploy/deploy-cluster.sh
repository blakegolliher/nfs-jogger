#!/bin/bash
#
# Deploy nfs-jogger to Multiple Nodes
#
# Usage: ./deploy-cluster.sh node1 node2 node3 ...
#
# Prerequisites:
# - SSH access to all nodes (key-based auth recommended)
# - Binary built: cargo build --release
#

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
BINARY="$PROJECT_DIR/target/release/nfs-jogger"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

info() { echo -e "${GREEN}[INFO]${NC} $1"; }
warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
error() { echo -e "${RED}[ERROR]${NC} $1"; exit 1; }

if [ $# -eq 0 ]; then
    echo "Usage: $0 node1 [node2] [node3] ..."
    echo ""
    echo "Example: $0 worker1.example.com worker2.example.com worker3.example.com"
    exit 1
fi

# Check binary exists
if [ ! -f "$BINARY" ]; then
    error "Binary not found at $BINARY - run 'cargo build --release' first"
fi

NODES=("$@")

info "Deploying nfs-jogger to ${#NODES[@]} nodes: ${NODES[*]}"

# Create a temporary tarball with everything needed
TMPDIR=$(mktemp -d)
TARBALL="$TMPDIR/nfs-jogger-deploy.tar.gz"

info "Creating deployment package..."
tar -czf "$TARBALL" \
    -C "$PROJECT_DIR" \
    target/release/nfs-jogger \
    python/ \
    deploy/install-node.sh \
    deploy/nfs-jogger-discover.service \
    deploy/nfs-jogger-work.service \
    nfs-jogger.toml.example

for node in "${NODES[@]}"; do
    echo ""
    info "===== Deploying to $node ====="

    # Copy tarball
    info "Copying files to $node..."
    scp "$TARBALL" "${node}:/tmp/nfs-jogger-deploy.tar.gz"

    # Extract and install
    info "Installing on $node..."
    ssh "$node" "
        set -e
        cd /tmp
        rm -rf nfs-jogger-deploy
        mkdir nfs-jogger-deploy
        tar -xzf nfs-jogger-deploy.tar.gz -C nfs-jogger-deploy
        cd nfs-jogger-deploy
        sudo bash deploy/install-node.sh target/release/nfs-jogger
        rm -rf /tmp/nfs-jogger-deploy /tmp/nfs-jogger-deploy.tar.gz
    "

    info "Deployed to $node successfully"
done

# Cleanup
rm -rf "$TMPDIR"

echo ""
info "=========================================="
info "Deployment complete to all ${#NODES[@]} nodes!"
info "=========================================="
echo ""
echo "Next steps on each node:"
echo "  1. Edit /opt/nfs-jogger/etc/nfs-jogger.toml"
echo "  2. Edit /opt/nfs-jogger/etc/nfs-jogger.env"
echo ""
echo "Then run (once from any node):"
echo "  nfs-jogger admin create-topics --partitions 16 --replication 3"
echo ""
echo "Start discovery on all nodes:"
echo "  nfs-jogger discover nfs://server/export --workers 4"
echo ""
