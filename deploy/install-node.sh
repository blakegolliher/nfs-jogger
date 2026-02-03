#!/bin/bash
#
# nfs-jogger Node Installation Script
#
# Usage: ./install-node.sh [binary_path]
#
# This script:
# 1. Creates the directory structure
# 2. Installs the binary and Python module
# 3. Creates a template configuration
# 4. Installs systemd services
#

set -e

INSTALL_DIR="/opt/nfs-jogger"
BINARY_PATH="${1:-./target/release/nfs-jogger}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1"
    exit 1
}

# Check if running as root
if [ "$EUID" -ne 0 ]; then
    error "This script must be run as root (sudo)"
fi

# Check binary exists
if [ ! -f "$BINARY_PATH" ]; then
    error "Binary not found: $BINARY_PATH"
fi

info "Installing nfs-jogger to $INSTALL_DIR"

# Create directory structure
info "Creating directories..."
mkdir -p "$INSTALL_DIR/bin"
mkdir -p "$INSTALL_DIR/etc"
mkdir -p "$INSTALL_DIR/python"

# Install binary
info "Installing binary..."
cp "$BINARY_PATH" "$INSTALL_DIR/bin/nfs-jogger"
chmod +x "$INSTALL_DIR/bin/nfs-jogger"

# Install Python module
info "Installing Python module..."
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -d "$SCRIPT_DIR/../python" ]; then
    cp -r "$SCRIPT_DIR/../python/"* "$INSTALL_DIR/python/"
elif [ -d "./python" ]; then
    cp -r ./python/* "$INSTALL_DIR/python/"
else
    warn "Python module not found, skipping (required for VAST DB output)"
fi

# Create config if it doesn't exist
if [ ! -f "$INSTALL_DIR/etc/nfs-jogger.toml" ]; then
    info "Creating configuration template..."
    cat > "$INSTALL_DIR/etc/nfs-jogger.toml" << 'EOF'
# nfs-jogger Configuration
# Edit this file for your environment

[kafka]
# Kafka broker addresses (comma-separated)
brokers = "kafka1:9092,kafka2:9092,kafka3:9092"

# Consumer group ID - all workers share this
group_id = "nfs-jogger"

# Uncomment for authenticated Kafka
# security_protocol = "SASL_SSL"
# sasl_mechanism = "SCRAM-SHA-256"
# sasl_username = "your-username"
# Password via env: KAFKA_SASL_PASSWORD

# Uncomment if using custom CA
# ssl_ca_location = "/etc/ssl/certs/kafka-ca.pem"

[vastdb]
# VAST DB endpoint URL
endpoint = "https://vastdb.example.com"

# Access key (secret key via env: VASTDB_SECRET_KEY)
access_key = "your-access-key"

# Target database and table
database = "nfs_scan"
table = "filesystem"

[discovery]
# Maximum files per bundle
max_paths = 2000

# Maximum total size per bundle
max_bytes = "2TB"

# Seconds of idle before termination
idle_timeout_secs = 30

[worker]
# Retry attempts for failed bundles
max_retries = 3

# Initial retry backoff (ms)
retry_backoff_ms = 1000

[nfs]
# Operation timeout (seconds)
timeout_secs = 30

# Retry count for NFS operations
retries = 3
EOF
    warn "Configuration created at $INSTALL_DIR/etc/nfs-jogger.toml"
    warn "Edit this file before starting services!"
fi

# Create environment file if it doesn't exist
if [ ! -f "$INSTALL_DIR/etc/nfs-jogger.env" ]; then
    info "Creating environment file template..."
    cat > "$INSTALL_DIR/etc/nfs-jogger.env" << 'EOF'
# nfs-jogger Environment Variables
# Edit this file with your credentials

# Kafka SASL password (if using SASL auth)
# KAFKA_SASL_PASSWORD=your-kafka-password

# VAST DB secret key
# VASTDB_SECRET_KEY=your-vastdb-secret-key

# Python path for vastdb_writer
PYTHONPATH=/opt/nfs-jogger/python

# NFS URL for discovery (set this!)
# NFS_URL=nfs://server/export

# Number of workers per service
WORKERS=4
EOF
    chmod 600 "$INSTALL_DIR/etc/nfs-jogger.env"
    warn "Environment file created at $INSTALL_DIR/etc/nfs-jogger.env"
    warn "Edit this file to add credentials!"
fi

# Install systemd services
info "Installing systemd services..."
if [ -f "$SCRIPT_DIR/nfs-jogger-discover.service" ]; then
    cp "$SCRIPT_DIR/nfs-jogger-discover.service" /etc/systemd/system/
elif [ -f "./deploy/nfs-jogger-discover.service" ]; then
    cp ./deploy/nfs-jogger-discover.service /etc/systemd/system/
fi

if [ -f "$SCRIPT_DIR/nfs-jogger-work.service" ]; then
    cp "$SCRIPT_DIR/nfs-jogger-work.service" /etc/systemd/system/
elif [ -f "./deploy/nfs-jogger-work.service" ]; then
    cp ./deploy/nfs-jogger-work.service /etc/systemd/system/
fi

systemctl daemon-reload

# Create symlink for convenience
info "Creating /usr/local/bin symlink..."
ln -sf "$INSTALL_DIR/bin/nfs-jogger" /usr/local/bin/nfs-jogger

# Verify installation
info "Verifying installation..."
if "$INSTALL_DIR/bin/nfs-jogger" --version 2>/dev/null || "$INSTALL_DIR/bin/nfs-jogger" --help >/dev/null 2>&1; then
    info "Binary installed successfully"
else
    warn "Binary may not be working correctly"
fi

# Check Python module
if PYTHONPATH="$INSTALL_DIR/python" python3 -c "import nfs_jogger.vastdb_writer" 2>/dev/null; then
    info "Python module installed successfully"
else
    warn "Python module not working - install vastdb: pip3 install vastdb pyarrow"
fi

echo ""
echo "=========================================="
info "Installation complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "  1. Edit $INSTALL_DIR/etc/nfs-jogger.toml"
echo "  2. Edit $INSTALL_DIR/etc/nfs-jogger.env (add credentials)"
echo "  3. Create Kafka topics (run once from any node):"
echo "     nfs-jogger admin create-topics --partitions 16 --replication 3"
echo "  4. Start discovery:"
echo "     nfs-jogger discover nfs://server/export --workers 4"
echo "  5. Start workers:"
echo "     nfs-jogger work --workers 4 --continuous"
echo ""
echo "Or use systemd:"
echo "  systemctl start nfs-jogger-discover"
echo "  systemctl start nfs-jogger-work"
echo ""
