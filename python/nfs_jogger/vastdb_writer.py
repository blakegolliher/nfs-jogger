#!/usr/bin/env python3
"""VAST Database writer subprocess for nfs-jogger.

This module runs as a subprocess, communicating with the Rust parent process
via JSON-over-stdin/stdout. It handles the actual VAST Database operations
using the vastdb Python SDK.

Protocol:
1. Parent sends JSON config on startup
2. Child responds with {"status": "ready"} or {"status": "error", "error": "..."}
3. Parent sends {"action": "write", "entries": [...]}
4. Child responds with {"status": "ok", "count": N} or {"status": "error", "error": "..."}
5. Parent sends {"action": "close"} to terminate
"""

import json
import sys
from datetime import datetime
from typing import Any, Optional

import pyarrow as pa

try:
    import vastdb
    VASTDB_AVAILABLE = True
except ImportError:
    VASTDB_AVAILABLE = False


def log_error(msg: str) -> None:
    """Log to stderr (visible to parent process)."""
    print(f"[vastdb_writer] {msg}", file=sys.stderr, flush=True)


def send_response(status: str, **kwargs) -> None:
    """Send a JSON response to the parent process."""
    response = {"status": status, **kwargs}
    print(json.dumps(response), flush=True)


def create_schema() -> pa.Schema:
    """Create the Arrow schema for the file metadata table."""
    return pa.schema([
        ("server", pa.string()),
        ("export", pa.string()),
        ("path", pa.string()),
        ("file_type", pa.string()),
        ("size", pa.int64()),
        ("mtime", pa.timestamp("s")),
        ("mode", pa.int32()),
        ("uid", pa.int32()),
        ("gid", pa.int32()),
        ("inode", pa.int64()),
        ("nlink", pa.int32()),
        ("blocks", pa.int64()),
        ("atime", pa.timestamp("s")),
        ("ctime", pa.timestamp("s")),
        ("discovered_at", pa.timestamp("s")),
    ])


def entries_to_table(entries: list[dict], server: str, export: str) -> pa.Table:
    """Convert entry dictionaries to a PyArrow table."""
    now = datetime.utcnow()

    columns = {
        "server": [],
        "export": [],
        "path": [],
        "file_type": [],
        "size": [],
        "mtime": [],
        "mode": [],
        "uid": [],
        "gid": [],
        "inode": [],
        "nlink": [],
        "blocks": [],
        "atime": [],
        "ctime": [],
        "discovered_at": [],
    }

    for entry in entries:
        columns["server"].append(server)
        columns["export"].append(export)
        columns["path"].append(entry.get("path", ""))
        columns["file_type"].append(entry.get("file_type", "unknown"))
        columns["size"].append(entry.get("size", 0))

        # Convert timestamps from Unix seconds
        mtime = entry.get("mtime")
        columns["mtime"].append(datetime.utcfromtimestamp(mtime) if mtime else None)

        columns["mode"].append(entry.get("mode", 0))
        columns["uid"].append(entry.get("uid", 0))
        columns["gid"].append(entry.get("gid", 0))
        columns["inode"].append(entry.get("inode", 0))
        columns["nlink"].append(entry.get("nlink", 1))
        columns["blocks"].append(entry.get("blocks", 0))

        atime = entry.get("atime")
        columns["atime"].append(datetime.utcfromtimestamp(atime) if atime else None)

        ctime = entry.get("ctime")
        columns["ctime"].append(datetime.utcfromtimestamp(ctime) if ctime else None)

        columns["discovered_at"].append(now)

    return pa.Table.from_pydict(columns, schema=create_schema())


class VastDbWriter:
    """Handles VAST Database connection and writes."""

    def __init__(self, endpoint: str, access_key: str, secret_key: str,
                 database: str, table: str):
        self.endpoint = endpoint
        self.database = database
        self.table = table
        self.session = None
        self.tx = None
        self._server = None  # Will be set from first bundle
        self._export = None

        if not VASTDB_AVAILABLE:
            raise RuntimeError("vastdb module not available - install with: pip install vastdb")

        # Connect to VAST DB
        self.session = vastdb.connect(
            endpoint=endpoint,
            access_key_id=access_key,
            secret_access_key=secret_key,
        )

        # Ensure table exists with proper schema
        self._ensure_table()

    def _ensure_table(self) -> None:
        """Ensure the target table exists with the correct schema."""
        with self.session.transaction() as tx:
            bucket = tx.bucket(self.database)
            schema = bucket.schema(self.database)

            # Check if table exists
            existing_tables = [t.name for t in schema.tables()]

            if self.table not in existing_tables:
                log_error(f"Creating table {self.database}.{self.table}")
                schema.create_table(self.table, create_schema())

    def write_batch(self, entries: list[dict]) -> int:
        """Write a batch of entries to VAST DB.

        Uses upsert semantics with (server, export, path) as the key.

        Returns the number of entries written.
        """
        if not entries:
            return 0

        # Extract server/export from first entry or use defaults
        first = entries[0]
        server = first.get("server", self._server or "unknown")
        export = first.get("export", self._export or "/")
        self._server = server
        self._export = export

        # Convert to Arrow table
        table = entries_to_table(entries, server, export)

        # Write to VAST DB
        with self.session.transaction() as tx:
            bucket = tx.bucket(self.database)
            db_table = bucket.schema(self.database).table(self.table)

            # Use insert - VAST DB handles upserts based on primary key
            db_table.insert(table)

        return len(entries)

    def close(self) -> None:
        """Close the connection."""
        if self.session:
            # Session cleanup if needed
            self.session = None


def main() -> None:
    """Main entry point for the writer subprocess."""
    writer: Optional[VastDbWriter] = None

    try:
        # Read configuration from first line
        config_line = sys.stdin.readline()
        if not config_line:
            send_response("error", error="No configuration received")
            return

        config = json.loads(config_line)

        # Extract config values
        endpoint = config.get("endpoint")
        access_key = config.get("access_key")
        secret_key = config.get("secret_key")
        database = config.get("database")
        table = config.get("table")

        if not all([endpoint, access_key, secret_key, database, table]):
            send_response("error", error="Missing required configuration fields")
            return

        # Initialize writer
        try:
            writer = VastDbWriter(endpoint, access_key, secret_key, database, table)
            send_response("ready")
        except Exception as e:
            log_error(f"Failed to initialize: {e}")
            send_response("error", error=str(e))
            return

        # Main command loop
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue

            try:
                cmd = json.loads(line)
            except json.JSONDecodeError as e:
                send_response("error", error=f"Invalid JSON: {e}")
                continue

            action = cmd.get("action")

            if action == "write":
                entries = cmd.get("entries", [])
                try:
                    count = writer.write_batch(entries)
                    send_response("ok", count=count)
                except Exception as e:
                    log_error(f"Write failed: {e}")
                    send_response("error", error=str(e))

            elif action == "close":
                writer.close()
                send_response("ok")
                break

            else:
                send_response("error", error=f"Unknown action: {action}")

    except Exception as e:
        log_error(f"Fatal error: {e}")
        send_response("error", error=str(e))

    finally:
        if writer:
            writer.close()


if __name__ == "__main__":
    main()
