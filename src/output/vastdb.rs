//! VAST DB writer using Python subprocess
//!
//! Communicates with a Python subprocess that handles the actual
//! VAST DB writes using the vastdb Python module.

use crate::error::{Result, VastDbError, VastDbResult};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tracing::{debug, error, info};

/// Response from the Python writer
#[derive(Debug, Deserialize)]
struct WriterResponse {
    status: String,
    #[serde(default)]
    count: Option<usize>,
    #[serde(default)]
    error: Option<String>,
}

/// VAST DB writer that communicates with a Python subprocess
pub struct VastDbWriter {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl VastDbWriter {
    /// Create a new VAST DB writer
    ///
    /// Spawns a Python subprocess that handles the actual VAST DB operations.
    pub async fn new(
        endpoint: &str,
        access_key: &str,
        database: &str,
        table: &str,
    ) -> VastDbResult<Self> {
        // Get secret key from environment
        let secret_key = std::env::var("VASTDB_SECRET_KEY").map_err(|_| {
            VastDbError::AuthFailed("VASTDB_SECRET_KEY environment variable not set".into())
        })?;

        // Spawn Python subprocess
        let mut child = Command::new("python3")
            .arg("-m")
            .arg("nfs_jogger.vastdb_writer")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| VastDbError::SubprocessError(e.to_string()))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| VastDbError::SubprocessError("Failed to get stdin".into()))?;

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| VastDbError::SubprocessError("Failed to get stdout".into()))?;

        let mut writer = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
        };

        // Send initialization config
        let config = serde_json::json!({
            "endpoint": endpoint,
            "access_key": access_key,
            "secret_key": secret_key,
            "database": database,
            "table": table,
        });

        writer.send_command(&config).await?;

        // Wait for ready response
        let response = writer.read_response().await?;
        if response.status != "ready" {
            return Err(VastDbError::ConnectionFailed {
                endpoint: endpoint.to_string(),
                reason: response.error.unwrap_or_else(|| "Unknown error".into()),
            });
        }

        info!("VAST DB writer connected to {}", endpoint);

        Ok(writer)
    }

    /// Write a batch of entries to VAST DB
    pub async fn write_batch(&mut self, entries: &[serde_json::Value]) -> VastDbResult<usize> {
        let command = serde_json::json!({
            "action": "write",
            "entries": entries,
        });

        self.send_command(&command).await?;

        let response = self.read_response().await?;

        if response.status == "ok" {
            Ok(response.count.unwrap_or(entries.len()))
        } else {
            Err(VastDbError::WriteFailed(
                response.error.unwrap_or_else(|| "Unknown error".into()),
            ))
        }
    }

    /// Close the writer gracefully
    pub async fn close(mut self) -> VastDbResult<()> {
        let command = serde_json::json!({
            "action": "close",
        });

        self.send_command(&command).await?;

        // Wait for process to exit
        let _ = self.child.wait().await;

        info!("VAST DB writer closed");

        Ok(())
    }

    async fn send_command(&mut self, cmd: &serde_json::Value) -> VastDbResult<()> {
        let mut line = serde_json::to_string(cmd)
            .map_err(|e| VastDbError::IpcError(e.to_string()))?;
        line.push('\n');

        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| VastDbError::IpcError(e.to_string()))?;

        self.stdin
            .flush()
            .await
            .map_err(|e| VastDbError::IpcError(e.to_string()))?;

        Ok(())
    }

    async fn read_response(&mut self) -> VastDbResult<WriterResponse> {
        let mut line = String::new();

        self.stdout
            .read_line(&mut line)
            .await
            .map_err(|e| VastDbError::IpcError(e.to_string()))?;

        if line.is_empty() {
            return Err(VastDbError::SubprocessError(
                "Subprocess closed unexpectedly".into(),
            ));
        }

        let response: WriterResponse = serde_json::from_str(&line)
            .map_err(|e| VastDbError::IpcError(format!("Invalid response: {}", e)))?;

        Ok(response)
    }
}

impl Drop for VastDbWriter {
    fn drop(&mut self) {
        // Try to kill the subprocess if it's still running
        let _ = self.child.start_kill();
    }
}
