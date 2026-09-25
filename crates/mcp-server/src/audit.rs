use std::time::Instant;

use tracing::info;

#[derive(Debug)]
pub struct AuditSpan {
    tool: String,
    started: Instant,
}

impl AuditSpan {
    pub fn start(tool: &str) -> Self {
        Self {
            tool: tool.to_owned(),
            started: Instant::now(),
        }
    }

    pub fn finish(self, status: &'static str, response_bytes: usize) {
        info!(
            event = "mcp_tool_call",
            tool = self.tool,
            status,
            elapsed_micros = self.started.elapsed().as_micros() as u64,
            response_bytes,
            "MCP tool call completed"
        );
    }
}
