//! The `wolf-mcp` MCP server: newline-delimited JSON-RPC 2.0 over stdio
//! (`docs/roadmap.md` Phase 4). Hand-rolled like the rest of the stack — the protocol
//! surface used is small: `initialize`, `ping`, `tools/list`, `tools/call`, and client
//! notifications (ignored). Tool definitions and handlers live in [`tools`].
//!
//! Protocol shapes verified against the MCP spec (specification/2025-06-18, server
//! tools): responses carry `result` or `error`, never both; notifications (no `id`)
//! get no answer; tool execution failures are results with `isError: true`, protocol
//! failures are JSON-RPC errors. The `protocolVersion` is echoed back when the client
//! offers one (the server uses no versioned features), else we report our own.

mod tools;

use std::io::{self, BufRead, Write};

use serde_json::{Value, json};

pub use tools::Context;

/// The spec version reported when the client does not name one.
const PROTOCOL_VERSION: &str = "2025-06-18";

/// Serves one stdio session until EOF on stdin.
pub fn run_stdio(ctx: &Context) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut input = stdin.lock();
    let mut output = stdout.lock();
    run_io(ctx, &mut input, &mut output)
}

/// The transport loop: one JSON message per line in, at most one out.
fn run_io(ctx: &Context, input: &mut impl BufRead, output: &mut impl Write) -> io::Result<()> {
    let mut out = io::BufWriter::new(output);
    let mut line = String::new();
    loop {
        line.clear();
        if input.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(response) = dispatch(ctx, trimmed) {
            serde_json::to_writer(&mut out, &response)?;
            out.write_all(b"\n")?;
            out.flush()?;
        }
    }
}

/// Answers one message; `None` for notifications and malformed-but-ignorable messages.
fn dispatch(ctx: &Context, line: &str) -> Option<Value> {
    let request: Value = match serde_json::from_str(line) {
        Ok(request) => request,
        Err(error) => {
            return Some(json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": format!("parse error: {error}") },
            }));
        }
    };
    let id = request.get("id").cloned();
    let method = request.get("method").and_then(Value::as_str);
    // No `id` means a notification (`notifications/initialized`, ...) — never answered.
    let id = id?;
    let Some(method) = method else {
        return Some(error(id, -32600, "invalid request: no method"));
    };
    let params = request.get("params").cloned().unwrap_or(Value::Null);
    let result = match method {
        "initialize" => Ok(initialize(&params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tools::definitions() })),
        "tools/call" => call(ctx, &params),
        _ => Err((-32601, format!("method not found: {method}"))),
    };
    Some(match result {
        Ok(value) => json!({ "jsonrpc": "2.0", "id": id, "result": value }),
        Err((code, message)) => error(id, code, &message),
    })
}

/// The initialize handshake: echo the client's version (we use no versioned features),
/// declare the tools capability, name ourselves.
fn initialize(params: &Value) -> Value {
    let requested = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": requested,
        "capabilities": { "tools": {} },
        "serverInfo": { "name": "wolf-mcp", "version": env!("CARGO_PKG_VERSION") },
        "instructions": "Mr. Wolf .NET memory observability: read-only telemetry and heap \
                         analysis tools, plus a guarded `take_snapshot` action. Small, \
                         summarized outputs by default; narrow ranges for detail.",
    })
}

/// `tools/call`: protocol errors become JSON-RPC errors; execution errors become
/// `isError` results (MCP spec, error handling).
fn call(ctx: &Context, params: &Value) -> Result<Value, (i32, String)> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| (-32602, "invalid params: no tool name".to_owned()))?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    match tools::call(ctx, name, &arguments) {
        Ok(text) => Ok(json!({
            "content": [{ "type": "text", "text": text }],
            "isError": false,
        })),
        Err(tools::ToolError::NotFound(tool)) => Err((-32602, format!("unknown tool: {tool}"))),
        Err(tools::ToolError::Invalid(message)) => Err((-32602, message)),
        Err(tools::ToolError::Execution(message)) => Ok(json!({
            "content": [{ "type": "text", "text": message }],
            "isError": true,
        })),
    }
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A context over an empty temp dir; the runtime keeps the IPC handle valid.
    fn test_context() -> (tempfile::TempDir, tokio::runtime::Runtime, Context) {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let ctx = Context::open(dir.path(), dir.path(), runtime.handle().clone());
        (dir, runtime, ctx)
    }

    fn call_json(ctx: &Context, request: &Value) -> Value {
        dispatch(ctx, &serde_json::to_string(request).expect("json")).expect("answered")
    }

    #[test]
    fn initialize_echoes_and_declares_tools() {
        let (_dir, _rt, ctx) = test_context();
        let response = call_json(
            &ctx,
            &json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        );
        let result = &response["result"];
        assert_eq!(result["protocolVersion"], "2025-03-26");
        assert_eq!(result["serverInfo"]["name"], "wolf-mcp");
        assert!(result["capabilities"]["tools"].is_object());
    }

    #[test]
    fn tools_are_listed_and_callable() {
        let (_dir, _rt, ctx) = test_context();
        let list = call_json(
            &ctx,
            &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        );
        let tools = list["result"]["tools"].as_array().expect("tools array");
        assert!(
            tools.len() >= 10,
            "expected the full tool set, got {}",
            tools.len()
        );
        assert!(tools.iter().all(|tool| tool["inputSchema"].is_object()));

        let call = call_json(
            &ctx,
            &json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": { "name": "list_targets", "arguments": {} }
            }),
        );
        assert_eq!(call["result"]["isError"], false);
    }

    #[test]
    fn unknown_tool_and_bad_json_are_protocol_errors() {
        let (_dir, _rt, ctx) = test_context();
        let response = call_json(
            &ctx,
            &json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": { "name": "nope", "arguments": {} }
            }),
        );
        assert_eq!(response["error"]["code"], -32602);

        let broken = dispatch(&ctx, "{not json").expect("parse error answered");
        assert_eq!(broken["error"]["code"], -32700);
        let missing_method = call_json(&ctx, &json!({"jsonrpc": "2.0", "id": 5}));
        assert_eq!(missing_method["error"]["code"], -32600);
    }

    #[test]
    fn notifications_get_no_answer() {
        let (_dir, _rt, ctx) = test_context();
        assert!(
            dispatch(
                &ctx,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#
            )
            .is_none()
        );
    }

    #[test]
    fn tool_execution_failures_are_iserror_results() {
        let (_dir, _rt, ctx) = test_context();
        let call = call_json(
            &ctx,
            &json!({
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": { "name": "snapshot_summary", "arguments": { "file": "nope.briefcase" } }
            }),
        );
        assert_eq!(call["result"]["isError"], true);
        let text = call["result"]["content"][0]["text"].as_str().expect("text");
        assert!(text.contains("nope.briefcase"), "{text}");
    }

    #[test]
    fn run_io_serves_a_session() {
        let (_dir, _rt, ctx) = test_context();
        let mut input: &[u8] = concat!(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
            "\n",
        )
        .as_bytes();
        let mut output = Vec::new();
        run_io(&ctx, &mut input, &mut output).expect("session");
        let text = String::from_utf8(output).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("wolf-mcp"));
        assert!(lines[1].contains("list_targets"));
    }
}
