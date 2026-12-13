//! uncursed: a "meta model" in front of an inference router.
//!
//! The client (Claude Code or any Anthropic Messages client) sends its full history on every turn. The proxy keeps
//! that history in SQLite, compacts old parts in the background on a second box, and sends the backend a rewritten
//! conversation: `[system + tools + the log tool][user: reminders · compacted state][raw tail]`.
//! Every message of a session is also in a plain file, its log.md. The model reads it with one hidden tool that the
//! proxy runs itself, in a sandbox: a shell (`log_shell`), or Python (`log_python`) behind a knob. The model is
//! told where the log is and which of its lines starts the part still in view, and nothing about when to look.

pub mod app;
pub mod canon;
pub mod compactor;
pub mod config;
pub mod logfile;
pub mod plan;
pub mod proxy;
pub mod replay;
pub mod sandbox;
pub mod sse;
pub mod store;
pub mod view;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// One JSON object per line on stdout (the request log / event log).
pub fn log(mut line: serde_json::Value) {
    if let Some(obj) = line.as_object_mut() {
        obj.insert("ts".into(), serde_json::Value::from(now_ms()));
    }
    println!("{line}");
}
