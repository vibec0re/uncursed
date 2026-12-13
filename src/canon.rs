//! Canonical messages, prefix hashes, fingerprints, size estimates and text rendering.
//!
//! Measured on 226 consecutive request pairs of real Claude Code traffic: after normalising (string content ==
//! one text block, `cache_control` removed, whitespace-only text blocks removed) 223 requests extend the previous
//! one exactly; the rest are retries or a new thread. Claude Code resends an assistant reply with the same
//! non-blank text and tool_use ids it was streamed with (it drops whitespace-only text blocks).

use serde_json::{Map, Value, json};
use sha1::{Digest, Sha1};

/// Content blocks of a message: string content becomes one text block.
pub fn blocks(msg: &Value) -> Vec<Value> {
    match msg.get("content") {
        Some(Value::String(s)) => vec![json!({"type": "text", "text": s})],
        Some(Value::Array(a)) => a.clone(),
        _ => Vec::new(),
    }
}

pub fn role(msg: &Value) -> &str {
    msg.get("role").and_then(Value::as_str).unwrap_or("")
}

fn strip_cache_control(v: &Value) -> Value {
    match v {
        Value::Array(a) => Value::Array(a.iter().map(strip_cache_control).collect()),
        Value::Object(o) => {
            let mut out = Map::new();
            for (k, x) in o {
                if k != "cache_control" {
                    out.insert(k.clone(), strip_cache_control(x));
                }
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn is_blank_text(b: &Value) -> bool {
    b.get("type").and_then(Value::as_str) == Some("text") && b.get("text").and_then(Value::as_str).is_none_or(|t| t.trim().is_empty())
}

/// `{role, content: [blocks]}` with the representation differences removed.
pub fn canonical(msg: &Value) -> Value {
    let content: Vec<Value> = blocks(msg).iter().filter(|b| !is_blank_text(b)).map(strip_cache_control).collect();
    json!({"role": role(msg), "content": content})
}

/// 16 hex characters identifying a string (conversation keys).
pub fn short_hash(s: &str) -> String {
    sha_hex(&[s.as_bytes()])[..16].to_string()
}

fn sha_hex(parts: &[&[u8]]) -> String {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    hex::encode(&h.finalize()[..12])
}

/// 32 hex characters identifying a client's API key (cursed mode): the first 16 bytes of the SHA-1 of its text. The
/// text itself is kept nowhere.
pub fn key_hash(key: &[u8]) -> String {
    let mut h = Sha1::new();
    h.update(key);
    hex::encode(&h.finalize()[..16])
}

/// `chain[k]` identifies the prefix `messages[0..k]`; `chain[0]` is the empty prefix. Length is n + 1.
pub fn chain(messages: &[Value]) -> Vec<String> {
    let mut out = Vec::with_capacity(messages.len() + 1);
    out.push(String::from("root"));
    for m in messages {
        let prev = out.last().cloned().unwrap_or_default();
        out.push(chain_next(&prev, m));
    }
    out
}

/// The entry of the chain after `prev` for the message `m`: what `chain` gives the prefix that ends with it.
pub fn chain_next(prev: &str, m: &Value) -> String {
    sha_hex(&[prev.as_bytes(), b"\n", canonical(m).to_string().as_bytes()])
}

/// Identity of an assistant message as the client will send it back: non-blank text and tool_use ids, in order.
pub fn fingerprint_blocks(content: &[Value]) -> String {
    let mut items = Vec::new();
    for b in content {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                let t = b.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if !t.is_empty() {
                    items.push(json!(["t", t]));
                }
            }
            Some("tool_use") => items.push(json!(["u", b.get("id"), b.get("name")])),
            _ => {}
        }
    }
    sha_hex(&[Value::Array(items).to_string().as_bytes()])
}

pub fn fingerprint(msg: &Value) -> String {
    fingerprint_blocks(&blocks(msg))
}

/// Text of a tool_result's content (string or blocks; images become a marker).
pub fn tool_result_text(b: &Value) -> String {
    match b.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| match x.get("type").and_then(Value::as_str) {
                Some("text") => x.get("text").and_then(Value::as_str).unwrap_or("").to_string(),
                Some(t) => format!("[{t}]"),
                None => String::new(),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// Characters that count towards the prompt (same idea as thor-router's estimator).
pub fn msg_chars(msg: &Value) -> usize {
    let mut n = 8;
    for b in blocks(msg) {
        n += 4;
        match b.get("type").and_then(Value::as_str) {
            Some("text") => n += b.get("text").and_then(Value::as_str).map_or(0, str::len),
            Some("thinking") => n += b.get("thinking").and_then(Value::as_str).map_or(0, str::len),
            Some("redacted_thinking") => n += b.get("data").and_then(Value::as_str).map_or(0, str::len) / 4,
            Some("tool_use") => {
                n += b.get("name").and_then(Value::as_str).map_or(0, str::len);
                n += b.get("input").map_or(0, |i| i.to_string().len());
            }
            Some("tool_result") => n += tool_result_text(&b).len(),
            _ => {}
        }
    }
    n
}

pub fn tokens(chars: usize, chars_per_token: f64) -> usize {
    (chars as f64 / chars_per_token).ceil() as usize
}

/// System prompt + tool definitions of a request body.
pub fn system_tools_chars(body: &Value) -> usize {
    let sys = match body.get("system") {
        Some(Value::String(s)) => s.len(),
        Some(Value::Array(a)) => a.iter().filter_map(|b| b.get("text").and_then(Value::as_str)).map(str::len).sum(),
        _ => 0,
    };
    sys + body.get("tools").map_or(0, |t| t.to_string().len())
}

/// `<system-reminder>…</system-reminder>` and nothing else.
pub fn is_reminder(text: &str) -> bool {
    let t = text.trim();
    t.starts_with("<system-reminder>") && t.ends_with("</system-reminder>")
}

/// Text of a role=system message inside `messages`.
pub fn system_message_text(msg: &Value) -> String {
    blocks(msg).iter().filter_map(|b| b.get("text").and_then(Value::as_str)).collect::<Vec<_>>().join("\n")
}

fn cut_middle(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let head = floor_char(s, max * 2 / 3);
    let tail_start = ceil_char(s, s.len() - (max - head));
    format!("{}\n[… {} characters cut …]\n{}", &s[..head], tail_start - head, &s[tail_start..])
}

fn floor_char(s: &str, mut i: usize) -> usize {
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn ceil_char(s: &str, mut i: usize) -> usize {
    while i < s.len() && !s.is_char_boundary(i) {
        i += 1;
    }
    i
}

#[derive(Debug, Clone, Copy)]
pub struct Render {
    /// Cut tool results (and tool inputs) to this many characters; 0 = no limit.
    pub max_result_chars: usize,
    pub thinking: bool,
    /// Replace verbatim-kept reminders / inline system messages by a marker.
    pub hide_reminders: bool,
}

impl Render {
    pub const FULL: Render = Render { max_result_chars: 0, thinking: true, hide_reminders: false };
    /// How a message is rendered for log.md.
    pub const STORED: Render = Render { max_result_chars: 200_000, ..Render::FULL };
}

/// Plain-text form of one message, as the compactor's input has it.
pub fn render(msg: &Value, idx: usize, opt: Render) -> String {
    let mut out = format!("#{idx} {}\n", role(msg));
    render_into(&mut out, msg, opt);
    out
}

/// `render` without its first line ("#idx role"): log.md writes a header line of its own.
pub fn render_body(msg: &Value, opt: Render) -> String {
    let mut out = String::new();
    render_into(&mut out, msg, opt);
    out
}

fn render_into(out: &mut String, msg: &Value, opt: Render) {
    let lim = |s: &str| if opt.max_result_chars > 0 { cut_middle(s, opt.max_result_chars) } else { s.to_string() };
    if role(msg) == "system" {
        if opt.hide_reminders {
            out.push_str("[system message, kept verbatim elsewhere]\n");
        } else {
            out.push_str(&system_message_text(msg));
            out.push('\n');
        }
        return;
    }
    for b in blocks(msg) {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                let t = b.get("text").and_then(Value::as_str).unwrap_or("");
                if t.trim().is_empty() {
                    continue;
                }
                if opt.hide_reminders && is_reminder(t) {
                    out.push_str("[system reminder, kept verbatim elsewhere]\n");
                } else {
                    out.push_str(&lim(t));
                    out.push('\n');
                }
            }
            Some("thinking") => {
                if opt.thinking {
                    let t = b.get("thinking").and_then(Value::as_str).unwrap_or("");
                    if !t.trim().is_empty() {
                        out.push_str(&format!("[thinking] {}\n", lim(t)));
                    }
                }
            }
            Some("tool_use") => {
                let name = b.get("name").and_then(Value::as_str).unwrap_or("?");
                let input = b.get("input").map(Value::to_string).unwrap_or_default();
                out.push_str(&format!("→ {name}: {}\n", lim(&input)));
            }
            Some("tool_result") => {
                let err = if b.get("is_error").and_then(Value::as_bool) == Some(true) { " (error)" } else { "" };
                out.push_str(&format!("← result{err}: {}\n", lim(&tool_result_text(&b))));
            }
            Some("image") => out.push_str("[image]\n"),
            Some(other) => out.push_str(&format!("[{other}]\n")),
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_and_block_forms_hash_the_same() {
        let a = json!({"role": "system", "content": "be concise"});
        let b = json!({"role": "system", "content": [{"type": "text", "text": "be concise", "cache_control": {"type": "ephemeral"}}]});
        assert_eq!(chain(&[a])[1], chain(&[b])[1]);
    }

    #[test]
    fn fingerprint_ignores_blank_text_and_thinking() {
        let streamed = json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "hmm", "signature": "x"},
            {"type": "text", "text": "\n\nNow applying.\n\n"},
            {"type": "tool_use", "id": "t1", "name": "Edit", "input": {}},
            {"type": "text", "text": "\n"},
            {"type": "tool_use", "id": "t2", "name": "Bash", "input": {}}]});
        let echoed = json!({"role": "assistant", "content": [
            {"type": "text", "text": "\n\nNow applying.\n\n"},
            {"type": "tool_use", "id": "t1", "name": "Edit", "input": {"x": 1}},
            {"type": "tool_use", "id": "t2", "name": "Bash", "input": {}}]});
        assert_eq!(fingerprint(&streamed), fingerprint(&echoed));
    }

    #[test]
    fn chain_differs_on_content() {
        let a = chain(&[json!({"role": "user", "content": "hi"})]);
        let b = chain(&[json!({"role": "user", "content": "ho"})]);
        assert_ne!(a[1], b[1]);
        assert_eq!(a[0], b[0]);
    }

    /// The hash a turn's reply is stored under is the one the chain gives it once a request brings it back.
    #[test]
    fn one_step_of_the_chain() {
        let msgs = [json!({"role": "user", "content": "hi"}), json!({"role": "assistant", "content": [{"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}}]})];
        let c = chain(&msgs);
        assert_eq!(chain_next(&c[1], &msgs[1]), c[2]);
        assert_eq!(chain_next(&c[0], &msgs[0]), c[1]);
        assert_eq!(chain_next(&c[1], &json!({"role": "assistant", "content": "hello"})), c[2], "the canonical form");
        assert_ne!(chain_next(&c[1], &json!({"role": "assistant", "content": "hello, changed"})), c[2]);
    }

    #[test]
    fn the_hash_of_a_key() {
        // SHA-1 of "abc" is a9993e364706816aba3e25717850c26c9cd0d89d: its first 32 hex digits
        assert_eq!(key_hash(b"abc"), "a9993e364706816aba3e25717850c26c");
        assert_eq!(key_hash(b"").len(), 32);
        assert_ne!(key_hash(b"abc"), key_hash(b"abd"));
    }

    #[test]
    fn render_cuts_long_results() {
        let long = "x".repeat(10_000);
        let m = json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "a", "content": long}]});
        let r = render(&m, 3, Render { max_result_chars: 600, thinking: false, hide_reminders: true });
        assert!(r.starts_with("#3 user\n← result: "));
        assert!(r.len() < 800);
        assert!(r.contains("characters cut"));
    }

    #[test]
    fn reminders_detected() {
        assert!(is_reminder("  <system-reminder>\nx\n</system-reminder>\n"));
        assert!(!is_reminder("<system-reminder>x</system-reminder> and more"));
    }
}
