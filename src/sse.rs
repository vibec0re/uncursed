//! Server-sent events: an incremental parser, an encoder, and an accumulator that rebuilds the assistant message of
//! one Anthropic Messages stream (needed to see hidden tool calls and to replay rounds to the backend).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub event: Option<String>,
    pub data: String,
}

#[derive(Default)]
pub struct Parser {
    buf: Vec<u8>,
}

fn find_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < buf.len() && &buf[i..i + 4] == b"\r\n\r\n" {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}

fn parse_event(raw: &[u8]) -> Option<Event> {
    let text = String::from_utf8_lossy(raw);
    let mut event = None;
    let mut data: Vec<String> = Vec::new();
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("event:") {
            event = Some(v.trim().to_string());
        } else if let Some(v) = line.strip_prefix("data:") {
            data.push(v.strip_prefix(' ').unwrap_or(v).to_string());
        }
    }
    (event.is_some() || !data.is_empty()).then(|| Event { event, data: data.join("\n") })
}

impl Parser {
    pub fn push(&mut self, chunk: &[u8]) -> Vec<Event> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some((pos, len)) = find_boundary(&self.buf) {
            let raw: Vec<u8> = self.buf.drain(..pos + len).collect();
            if let Some(ev) = parse_event(&raw[..pos]) {
                out.push(ev);
            }
        }
        out
    }

    pub fn finish(&mut self) -> Vec<Event> {
        let raw = std::mem::take(&mut self.buf);
        parse_event(&raw).into_iter().collect()
    }
}

pub fn encode(data: &Value) -> Bytes {
    let name = data.get("type").and_then(Value::as_str).unwrap_or("message");
    Bytes::from(format!("event: {name}\ndata: {data}\n\n"))
}

#[derive(Debug, Default, Clone)]
struct BlockAcc {
    block: Value,
    json: String,
}

/// One round (one upstream stream) rebuilt from its events.
#[derive(Debug, Default, Clone)]
pub struct Round {
    blocks: BTreeMap<u64, BlockAcc>,
    pub message_start: Option<Value>,
    pub message_delta: Option<Value>,
    pub stopped: bool,
    pub error: Option<Value>,
}

impl Round {
    pub fn on_event(&mut self, v: &Value) {
        let idx = v.get("index").and_then(Value::as_u64).unwrap_or(0);
        match v.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" => self.message_start = v.get("message").cloned(),
            "content_block_start" => {
                let mut block = v.get("content_block").cloned().unwrap_or(json!({}));
                // tool_use input arrives as JSON deltas; the start carries an empty object
                let streamed_input = block.get("type").and_then(Value::as_str) == Some("tool_use");
                if streamed_input {
                    block["input"] = json!({});
                }
                self.blocks.insert(idx, BlockAcc { block, json: String::new() });
            }
            "content_block_delta" => {
                let Some(acc) = self.blocks.get_mut(&idx) else { return };
                let d = v.get("delta").cloned().unwrap_or(json!({}));
                let s = |k: &str| d.get(k).and_then(Value::as_str).unwrap_or("").to_string();
                let mut append = |field: &str, text: String| {
                    let cur = acc.block.get(field).and_then(Value::as_str).unwrap_or("").to_string();
                    acc.block[field] = Value::String(cur + &text);
                };
                match d.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text_delta" => append("text", s("text")),
                    "thinking_delta" => append("thinking", s("thinking")),
                    "signature_delta" => append("signature", s("signature")),
                    "input_json_delta" => acc.json.push_str(&s("partial_json")),
                    _ => {}
                }
            }
            "message_delta" => self.message_delta = Some(v.clone()),
            "message_stop" => self.stopped = true,
            "error" => self.error = Some(v.clone()),
            _ => {}
        }
    }

    /// The assistant content of this round, in block order.
    pub fn content(&self) -> Vec<Value> {
        self.blocks
            .values()
            .map(|a| {
                let mut b = a.block.clone();
                if b.get("type").and_then(Value::as_str) == Some("tool_use") && !a.json.trim().is_empty() {
                    b["input"] = serde_json::from_str(&a.json).unwrap_or_else(|_| json!({"_unparsed": a.json}));
                }
                b
            })
            .collect()
    }

    pub fn stop_reason(&self) -> Option<&str> {
        self.message_delta.as_ref().and_then(|d| d.pointer("/delta/stop_reason")).and_then(Value::as_str)
    }

    pub fn output_tokens(&self) -> u64 {
        self.message_delta.as_ref().and_then(|d| d.pointer("/usage/output_tokens")).and_then(Value::as_u64).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_handles_split_chunks() {
        let mut p = Parser::default();
        let all = "event: a\ndata: {\"x\":1}\n\nevent: b\ndata: {\"y\"";
        let evs = p.push(all.as_bytes());
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].event.as_deref(), Some("a"));
        let evs = p.push(b":2}\n\n");
        assert_eq!(evs, vec![Event { event: Some("b".into()), data: "{\"y\":2}".into() }]);
        assert!(p.finish().is_empty());
        let evs = p.push(b"data: one\r\n\r\n");
        assert_eq!(evs[0].data, "one");
    }

    #[test]
    fn round_rebuilds_content() {
        let mut r = Round::default();
        for v in [
            json!({"type": "message_start", "message": {"id": "m1", "usage": {"input_tokens": 10}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "hm"}}),
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "he"}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "j"}}),
            json!({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "t", "name": "log_shell", "input": {}}}),
            json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "{\"cmd\": "}}),
            json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "\"grep pool log.md\"}"}}),
            json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 7}}),
            json!({"type": "message_stop"}),
        ] {
            r.on_event(&v);
        }
        let c = r.content();
        assert_eq!(c[0]["thinking"], "hm");
        assert_eq!(c[1]["text"], "hej");
        assert_eq!(c[2]["input"], json!({"cmd": "grep pool log.md"}));
        assert_eq!(r.stop_reason(), Some("tool_use"));
        assert_eq!(r.output_tokens(), 7);
        assert!(r.stopped);
        assert_eq!(encode(&json!({"type": "ping"})), Bytes::from("event: ping\ndata: {\"type\":\"ping\"}\n\n"));
    }
}
