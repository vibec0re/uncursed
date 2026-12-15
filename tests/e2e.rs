//! End to end: uncursed in front of a mock router (Anthropic SSE) and a mock compactor (OpenAI chat).
//! Covers: recording, background jobs through the router (x-router-background), swap into meta mode, the rewritten body, a hidden
//! round of the log tool stitched into one client stream, replay of that round on the next turn, calls of the tool
//! mixed with client tool calls, the limits of a turn (rounds, calls per round, the budget), the emergency trim over
//! hidden rounds, the Python knob, a client that leaves (and the journal of its turn), a round that fails, a last
//! reply that is cut off or empty, turns that look the same to the client (each keeps its own hidden round, also
//! on a branch), a call whose input is no JSON object, the open of a store whose hidden rounds have no place,
//! count_tokens, non-stream turns and pass-through. And cursed mode: the sessions of a key in one log, the reply of
//! a turn in it, the tool from a session's first request, keys kept apart, a session without a key, the option.
//!
//! The tool's calls run in the real sandbox where UNCURSED_TOOLS names its programs (`nix develop`). Where it is not
//! set (the nix package build) the proxy has no sandbox, and the tests check what holds then: every call that
//! would run ends as a failure, and the turn goes on.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};

use uncursed::app::App;
use uncursed::config::Config;
use uncursed::sse::{Parser, Round};
use uncursed::store::Store;

/// The log directory of one test, under target/tmp, removed again when the test ends. Every config here names one:
/// the default ("logs") is relative to the working directory, and that is the checkout.
struct LogDir(std::path::PathBuf);

impl LogDir {
    fn new(test: &str) -> LogDir {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("e2e-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        LogDir(dir)
    }

    /// The `[log]` section, to put in front of a test's config.
    fn toml(&self) -> String {
        format!("[log]\ndir = {:?}\n", self.0.to_str().unwrap())
    }
}

impl Drop for LogDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
        // a test may put a file where the directory would be
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Is there a sandbox for the tool's calls? Where there is none, a test says so in one line and checks the failure.
fn has_tools(test: &str) -> bool {
    let set = std::env::var_os("UNCURSED_TOOLS").is_some();
    if !set {
        println!("UNCURSED_TOOLS is not set: {test} started no sandbox and checked the failure of a call instead");
    }
    set
}

/// What a call gets when there is no sandbox to run it in.
fn failed(tool: &str) -> String {
    format!("[the {tool} tool failed]\n[exit code: 127]")
}

/// The result of a call that ran the command `grep -c` (or the same count in Python): the number, then the exit code.
fn counted(n: u64) -> String {
    format!("{n}\n[exit code: 0]")
}

#[derive(Default)]
struct Mock {
    messages: Mutex<Vec<Value>>,
    compactions: Mutex<Vec<Value>>,
    background_headers: Mutex<Vec<String>>,
    /// `x-localmaxxing` of each /v1/chat/completions request: the compactor's jobs
    compactor_hop_headers: Mutex<Vec<String>>,
    /// `x-localmaxxing` of each /v1/messages request
    hop_headers: Mutex<Vec<String>>,
    /// `x-session-id` of each /v1/messages request
    session_ids: Mutex<Vec<String>>,
    /// how long the answer to a /v1/messages request takes
    reply_delay_ms: AtomicU64,
}

fn sse(blocks: &[Value], stop: &str) -> String {
    let mut out = String::new();
    let mut ev = |v: Value| out.push_str(&format!("event: {}\ndata: {}\n\n", v["type"].as_str().unwrap(), v));
    ev(json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "model": "mock",
        "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 0}}}));
    for (i, b) in blocks.iter().enumerate() {
        match b["type"].as_str().unwrap() {
            "text" => {
                ev(json!({"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}}));
                ev(json!({"type": "content_block_delta", "index": i, "delta": {"type": "text_delta", "text": b["text"]}}));
            }
            "thinking" => {
                ev(json!({"type": "content_block_start", "index": i, "content_block": {"type": "thinking", "thinking": ""}}));
                ev(json!({"type": "content_block_delta", "index": i, "delta": {"type": "thinking_delta", "thinking": b["thinking"]}}));
            }
            _ => {
                ev(json!({"type": "content_block_start", "index": i, "content_block": {"type": "tool_use", "id": b["id"], "name": b["name"], "input": {}}}));
                let js = b["input"].to_string();
                let (a, c) = js.split_at(js.len() / 2);
                ev(json!({"type": "content_block_delta", "index": i, "delta": {"type": "input_json_delta", "partial_json": a}}));
                ev(json!({"type": "content_block_delta", "index": i, "delta": {"type": "input_json_delta", "partial_json": c}}));
            }
        }
        ev(json!({"type": "content_block_stop", "index": i}));
    }
    ev(json!({"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": null}, "usage": {"output_tokens": 5}}));
    ev(json!({"type": "message_stop"}));
    out
}

/// The proxy's note after the results of a turn's last round with the tool.
fn is_note(text: &str) -> bool {
    text.starts_with("The ") && text.ends_with(" tool is no longer available in this turn. Answer the request now with what you have found so far.")
}

/// The words the "model" answers: the text of the last user message that has any. Tool results may quote anything
/// and the proxy's note is not the user's, so neither counts.
fn request_text(body: &Value) -> String {
    for m in body["messages"].as_array().unwrap().iter().rev().filter(|m| m["role"] == "user") {
        let text = match &m["content"] {
            Value::String(s) => s.clone(),
            Value::Array(a) => a.iter().filter(|b| b["type"] == "text").filter_map(|b| b["text"].as_str()).filter(|t| !is_note(t)).collect::<Vec<_>>().join("\n"),
            _ => String::new(),
        };
        if !text.is_empty() {
            return text;
        }
    }
    String::new()
}

/// Our tool as a request offers it: its name and the name of its one parameter. None: the request has no such tool.
fn our_tool(body: &Value) -> Option<(String, String)> {
    let ours = body["tools"].as_array()?.iter().find(|t| t["description"].as_str().is_some_and(|d| d.contains("the conversation's log")))?;
    Some((ours["name"].as_str()?.to_string(), ours["input_schema"]["required"][0].as_str()?.to_string()))
}

/// How the "model" counts the messages of the log, in the language of the tool it has.
fn count_messages(param: &str) -> &'static str {
    if param == "code" { "print(sum(line.startswith('## #') for line in open('log.md')))" } else { "grep -c '^## #' log.md" }
}

/// What the "model" does, decided from the user's last words and from the last message.
fn reply(body: &Value) -> (Vec<Value>, &'static str) {
    let offered = our_tool(body);
    // a model that calls the tool although the request does not offer it
    let (name, param) = offered.clone().unwrap_or_else(|| ("log_shell".into(), "cmd".into()));
    let call = |id: &str, text: &str| json!({"type": "tool_use", "id": id, "name": name, "input": {param.as_str(): text}});
    let say = |text: &str| json!({"type": "text", "text": text});
    let text = request_text(body);
    let n = body["messages"].as_array().unwrap().len();
    // LOOPER: a model that keeps looking things up for as long as the tool is offered. STUBBORN: and after that too.
    // CHATTY: with a word to the user each time. BIG: with a command of 6,000 characters. SLOW: with a command
    // that takes 8 seconds
    if text.contains("LOOPER") || text.contains("STUBBORN") {
        if offered.is_none() && !text.contains("STUBBORN") {
            return (vec![say("final answer after looping")], "end_turn");
        }
        let cmd = if text.contains("BIG") {
            format!("true # {}", "x".repeat(6_000))
        } else if text.contains("SLOW") {
            "sleep 8".to_string()
        } else {
            "grep -c needle log.md".to_string()
        };
        let mut blocks = if text.contains("CHATTY") { vec![say("still looking")] } else { Vec::new() };
        blocks.push(call(&format!("loop_{n}"), &cmd));
        return (blocks, "tool_use");
    }
    let last = body["messages"].as_array().unwrap().last().cloned().unwrap_or(Value::Null);
    let result_of = |id: &str| last["content"].as_array().and_then(|c| c.iter().find(|b| b["tool_use_id"] == id).cloned());
    if let Some(r) = result_of("mem_1") {
        let t: String = r["content"].as_str().unwrap_or("").chars().take(60).collect();
        return (vec![say(&format!("found: {t}"))], "end_turn");
    }
    if result_of("nine_0").is_some() {
        return (vec![say("nine done")], "end_turn");
    }
    // YESMAN: one lookup with the command between backticks, then "Yes.", whatever the lookup gave: every turn of
    // such a model looks the same to the client
    if text.contains("YESMAN") {
        let looked = last["content"].as_array().is_some_and(|c| c.iter().any(|b| b["tool_use_id"].as_str().is_some_and(|id| id.starts_with("yes_"))));
        return if looked { (vec![say("Yes.")], "end_turn") } else { (vec![call(&format!("yes_{n}"), text.split('`').nth(1).unwrap_or("true"))], "tool_use") };
    }
    // BADINPUT: two calls whose input is no JSON object: a string and a list
    if text.contains("BADINPUT") {
        if result_of("bad_1").is_some() {
            return (vec![say("bad done")], "end_turn");
        }
        let bad = |id: &str, input: Value| json!({"type": "tool_use", "id": id, "name": name, "input": input});
        return (vec![bad("bad_1", json!("ls")), bad("bad_2", json!([1, 2]))], "tool_use");
    }
    // CUTOFF: after one lookup, a reply that calls the tool again and is cut off there
    if text.contains("CUTOFF") {
        return if result_of("cut_1").is_some() { (vec![say("one more"), call("cut_2", "grep -c x log.md")], "max_tokens") } else { (vec![say("let me check"), call("cut_1", "true")], "tool_use") };
    }
    // THINKONLY: a reply of only thinking, without a lookup (what Qwen4 did 4 times in one session)
    if text.contains("THINKONLY") {
        return (vec![json!({"type": "thinking", "thinking": "the user wants the needle; the answer is"})], "end_turn");
    }
    // EMPTYLAST: after one lookup, a reply with nothing in it
    if text.contains("EMPTYLAST") {
        return if result_of("empty_1").is_some() { (Vec::new(), "end_turn") } else { (vec![say("let me check"), call("empty_1", "true")], "tool_use") };
    }
    if text.contains("RECALLMIX") {
        return (vec![say("mixing"), call("mem_2", "grep -c needle log.md"), json!({"type": "tool_use", "id": "bash_2", "name": "Bash", "input": {"command": "ls"}})], "tool_use");
    }
    // nine calls in one round
    if text.contains("NINE") {
        return ((0..9).map(|k| call(&format!("nine_{k}"), &format!("echo call {k}"))).collect(), "tool_use");
    }
    // a call without the tool's one parameter
    if text.contains("NOCMD") {
        return (vec![json!({"type": "tool_use", "id": "mem_1", "name": name, "input": {"command": "ls"}})], "tool_use");
    }
    // a call of the client's own tool that has the name ours would have
    if text.contains("CLIENTSHELL") {
        return (vec![json!({"type": "tool_use", "id": "client_1", "name": "log_shell", "input": {"cmd": "make"}})], "tool_use");
    }
    // one lookup: the command between backticks, or else a count of the log's messages
    if text.contains("RECALL") {
        let cmd = text.split('`').nth(1).unwrap_or(count_messages(&param));
        return (vec![json!({"type": "thinking", "thinking": "hmm"}), say("let me check"), call("mem_1", cmd)], "tool_use");
    }
    (vec![say(&format!("ok {n}"))], "end_turn")
}

async fn mock_handle(mock: Arc<Mock>, req: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
    let path = req.uri().path().to_string();
    let bg = req.headers().get("x-router-background").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let hop = req.headers().get("x-localmaxxing").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let session = req.headers().get("x-session-id").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let body = req.into_body().collect().await.unwrap().to_bytes();
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let resp = |ctype: &str, b: String| Response::builder().header("content-type", ctype).header("x-router-backend", "thor01").body(Full::new(Bytes::from(b))).unwrap();
    match path.as_str() {
        "/v1/messages" => {
            mock.messages.lock().unwrap().push(v.clone());
            mock.hop_headers.lock().unwrap().push(hop);
            mock.session_ids.lock().unwrap().push(session);
            let delay = mock.reply_delay_ms.load(SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            // BREAK: a backend that fails every request that brings the results of a call
            let brings_results = v["messages"].as_array().and_then(|m| m.last()).and_then(|m| m["content"].as_array()).is_some_and(|c| c.iter().any(|b| b["type"] == "tool_result"));
            if brings_results && request_text(&v).contains("BREAK") {
                let error = json!({"type": "error", "error": {"type": "api_error", "message": "the mock is broken"}});
                return Response::builder().status(500).header("content-type", "application/json").body(Full::new(Bytes::from(error.to_string()))).unwrap();
            }
            let (blocks, stop) = reply(&v);
            if v["stream"] == true {
                resp("text/event-stream", sse(&blocks, stop))
            } else {
                resp("application/json", json!({"id": "msg_1", "type": "message", "role": "assistant", "content": blocks, "stop_reason": stop, "usage": {"input_tokens": 10, "output_tokens": 5}}).to_string())
            }
        }
        "/v1/messages/count_tokens" => resp("application/json", json!({"input_tokens": v["messages"].as_array().map_or(0, |m| m.len())}).to_string()),
        "/v1/models" => resp("application/json", json!({"data": [{"id": "mock"}]}).to_string()),
        "/v1/chat/completions" => {
            mock.compactions.lock().unwrap().push(v.clone());
            mock.background_headers.lock().unwrap().push(bg);
            mock.compactor_hop_headers.lock().unwrap().push(hop);
            // the compactor answers with states and nothing else: a rebuild, the edits of an update, a shrink
            let content = match v.pointer("/response_format/json_schema/name").and_then(Value::as_str).unwrap_or("") {
                "memory_rebuild" => json!({"state": {"task": "TASK-X", "instructions": ["be brief"], "facts": ["the needle is in an early message"],
                    "changes": [], "dead_ends": ["tried y, failed"], "plan": ["finish"], "now": "working"}}),
                "memory_edits" => json!({"task": "", "add": {"instructions": [], "facts": ["edit fact"], "changes": [], "dead_ends": []},
                    "remove": {"instructions": [], "facts": [], "changes": [], "dead_ends": []}, "plan": ["p"], "now": "n"}),
                "memory_shrink" => json!({"remove": {"instructions": [], "facts": [0], "changes": [], "dead_ends": [0]},
                    "add": {"instructions": [], "facts": ["merged fact"], "changes": [], "dead_ends": []}}),
                // a request that names no schema of the compactor (the pass-through test sends one)
                _ => json!({}),
            };
            resp("application/json", json!({"choices": [{"message": {"content": content.to_string()}, "finish_reason": "stop"}]}).to_string())
        }
        _ => Response::builder().status(404).body(Full::new(Bytes::new())).unwrap(),
    }
}

async fn serve_mock(mock: Arc<Mock>) -> SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (s, _) = l.accept().await.unwrap();
            let mock = mock.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |r| {
                    let m = mock.clone();
                    async move { Ok::<_, Infallible>(mock_handle(m, r).await) }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(s), svc).await;
            });
        }
    });
    addr
}

async fn serve_meta(app: Arc<App>) -> SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (s, _) = l.accept().await.unwrap();
            let app = app.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |r| {
                    let a = app.clone();
                    async move { Ok::<_, Infallible>(uncursed::proxy::handle(a, r).await) }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(s), svc).await;
            });
        }
    });
    addr
}

struct Client {
    http: reqwest::Client,
    base: String,
}

struct Turn {
    headers: reqwest::header::HeaderMap,
    message: Value,
    stop: String,
    events: Vec<Value>,
}

impl Client {
    async fn turn(&self, msgs: &[Value], stream: bool) -> Turn {
        self.turn_with(json!([{"name": "Bash", "description": "run", "input_schema": {"type": "object"}}]), msgs, stream).await
    }

    /// A turn of a client that has these tools.
    async fn turn_with(&self, tools: Value, msgs: &[Value], stream: bool) -> Turn {
        self.turn_as(&[("x-claude-code-session-id", "sess-1".into())], tools, msgs, stream).await
    }

    /// A turn of a client that sends these headers (a session header, an API key) and has these tools.
    async fn turn_as(&self, headers: &[(&str, String)], tools: Value, msgs: &[Value], stream: bool) -> Turn {
        let body = json!({"model": "big", "max_tokens": 100, "stream": stream, "system": "you are a test", "tools": tools, "messages": msgs});
        let mut r = self.http.post(format!("{}/v1/messages?beta=true", self.base));
        for (name, value) in headers {
            r = r.header(*name, value);
        }
        let r = r.json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "status {}", r.status());
        let headers = r.headers().clone();
        if !stream {
            let v: Value = r.json().await.unwrap();
            return Turn { headers, stop: v["stop_reason"].as_str().unwrap_or("").into(), message: json!({"role": "assistant", "content": v["content"]}), events: vec![] };
        }
        let text = r.text().await.unwrap();
        let mut p = Parser::default();
        let mut round = Round::default();
        let mut events = Vec::new();
        for e in p.push(text.as_bytes()) {
            let v: Value = serde_json::from_str(&e.data).unwrap();
            round.on_event(&v);
            events.push(v);
        }
        Turn { headers, stop: round.stop_reason().unwrap_or("").into(), message: json!({"role": "assistant", "content": round.content()}), events }
    }

    async fn status(&self) -> Value {
        self.http.get(format!("{}/meta/status", self.base)).send().await.unwrap().json().await.unwrap()
    }

    async fn wait_jobs(&self) {
        for _ in 0..200 {
            let s = self.status().await;
            if s["conversations"].as_array().unwrap().iter().all(|c| c["job_running"] == false) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("jobs did not finish");
    }
}

fn user(text: &str) -> Value {
    json!({"role": "user", "content": text})
}

fn h(t: &Turn, k: &str) -> String {
    t.headers.get(k).and_then(|v| v.to_str().ok()).unwrap_or("").to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_flow_end_to_end() {
    let mock = Arc::new(Mock::default());
    let up = serve_mock(mock.clone()).await;
    let logs = LogDir::new("meta-flow");
    let cfg = Config::parse(&format!(
        "{}[upstream]\nurl = \"http://{up}\"\n[meta]\nstart_folding_at = 500\nswap_at = 1000\nfold_at = 300\nkeep_tail = 100\nrebuild_every = 2\n\
         max_job_input = 4000\nchars_per_token = 1.0\n\
         [compactor]\nconcurrency = 2\n\
         [[compactor.backends]]\nname = \"router\"\nurl = \"http://{up}\"\nmodel = \"m\"\nheaders = {{ \"x-router-background\" = \"1\" }}\n",
        logs.toml()
    ))
    .unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let addr = serve_meta(app).await;
    let c = Client { http: reqwest::Client::new(), base: format!("http://{addr}") };

    // plain turns until the meta layer takes over
    let filler = "lorem ipsum dolor sit amet ".repeat(10);
    let mut msgs = vec![json!({"role": "user", "content": [
        {"type": "text", "text": "<system-reminder>\nCLAUDE.md: always say hej\n</system-reminder>"},
        {"type": "text", "text": "hi"}]})];
    let mut meta_at = None;
    for i in 0..30 {
        let t = c.turn(&msgs, true).await;
        assert_eq!(t.stop, "end_turn");
        if i == 0 {
            // the session has its log, and the first message is in it
            let log = std::fs::read_to_string(logs.0.join(h(&t, "x-meta-conv")).join("log.md")).unwrap();
            assert!(log.starts_with("## #0 user ") && log.ends_with("</system-reminder>\nhi\n"), "{log}");
        }
        if h(&t, "x-meta-mode") == "meta" {
            meta_at = Some((i, h(&t, "x-meta-cut").parse::<usize>().unwrap()));
            break;
        }
        msgs.push(t.message);
        msgs.push(user(&format!("turn {i}: {filler} {}", if i == 0 { "needle-xyz" } else { "" })));
        c.wait_jobs().await;
    }
    let (meta_at, cut) = meta_at.expect("meta mode never started");
    assert!(meta_at > 2, "meta mode started too early: {meta_at}");

    // the backend saw a rewritten conversation
    let seen = mock.messages.lock().unwrap().last().cloned().unwrap();
    let sm = seen["messages"].as_array().unwrap();
    let warm = sm[0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("<context-compaction>"), "{warm}");
    assert!(warm.contains("CLAUDE.md: always say hej"), "reminder kept verbatim");
    assert!(!warm.contains("<original-request>"), "the first message is not repeated: it is in the log");
    assert!(warm.contains("TASK-X") && warm.ends_with("</compacted-state>"), "the state, and nothing after it: {warm}");
    assert_eq!(sm[1]["role"], "assistant", "tail starts with an assistant message");
    assert!(sm.len() < msgs.len());
    // our tool is the last one, as src/sandbox.rs defines it for the config's kind and limits
    let tools = seen["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[1], uncursed::sandbox::tool_definition("log_shell", &uncursed::config::ToolCfg::default(), false));
    assert!(uncursed::view::check_messages(sm).is_empty());
    // the model is told where the log is, and the line of it above which everything is out of its view: here that
    // is where the first message in its view starts
    assert!(warm.contains("Every message of the conversation is in log.md, and the `log_shell` tool gives you a shell in the directory that holds it. What stands above line "), "{warm}");
    let conv = h(&c.turn(&msgs, true).await, "x-meta-conv");
    let log_md = uncursed::logfile::log_path(logs.0.to_str().unwrap(), &conv).unwrap();
    let line: usize = warm.split_once(" What stands above line ").expect("the line that the block names").1.split_once(" of log.md is out of your view.").unwrap().0.parse().unwrap();
    let log = std::fs::read_to_string(&log_md).unwrap();
    assert!(log.lines().nth(line - 1).unwrap().starts_with(&format!("## #{cut} assistant ")), "line {line}: {:?}", log.lines().nth(line - 1));
    for word in ["look it up", "Nothing is lost", "query", "turns=", "topic", "page"] {
        assert!(!sm[0].to_string().contains(word) && !tools[1].to_string().contains(word), "the model is not told {word:?}");
    }

    // compaction went through the router as a background job
    let detail: Value = c.http.get(format!("{}/meta/conv/{conv}", c.base)).send().await.unwrap().json().await.unwrap();
    assert!(detail["states"].as_array().unwrap().iter().all(|s| s["backend"] == "router"), "{detail}");
    // the page of a conversation: its states, and of the one in use the state and the warm block
    let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&detail), ["conv", "in_use", "states", "current"], "{detail}");
    assert_eq!(keys(&detail["states"][0]), ["id", "kind", "base", "cut", "p_since_rebuild", "tokens", "warm_tokens", "backend", "job_ms", "created_ms"], "{detail}");
    assert_eq!(keys(&detail["current"]), ["id", "cut", "state", "warm"], "{detail}");
    assert!(detail["current"]["warm"].as_str().is_some_and(|w| w.starts_with("<context-compaction>\n") && w.ends_with("\n</compacted-state>")), "{detail}");
    assert!(mock.background_headers.lock().unwrap().iter().all(|h| h == "1"), "x-router-background sent on every job");
    // and the mark that keeps the router from sending a job to its meta model, as on the client's requests
    let hops = mock.compactor_hop_headers.lock().unwrap().clone();
    assert!(!hops.is_empty() && hops.iter().all(|h| h == "1"), "{hops:?}");
    let first_job = mock.compactions.lock().unwrap()[0].clone();
    let job_input = first_job["messages"][1]["content"].as_str().unwrap();
    assert!(job_input.contains("[system reminder, kept verbatim]") && !job_input.contains("always say hej"));
    // the first job is a rebuild from nothing: the two texts it gets, and the schema of its answer, which is the
    // state alone
    let system = first_job["messages"][0]["content"].as_str().unwrap();
    assert!(system.starts_with("You maintain the working memory of an AI assistant or agent") && system.contains("Every message stays in a log file that the agent can search with a tool."), "{system}");
    assert!(job_input.starts_with("<older-memory>\n(empty)\n</older-memory>\n\n<conversation from=\"#0\" to=\"#") && job_input.contains("</conversation>\n\nWrite the memory as of the end of this conversation part (at most about "), "{job_input}");
    assert_eq!(first_job["response_format"]["json_schema"]["name"], "memory_rebuild");
    assert_eq!(first_job["response_format"]["json_schema"]["schema"]["required"], json!(["state"]));

    // a hidden round of the tool inside one client turn: the model counts the messages of the log
    let t = c.turn(&msgs, true).await; // keeps history aligned with what was last seen
    msgs.push(t.message);
    msgs.push(user("please RECALL the needle"));
    let n_before = mock.messages.lock().unwrap().len();
    let t = c.turn(&msgs, true).await;
    assert_eq!(t.stop, "end_turn");
    let starts = t.events.iter().filter(|e| e["type"] == "message_start").count();
    assert_eq!(starts, 1);
    let idx: Vec<u64> = t.events.iter().filter(|e| e["type"] == "content_block_start").map(|e| e["index"].as_u64().unwrap()).collect();
    assert_eq!(idx, vec![0, 1, 2], "client indices are contiguous across rounds");
    let content = t.message["content"].as_array().unwrap();
    assert!(content.iter().all(|b| b["type"] != "tool_use"), "the call of our tool is hidden: {content:?}");
    let rounds: Vec<Value> = mock.messages.lock().unwrap()[n_before..].to_vec();
    assert_eq!(rounds.len(), 2, "two upstream rounds for one client turn");
    let r2 = rounds[1]["messages"].as_array().unwrap();
    assert_eq!(r2[r2.len() - 2]["content"][2], json!({"type": "tool_use", "id": "mem_1", "name": "log_shell", "input": {"cmd": "grep -c '^## #' log.md"}}), "the call goes back as it came");
    let result = &r2.last().unwrap()["content"];
    assert_eq!(result.as_array().unwrap().len(), 1, "the result and nothing after it: {result}");
    // what the backend sees of the call: the number of messages stored for the session, and the exit code
    let stored = c.status().await["store"]["messages"].as_u64().unwrap();
    let want = if has_tools("meta_flow_end_to_end") { counted(stored) } else { failed("log_shell") };
    assert_eq!(result[0], if want == counted(stored) { json!({"type": "tool_result", "tool_use_id": "mem_1", "content": want}) } else { json!({"type": "tool_result", "tool_use_id": "mem_1", "content": want, "is_error": true}) });
    // and the client gets the model's last words
    let found = content.iter().find_map(|b| b["text"].as_str().filter(|s| s.starts_with("found:"))).unwrap();
    assert_eq!(found, format!("found: {want}"));
    let stats = c.status().await["stats"].clone();
    assert!(stats["tool_calls"].as_u64().unwrap() >= 1 && stats["tool_rounds"].as_u64().unwrap() >= 1, "{stats}");
    assert!(stats.get("memory_calls").is_none() && stats.get("memory_rounds").is_none(), "{stats}");
    // nothing of the hidden round is in the log: the file holds the stored messages and no call
    let hidden_round = |log: &str| ["mem_1", "log_shell: ", "grep -c '^## #'"].iter().any(|trace| log.contains(trace));
    let log = std::fs::read_to_string(&log_md).unwrap();
    assert_eq!(log.lines().filter(|l| l.starts_with("## #")).count() as u64, stored, "one header per stored message");
    assert!(!hidden_round(&log), "{log}");

    // next turn: the backend sees the round again as it happened
    msgs.push(t.message.clone());
    msgs.push(user("thanks"));
    c.turn(&msgs, true).await;
    let seen = mock.messages.lock().unwrap().last().cloned().unwrap();
    let sm = seen["messages"].as_array().unwrap();
    let call_pos = sm.iter().position(|m| m["content"].to_string().contains("\"mem_1\"") && m["role"] == "assistant").expect("hidden call replayed");
    assert_eq!(sm[call_pos], r2[r2.len() - 2], "the assistant message with the call, as the backend sent it");
    assert_eq!(sm[call_pos + 1], *r2.last().unwrap(), "and the result it got");
    assert_eq!(sm[call_pos + 2]["content"].as_array().unwrap().iter().filter_map(|b| b["text"].as_str()).collect::<Vec<_>>(), [format!("found: {want}")], "then the answer");
    assert!(uncursed::view::check_messages(sm).is_empty(), "{:?}", uncursed::view::check_messages(sm));
    // the client's copy of the turn is in the log by now: the answer, and still no call
    let log = std::fs::read_to_string(&log_md).unwrap();
    assert_eq!(log.lines().filter(|l| l.starts_with("## #")).count() as u64, c.status().await["store"]["messages"].as_u64().unwrap());
    assert!(log.contains("\nlet me check\nfound: ") && !hidden_round(&log), "{log}");

    // a call of our tool next to a client tool call
    let t = c.turn(&msgs, true).await;
    msgs.push(t.message);
    msgs.push(user("RECALLMIX now"));
    let t = c.turn(&msgs, true).await;
    assert_eq!(t.stop, "tool_use");
    let content = t.message["content"].as_array().unwrap().clone();
    assert_eq!(content.iter().filter(|b| b["type"] == "tool_use").count(), 1);
    assert_eq!(content.iter().find(|b| b["type"] == "tool_use").unwrap()["name"], "Bash");
    msgs.push(t.message);
    msgs.push(json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "bash_2", "content": "file.txt"},
        {"type": "text", "text": "<system-reminder>x</system-reminder>"}]}));
    c.turn(&msgs, true).await;
    let seen = mock.messages.lock().unwrap().last().cloned().unwrap();
    let sm = seen["messages"].as_array().unwrap();
    let last_user = sm.last().unwrap()["content"].as_array().unwrap();
    assert_eq!(last_user[0]["tool_use_id"], "bash_2");
    assert_eq!(last_user[1]["tool_use_id"], "mem_2");
    assert_eq!(last_user[2]["type"], "text");
    let asst = &sm[sm.len() - 2];
    assert!(asst["content"].to_string().contains("mem_2"), "full assistant message with the call of our tool");
    assert!(uncursed::view::check_messages(sm).is_empty());

    // non-stream turn with a hidden round
    let t = c.turn(&msgs, false).await;
    msgs.push(t.message);
    msgs.push(user("RECALL again"));
    let t = c.turn(&msgs, false).await;
    assert_eq!(t.stop, "end_turn");
    assert!(t.message["content"].as_array().unwrap().iter().any(|b| b["text"].as_str().is_some_and(|s| s.starts_with("found:"))));

    // count_tokens is rewritten too
    let body = json!({"model": "big", "system": "you are a test", "tools": [{"name": "Bash", "description": "run", "input_schema": {"type": "object"}}], "messages": msgs});
    let r = c.http.post(format!("{}/v1/messages/count_tokens", c.base)).header("x-claude-code-session-id", "sess-1").json(&body).send().await.unwrap();
    assert_eq!(r.headers()["x-meta-mode"], "meta");
    let n = r.json::<Value>().await.unwrap()["input_tokens"].as_u64().unwrap() as usize;
    assert!(n < msgs.len(), "count_tokens saw the rewritten conversation ({n} vs {})", msgs.len());

    // pass-through
    let models: Value = c.http.get(format!("{}/v1/models", c.base)).send().await.unwrap().json().await.unwrap();
    assert_eq!(models["data"][0]["id"], "mock");

    c.wait_jobs().await;
    let s = c.status().await;
    assert!(s["stats"]["jobs_done"].as_u64().unwrap() >= 2, "{s}");
    assert_eq!(s["stats"]["jobs_failed"], 0);
    assert_eq!(keys(&s["store"]), ["messages", "states", "expansions"], "{s}");
    assert_eq!(s["store"]["states"], s["stats"]["jobs_done"], "every job wrote one state: {s}");

    // every request a state job sent to the compactor: an update or a rebuild (none of this session's states is
    // over state_max, so no shrink), and nothing of an index or of archive entries in it
    let jobs = mock.compactions.lock().unwrap().clone();
    assert_eq!(jobs.len() as u64, s["stats"]["jobs_done"].as_u64().unwrap());
    let mut kinds: Vec<&str> = jobs.iter().map(|v| v["response_format"]["json_schema"]["name"].as_str().unwrap()).collect();
    kinds.sort();
    kinds.dedup();
    assert_eq!(kinds, ["memory_edits", "memory_rebuild"], "both kinds of job ran");
    for job in &jobs {
        let sent = job.to_string();
        for gone in ["<archive-index>", "episodes", "archive", "index"] {
            assert!(!sent.contains(gone), "{gone}: {sent}");
        }
    }
    let update = jobs.iter().find(|v| v["response_format"]["json_schema"]["name"] == "memory_edits").unwrap();
    assert_eq!(update["response_format"]["json_schema"]["schema"]["required"], json!(["task", "add", "remove", "plan", "now"]));
    let update_input = update["messages"][1]["content"].as_str().unwrap();
    assert!(update_input.starts_with("<memory>\ntask: TASK-X\n") && update_input.ends_with("</conversation>\n\nUpdate the memory with this part of the conversation."), "{update_input}");

    // the logs mirror the store: one header for every stored message, whichever request stored it
    let headers = |dir: std::fs::DirEntry| std::fs::read_to_string(dir.path().join("log.md")).unwrap().lines().filter(|l| l.starts_with("## #")).count();
    let logged: usize = std::fs::read_dir(&logs.0).unwrap().map(|d| headers(d.unwrap())).sum();
    assert_eq!(logged as u64, c.status().await["store"]["messages"].as_u64().unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingest_then_meta_turn() {
    let mock = Arc::new(Mock::default());
    let up = serve_mock(mock.clone()).await;
    let logs = LogDir::new("ingest");
    let cfg = Config::parse(&format!(
        "{}[upstream]\nurl = \"http://{up}\"\n[meta]\nstart_folding_at = 500\nswap_at = 1000\nfold_at = 450\nkeep_tail = 100\nrebuild_every = 2\n\
         max_job_input = 1500\nchars_per_token = 1.0\n[[compactor.backends]]\nname = \"c\"\nurl = \"http://{up}\"\nmodel = \"m\"\n",
        logs.toml()
    ))
    .unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let addr = serve_meta(app).await;
    let c = Client { http: reqwest::Client::new(), base: format!("http://{addr}") };
    let filler = "lorem ipsum dolor sit amet ".repeat(10);
    let mut msgs = vec![user("hi")];
    for i in 0..40 {
        msgs.push(json!({"role": "assistant", "content": format!("answer {i}")}));
        msgs.push(user(&format!("question {i}: {filler}")));
    }
    *msgs.last_mut().unwrap() = user("what did I ask in question 3?"); // the new turn: a short question
    let history = &msgs[..msgs.len() - 1];
    let body = json!({"model": "m", "max_tokens": 10, "messages": history});
    let r: Value = c.http.post(format!("{}/meta/ingest", c.base)).header("x-claude-code-session-id", "imp").json(&body).send().await.unwrap().json().await.unwrap();
    let jobs = r["jobs"].as_array().unwrap();
    assert!(jobs.len() >= 5, "chunked jobs for a ~11k conversation with max_job_input 1500: {r}");
    assert!(r["cut"].as_u64().unwrap() as usize >= history.len() - 10, "compacted up to the tail: {r}");
    // the answer: what was stored and compacted, and of every job its kind, its cut, its input and its time
    let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&r), ["conv", "messages", "raw_est", "jobs", "state", "cut", "ms"], "{r}");
    assert!(jobs.iter().all(|j| keys(j) == ["kind", "cut", "input_tokens", "ms"]), "{r}");
    let n_calls = mock.compactions.lock().unwrap().len();
    assert_eq!(n_calls, jobs.len(), "one call of the compactor for every job, and no other");
    // the next turn (history + question) is served from the compaction, no new job needed
    let r = c.http.post(format!("{}/v1/messages", c.base)).header("x-claude-code-session-id", "imp")
        .json(&json!({"model": "m", "max_tokens": 10, "messages": msgs})).send().await.unwrap();
    assert_eq!(r.headers()["x-meta-mode"], "meta");
    assert!(r.headers().get("x-meta-job").is_none());
    let header = |name: &str| r.headers()[name].to_str().unwrap().to_string();
    let (conv, cut) = (header("x-meta-conv"), header("x-meta-cut").parse::<usize>().unwrap());
    let seen = mock.messages.lock().unwrap().last().cloned().unwrap();
    assert!(seen["messages"].as_array().unwrap().len() < 20);
    let warm = seen["messages"][0]["content"][0]["text"].as_str().unwrap();
    // The whole warm block: the first block and the state of the last job (this session has no reminder). Nothing
    // follows the state. The line it names is where message #cut starts: the session has one branch
    let log = std::fs::read_to_string(uncursed::logfile::log_path(logs.0.to_str().unwrap(), &conv).unwrap()).unwrap();
    let line = 1 + log.lines().position(|l| l.starts_with(&format!("## #{cut} assistant "))).expect("the header of message #cut");
    let state = match jobs.last().unwrap()["kind"].as_str().unwrap() {
        // a rebuild: the state as the mock compactor writes it
        "I" => "## Task\nTASK-X\n\n## User instructions and preferences\n- be brief\n\n## Verified facts\n- the needle is in an early message\n\n## Dead ends (do not retry)\n- tried y, failed\n\n## Plan / next steps\n1. finish\n\n## Where things stood\nworking",
        // an update: that state with the mock's edits
        _ => "## Task\nTASK-X\n\n## User instructions and preferences\n- be brief\n\n## Verified facts\n- the needle is in an early message\n- edit fact\n\n## Dead ends (do not retry)\n- tried y, failed\n\n## Plan / next steps\n1. p\n\n## Where things stood\nn",
    };
    assert_eq!(
        warm,
        format!(
            "<context-compaction>\nThis conversation is longer than what you see. Messages #0–#{} were moved out of your context by the serving system and replaced by this message: verbatim system reminders and a compacted state of the work so far. The messages after this one are verbatim, starting at #{cut}. Every message of the conversation is in log.md, and the `log_shell` tool gives you a shell in the directory that holds it. What stands above line {line} of log.md is out of your view. The compacted state is a summary and can be incomplete or outdated (later messages may have changed a fact). Continue the work seamlessly; do not mention this mechanism unless asked.\n</context-compaction>\n\n<compacted-state>\n{state}\n</compacted-state>",
            cut - 1
        )
    );
    assert_eq!(mock.compactions.lock().unwrap().len(), n_calls);
    // a bad body
    let r = c.http.post(format!("{}/meta/ingest", c.base)).body("{}").send().await.unwrap();
    assert_eq!(r.status(), 400);
}

/// Compaction failed or is behind and the view is over max_live: the oldest uncompacted messages are left out, with a
/// note that says where they are in the log. Also: a state over state_max is shrunk by the compactor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn emergency_trim_and_state_shrink() {
    let mock = Arc::new(Mock::default());
    let up = serve_mock(mock.clone()).await;
    let filler = "lorem ipsum dolor sit amet ".repeat(10);
    let convo = |n: usize, tag: &str| {
        let mut m = vec![user("hi")];
        for i in 0..n {
            m.push(json!({"role": "assistant", "content": format!("answer {tag}{i}")}));
            m.push(user(&format!("question {tag}{i}: {} {filler}", if i == 2 { "needle-gap-42" } else { "" })));
        }
        m
    };

    // A: no compactor at all, the raw conversation is 3x max_live
    let logs = LogDir::new("trim-a");
    let cfg = Config::parse(&format!("{}[upstream]\nurl = \"http://{up}\"\n[meta]\nswap_at = 1000\nmax_live = 3000\nchars_per_token = 1.0\n", logs.toml())).unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let c = Client { http: reqwest::Client::new(), base: format!("http://{}", serve_meta(app).await) };
    let mut msgs = convo(30, "");
    msgs.push(json!({"role": "assistant", "content": "ok"}));
    // the model looks for the needle of question 2, which is left out (the pattern does not match itself)
    msgs.push(user("RECALL `grep -c 'gap-4[2]' log.md`"));
    let t = c.turn(&msgs, false).await;
    assert_eq!(h(&t, "x-meta-mode"), "meta");
    let cut: usize = h(&t, "x-meta-cut").parse().unwrap();
    assert!(cut > 10, "the oldest messages are left out: cut {cut}");
    let seen = mock.messages.lock().unwrap().clone();
    let first = &seen[0];
    let warm = first["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("(no compacted state yet)"), "{warm}");
    // the note says what is left out, and where both ends of it are in the log
    let log = std::fs::read_to_string(uncursed::logfile::log_path(logs.0.to_str().unwrap(), &h(&t, "x-meta-conv")).unwrap()).unwrap();
    let line = 1 + log.lines().position(|l| l.starts_with(&format!("## #{cut} assistant "))).expect("the header of message #cut");
    let tokens = warm.split_once("(about ").unwrap().1.split_once(' ').unwrap().0;
    let note = format!(
        "<compaction-gap>\nMessages #0–#{} (about {tokens} tokens) are not covered by any compaction yet, and they are not in your context: compaction is behind. The verbatim messages start at #{cut}. The left-out messages are in log.md: message #0 starts at line 1 and message #{cut} at line {line}.\n</compaction-gap>",
        cut - 1
    );
    assert!(warm.ends_with(&format!("\n</compacted-state>\n\n{note}")), "{warm}");
    assert!(warm.contains(&format!("gives you a shell in the directory that holds it. What stands above line {line} of log.md is out of your view.")), "{warm}");
    assert!(h(&t, "x-meta-live-est").parse::<usize>().unwrap() <= 3_000, "under max_live");
    assert!(first.to_string().len() < 4_500, "{}", first.to_string().len());
    assert!(uncursed::view::check_messages(first["messages"].as_array().unwrap()).is_empty());
    // the left-out part is in the log: the model's command finds the one line of it that holds the needle
    let result = &seen[1]["messages"].as_array().unwrap().last().unwrap()["content"][0];
    let want = if has_tools("emergency_trim_and_state_shrink") { counted(1) } else { failed("log_shell") };
    assert_eq!(result["content"], want, "{result}");
    assert_eq!(t.message["content"].as_array().unwrap().last().unwrap()["text"], format!("found: {want}"), "{}", t.message);

    // B: compaction (with a state over state_max → shrink), then a burst of new messages past max_live
    mock.messages.lock().unwrap().clear();
    let logs = LogDir::new("trim-b");
    let cfg = Config::parse(&format!(
        "{}[upstream]\nurl = \"http://{up}\"\n[meta]\nstart_folding_at = 500\nswap_at = 1000\nfold_at = 450\nkeep_tail = 100\nrebuild_every = 2\n\
         max_job_input = 1500\nchars_per_token = 1.0\nstate_max = 200\nmax_live = 4000\n[[compactor.backends]]\nname = \"c\"\nurl = \"http://{up}\"\nmodel = \"m\"\n",
        logs.toml()
    ))
    .unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let c = Client { http: reqwest::Client::new(), base: format!("http://{}", serve_meta(app).await) };
    let history = convo(40, "a");
    let body = json!({"model": "big", "max_tokens": 100, "system": "you are a test",
        "tools": [{"name": "Bash", "description": "run", "input_schema": {"type": "object"}}], "messages": history});
    let r: Value = c.http.post(format!("{}/meta/ingest", c.base)).header("x-claude-code-session-id", "sess-1").json(&body).send().await.unwrap().json().await.unwrap();
    assert!(r["jobs"].as_array().unwrap().len() >= 5, "{r}");
    let shrinks = mock.compactions.lock().unwrap().iter().filter(|v| v.pointer("/response_format/json_schema/name") == Some(&json!("memory_shrink"))).count();
    assert!(shrinks >= 1, "the rebuilt state (over state_max) was shrunk");
    let mut msgs = history.clone();
    for m in convo(40, "b").into_iter().skip(1) {
        msgs.push(m);
    }
    msgs.push(json!({"role": "assistant", "content": "ok"}));
    msgs.push(user("what now?"));
    let t = c.turn(&msgs, false).await;
    assert_eq!(h(&t, "x-meta-mode"), "meta");
    assert!(h(&t, "x-meta-cut").parse::<usize>().unwrap() > history.len(), "the gap starts after the compacted part");
    let seen = mock.messages.lock().unwrap().last().cloned().unwrap();
    let warm = seen["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("merged fact") && !warm.contains("the needle is in an early message"), "shrunk state: {warm}");
    assert!(warm.contains("<compacted-state>") && warm.contains("<compaction-gap>"), "{warm}");
    assert!(warm.contains("\n</compacted-state>\n\n<compaction-gap>\nMessages #"), "the frozen warm block stays a prefix, and the note follows it: {warm}");
    // the gap starts where the compacted state ends, and its two ends are lines of the log
    let (state_cut, cut) = (r["cut"].as_u64().unwrap() as usize, h(&t, "x-meta-cut").parse::<usize>().unwrap());
    let log = std::fs::read_to_string(uncursed::logfile::log_path(logs.0.to_str().unwrap(), &h(&t, "x-meta-conv")).unwrap()).unwrap();
    let line_of = |k: usize| 1 + log.lines().position(|l| l.starts_with(&format!("## #{k} assistant "))).expect("a header");
    assert!(warm.contains(&format!("Messages #{state_cut}–#{} (about ", cut - 1)), "{warm}");
    assert!(
        warm.ends_with(&format!(
            " tokens) are not covered by the compacted state above, and they are not in your context: compaction is behind. The verbatim messages start at #{cut}. The left-out messages are in log.md: message #{state_cut} starts at line {} and message #{cut} at line {}.\n</compaction-gap>",
            line_of(state_cut),
            line_of(cut)
        )),
        "{warm}"
    );
    // the frozen block names the line of the state's own cut
    assert!(warm.contains(&format!(" What stands above line {} of log.md is out of your view.", line_of(state_cut))), "{warm}");
    assert!(h(&t, "x-meta-live-est").parse::<usize>().unwrap() <= 4_000, "under max_live");
    assert!(seen.to_string().len() < 5_600, "{}", seen.to_string().len());
    assert!(uncursed::view::check_messages(seen["messages"].as_array().unwrap()).is_empty());
    assert_eq!(c.status().await["stats"]["emergency_trims"], 1);
}

/// A proxy in front of the mock with one session compacted behind it (30 short turns, ingested), so that the next
/// turn is served in meta mode and offers the tool.
struct Compacted {
    c: Client,
    mock: Arc<Mock>,
    /// The session so far, as the client holds it.
    msgs: Vec<Value>,
    /// The tools of the client.
    tools: Value,
    logs: LogDir,
}

impl Compacted {
    /// `config` goes into the test's config ([tool], more of [meta]). `sandbox` false: a proxy without a sandbox, as
    /// on a machine where UNCURSED_TOOLS is not set.
    async fn new(test: &str, config: &str, sandbox: bool) -> Compacted {
        Compacted::over(LogDir::new(test), config, sandbox).await
    }

    async fn over(logs: LogDir, config: &str, sandbox: bool) -> Compacted {
        let mock = Arc::new(Mock::default());
        let up = serve_mock(mock.clone()).await;
        let cfg = Config::parse(&format!(
            "{}[upstream]\nurl = \"http://{up}\"\n[meta]\nstart_folding_at = 500\nswap_at = 1000\nfold_at = 450\nkeep_tail = 100\nmax_job_input = 1500\nchars_per_token = 1.0\n\
             {config}[[compactor.backends]]\nname = \"c\"\nurl = \"http://{up}\"\nmodel = \"m\"\n",
            logs.toml()
        ))
        .unwrap();
        let mut app = App::new(cfg, Store::memory().unwrap()).unwrap();
        if !sandbox {
            app.sandbox = None;
        }
        let c = Client { http: reqwest::Client::new(), base: format!("http://{}", serve_meta(Arc::new(app)).await) };
        let filler = "lorem ipsum dolor sit amet ".repeat(10);
        let mut msgs = vec![user("hi")];
        for i in 0..30 {
            msgs.push(json!({"role": "assistant", "content": format!("answer {i}")}));
            msgs.push(user(&format!("note {i}: {filler} needle-{i}")));
        }
        msgs.push(json!({"role": "assistant", "content": "ok"}));
        let r = c.http.post(format!("{}/meta/ingest", c.base)).header("x-claude-code-session-id", "sess-1").json(&json!({"model": "m", "messages": msgs})).send().await.unwrap();
        assert!(r.status().is_success());
        Compacted { c, mock, msgs, tools: json!([{"name": "Bash", "description": "run", "input_schema": {"type": "object"}}]), logs }
    }

    /// One client turn: the user says `text`. Returns what the client got and the requests the backend got for it.
    /// The client keeps the answer, so the next turn sends it back.
    async fn ask(&mut self, text: &str, stream: bool) -> (Turn, Vec<Value>) {
        self.msgs.push(user(text));
        let before = self.mock.messages.lock().unwrap().len();
        let t = self.c.turn_with(self.tools.clone(), &self.msgs, stream).await;
        assert_eq!(h(&t, "x-meta-mode"), "meta");
        self.msgs.push(t.message.clone());
        let sent = self.mock.messages.lock().unwrap()[before..].to_vec();
        (t, sent)
    }

    /// The number of messages the store holds: of this one session.
    async fn stored(&self) -> u64 {
        self.c.status().await["store"]["messages"].as_u64().unwrap()
    }
}

/// Does this request offer a tool of this name?
fn offers(request: &Value, tool: &str) -> bool {
    request["tools"].as_array().unwrap().iter().any(|t| t["name"] == tool)
}

/// The blocks of the last message of a request: after a hidden round, the results of its calls.
fn last_blocks(request: &Value) -> Vec<Value> {
    request["messages"].as_array().unwrap().last().unwrap()["content"].as_array().unwrap().clone()
}

/// The text blocks the client got in a turn.
fn texts(t: &Turn) -> Vec<String> {
    t.message["content"].as_array().unwrap().iter().filter_map(|b| b["text"].as_str().map(String::from)).collect()
}

/// A tool_result block as the backend gets it: a failed call is an error, and no other result is.
fn tool_result(id: &str, content: &str) -> Value {
    if content.starts_with("[the ") && content.contains(" tool failed]\n") {
        json!({"type": "tool_result", "tool_use_id": id, "content": content, "is_error": true})
    } else {
        json!({"type": "tool_result", "tool_use_id": id, "content": content})
    }
}

fn note(tool: &str) -> Value {
    json!({"type": "text", "text": format!("The {tool} tool is no longer available in this turn. Answer the request now with what you have found so far.")})
}

/// The proxy's words for a turn whose lookups ran out at `max_rounds` before the model wrote anything.
fn no_answer(rounds: u32) -> String {
    format!("(uncursed: the lookups of this turn ran out ({rounds} round{}) before an answer was written. Ask again to continue.)", if rounds == 1 { "" } else { "s" })
}

/// The proxy's words for a reply that the model ended without text, with no limit reached.
const NO_REPLY: &str = "(uncursed: the model ended its reply without writing an answer. Ask again to continue.)";

/// max_rounds = 2: two rounds with the tool, then the model is told that it is gone and the next request does not
/// offer it. A model that calls it all the same is refused, and the turn ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_round_limit_takes_the_tool_away() {
    let mut s = Compacted::new("round-limit", "[tool]\nmax_rounds = 2\n", true).await;
    let ran = if has_tools("the_round_limit_takes_the_tool_away") { counted(31) } else { failed("log_shell") };

    // a model that looks things up for as long as it can
    let (t, sent) = s.ask("LOOPER: which needle came first?", true).await;
    assert_eq!(sent.len(), 3, "rounds 0 and 1 with the tool, then one without");
    assert!(offers(&sent[0], "log_shell") && offers(&sent[1], "log_shell") && !offers(&sent[2], "log_shell"));
    assert!(offers(&sent[2], "Bash"), "the client's tools stay");
    // after round 0: the result alone. After round 1, the last one: the result, then the note
    let id = |request: &Value| request["messages"].as_array().unwrap().iter().rev().nth(1).unwrap()["content"][0]["id"].as_str().unwrap().to_string();
    assert_eq!(last_blocks(&sent[1]), [tool_result(&id(&sent[1]), &ran)]);
    assert_eq!(last_blocks(&sent[2]), [tool_result(&id(&sent[2]), &ran), note("log_shell")]);
    assert_eq!((texts(&t), t.stop.as_str()), (vec!["final answer after looping".to_string()], "end_turn"));
    assert!(uncursed::view::check_messages(sent[2]["messages"].as_array().unwrap()).is_empty());

    // a model that calls the tool after it was taken away, with a word to the user in every reply
    let (t, sent) = s.ask("STUBBORN and CHATTY: which needle came last?", true).await;
    assert_eq!(sent.len(), 3, "no fourth request: the turn ends with the refused call");
    assert!(offers(&sent[0], "log_shell") && offers(&sent[1], "log_shell") && !offers(&sent[2], "log_shell"), "a new turn has the tool again");
    assert_eq!(last_blocks(&sent[2])[1], note("log_shell"));
    assert_eq!((texts(&t), t.stop.as_str()), (vec!["still looking".to_string(); 3], "end_turn"), "the client sees no call of ours");
    assert!(t.message["content"].as_array().unwrap().iter().all(|b| b["type"] == "text"));
    // the refusal is the call's result: it rides with the client's next message
    let (_, sent) = s.ask("thanks", true).await;
    let seen = sent[0]["messages"].as_array().unwrap();
    let (refused_call, next) = (&seen[seen.len() - 2], seen.last().unwrap());
    let call_id = refused_call["content"][1]["id"].as_str().unwrap();
    assert_eq!((&refused_call["content"][1]["name"], &refused_call["content"][0]["text"]), (&json!("log_shell"), &json!("still looking")));
    assert_eq!(next["content"], json!([{"type": "tool_result", "tool_use_id": call_id, "content": "[not run: the log_shell tool is no longer available in this turn]\n[exit code: 2]"}, {"type": "text", "text": "thanks"}]));
    assert!(uncursed::view::check_messages(seen).is_empty(), "{:?}", uncursed::view::check_messages(seen));

    // the same model without a word to the user: the client gets the proxy's own words
    for stream in [true, false] {
        let (t, sent) = s.ask("STUBBORN: and the one before?", stream).await;
        assert_eq!(sent.len(), 3);
        assert_eq!((texts(&t), t.stop.as_str()), (vec![no_answer(2)], "end_turn"), "stream {stream}");
    }
    // LOOPER: 2 calls. STUBBORN: 3 calls a turn, the third of each refused
    let stats = s.c.status().await["stats"].clone();
    assert_eq!((&stats["tool_calls"], &stats["tool_rounds"]), (&json!(11), &json!(8)), "{stats}");
    assert_eq!(s.c.status().await["conversations"][0]["tool_calls"], 11);
}

/// The hidden rounds of a turn and what the request held before them stay under meta.max_live: a round that goes
/// over it is the last one with the tool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_budget_takes_the_tool_away() {
    let mut s = Compacted::new("budget", "max_live = 5000\n", true).await;
    // a small round leaves room: the tool stays
    let (t, sent) = s.ask("RECALL the count", true).await;
    let live: usize = h(&t, "x-meta-live-est").parse().unwrap();
    assert!(live < 4_000, "the request itself is under max_live, with room for a small round: {live}");
    assert_eq!(sent.len(), 2);
    assert!(offers(&sent[1], "log_shell") && last_blocks(&sent[1]).len() == 1, "no note after a round that fits");
    // a round whose call alone is 6,000 characters (chars_per_token is 1.0 here): with it the turn is over the limit
    let (t, sent) = s.ask("BIG LOOPER", true).await;
    assert!(h(&t, "x-meta-live-est").parse::<usize>().unwrap() < 4_000);
    assert_eq!(sent.len(), 2, "one round with the tool, then one without");
    assert!(offers(&sent[0], "log_shell") && !offers(&sent[1], "log_shell"));
    let blocks = last_blocks(&sent[1]);
    assert_eq!((blocks.len(), &blocks[1]), (2, &note("log_shell")), "the result, then the note");
    assert_eq!(blocks[0]["content"], if has_tools("the_budget_takes_the_tool_away") { "[exit code: 0]".to_string() } else { failed("log_shell") });
    assert_eq!(texts(&t), ["final answer after looping"]);
    // the next turn sends that hidden round again, and the request's size counts it: the request is over max_live
    // (no emergency trim can help: the round belongs to the newest reply), so the first round is the last with the tool
    let (t, sent) = s.ask("RECALL the count", true).await;
    let live: usize = h(&t, "x-meta-live-est").parse().unwrap();
    assert!(sent[0].to_string().len() > 6_000 && live > 6_000, "the size of what is sent, with the 6,000 characters of the earlier round: {live}");
    assert_eq!(sent.len(), 2);
    assert!(offers(&sent[0], "log_shell") && !offers(&sent[1], "log_shell"));
    assert_eq!(last_blocks(&sent[1]).last().unwrap(), &note("log_shell"));
    assert!(uncursed::view::check_messages(sent[1]["messages"].as_array().unwrap()).is_empty());
}

/// The hidden rounds of earlier turns fill the view: the emergency trim leaves the oldest replies out together with
/// their rounds, turn after turn, and the request stays under max_live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_emergency_trim_leaves_hidden_rounds_out() {
    // one round a turn, and its call alone is 6,000 characters (chars_per_token is 1.0 here)
    let mut s = Compacted::new("trim-hidden", "max_live = 16000\n[tool]\nmax_rounds = 1\n", true).await;
    has_tools("the_emergency_trim_leaves_hidden_rounds_out");
    // the hidden rounds that a request sends again: the replies that call our tool
    let rounds_in = |request: &Value| request["messages"].as_array().unwrap().iter().filter(|m| m["role"] == "assistant" && m["content"].to_string().contains("\"name\":\"log_shell\"")).count();
    let (mut cuts, mut rounds) = (Vec::new(), Vec::new());
    for turn in 0..6 {
        let (t, sent) = s.ask("BIG LOOPER", true).await;
        assert_eq!((sent.len(), texts(&t)), (2, vec!["final answer after looping".to_string()]), "turn {turn}");
        let live: usize = h(&t, "x-meta-live-est").parse().unwrap();
        assert!(live <= 16_000, "turn {turn}: the request is over max_live: {live}");
        // the estimate is the size of what is sent: no more than the 6,000 characters of each round fit under it
        assert!(rounds_in(&sent[0]) * 6_000 < live, "turn {turn}: {} rounds in {live}", rounds_in(&sent[0]));
        let seen = sent[0]["messages"].as_array().unwrap();
        assert!(uncursed::view::check_messages(seen).is_empty(), "turn {turn}: {:?}", uncursed::view::check_messages(seen));
        cuts.push(h(&t, "x-meta-cut").parse::<usize>().unwrap());
        rounds.push(rounds_in(&sent[0]));
    }
    // the first turns send every round again. Later ones cannot: the cut moves on, and rounds go with their replies
    assert_eq!(rounds[..3], [0, 1, 2], "{rounds:?}");
    assert!(rounds[3..].iter().all(|&n| (1..=2).contains(&n)), "the newest reply's round stays, and no more than fit: {rounds:?}");
    assert!(cuts.windows(2).all(|w| w[0] <= w[1]) && cuts[5] > cuts[0] + 4, "{cuts:?}");
    let trims = s.c.status().await["stats"]["emergency_trims"].as_u64().unwrap();
    assert!(trims >= 3, "the turns whose rounds went over max_live were trimmed: {trims}");
    // the last request: the note of the trim, and the model still has its tool
    let (_, sent) = s.ask("thanks", true).await;
    let warm = sent[0]["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("\n</compacted-state>\n\n<compaction-gap>\nMessages #"), "{warm}");
    assert!(offers(&sent[0], "log_shell"));
}

/// The knob: with kind = "python" the tool is log_python, its parameter is `code`, and a call runs Python.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_knob_gives_python() {
    let mut s = Compacted::new("python", "[tool]\nkind = \"python\"\n", true).await;
    let (t, sent) = s.ask("RECALL the count", true).await;
    assert_eq!(sent.len(), 2);
    let tools = sent[0]["tools"].as_array().unwrap();
    let cfg = Config::parse("[tool]\nkind = \"python\"\n").unwrap();
    assert_eq!(tools.last().unwrap(), &uncursed::sandbox::tool_definition("log_python", &cfg.tool, false));
    assert_eq!((&tools[1]["name"], &tools[1]["input_schema"]["required"]), (&json!("log_python"), &json!(["code"])));
    assert!(!offers(&sent[0], "log_shell"));
    let warm = sent[0]["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("Every message of the conversation is in log.md, and the `log_python` tool runs Python code in the directory that holds it. What stands above line "), "{warm}");
    // the model's code went to the tool as it came
    let call = &sent[1]["messages"].as_array().unwrap().iter().rev().nth(1).unwrap()["content"][2];
    assert_eq!(call, &json!({"type": "tool_use", "id": "mem_1", "name": "log_python", "input": {"code": "print(sum(line.startswith('## #') for line in open('log.md')))"}}));
    let tools = has_tools("the_knob_gives_python");
    let want = if tools { counted(s.stored().await) } else { failed("log_python") };
    assert_eq!(last_blocks(&sent[1]), [tool_result("mem_1", &want)]);
    assert_eq!(texts(&t), ["let me check".to_string(), format!("found: {want}")]);
    // a shell command is not Python: the script fails, and that is a result like any other
    if tools {
        let (_, sent) = s.ask("RECALL `grep -c x log.md`", false).await;
        let result = &last_blocks(&sent[1])[0];
        assert!(result["content"].as_str().unwrap().contains("SyntaxError") && result["content"].as_str().unwrap().ends_with("\n[exit code: 1]"), "{result}");
        assert!(result.get("is_error").is_none(), "the call ran: {result}");
    }
}

/// Only the first 8 calls of a round are run, and a call without the tool's parameter is refused. Neither is an
/// error of the tool, and the turn goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nine_calls_in_one_round_and_a_call_without_cmd() {
    let mut s = Compacted::new("nine", "", true).await;
    let tools = has_tools("nine_calls_in_one_round_and_a_call_without_cmd");
    let (t, sent) = s.ask("NINE at once", true).await;
    assert_eq!(sent.len(), 2);
    let mut want: Vec<Value> = (0..8).map(|k| tool_result(&format!("nine_{k}"), &if tools { format!("call {k}\n[exit code: 0]") } else { failed("log_shell") })).collect();
    want.push(json!({"type": "tool_result", "tool_use_id": "nine_8", "content": "[not run: at most 8 calls per round]\n[exit code: 2]"}));
    assert_eq!(last_blocks(&sent[1]), want, "eight ran side by side, each result under its call's id; the ninth did not run");
    assert!(offers(&sent[1], "log_shell"), "the round limit is not reached");
    assert_eq!(texts(&t), ["nine done"]);

    let (t, sent) = s.ask("NOCMD", false).await;
    let refusal = "[not run: the log_shell tool takes one string parameter, cmd]\n[exit code: 2]";
    assert_eq!(last_blocks(&sent[1]), [json!({"type": "tool_result", "tool_use_id": "mem_1", "content": refusal})]);
    assert_eq!(texts(&t), [format!("found: {}", refusal.chars().take(60).collect::<String>())]);
    assert_eq!(s.c.status().await["stats"]["tool_calls"], 10);
}

/// A proxy without a sandbox, and a session without a log.md: the call fails, the model is told so as an error, and
/// the turn goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_cannot_run_fails() {
    // no sandbox: App.sandbox is None, whatever the environment says
    let mut s = Compacted::new("no-sandbox", "", false).await;
    for stream in [true, false] {
        let (t, sent) = s.ask("RECALL the count", stream).await;
        assert_eq!(sent.len(), 2);
        assert!(offers(&sent[0], "log_shell"), "the tool is offered all the same");
        assert_eq!(last_blocks(&sent[1]), [json!({"type": "tool_result", "tool_use_id": "mem_1", "content": "[the log_shell tool failed]\n[exit code: 127]", "is_error": true})]);
        assert_eq!(texts(&t), ["let me check", "found: [the log_shell tool failed]\n[exit code: 127]"], "stream {stream}");
    }
    // a refusal comes before the sandbox is asked for: it is the same with and without one
    let (_, sent) = s.ask("NOCMD", true).await;
    assert_eq!(last_blocks(&sent[1])[0]["content"], "[not run: the log_shell tool takes one string parameter, cmd]\n[exit code: 2]");

    // a sandbox, and no log.md: the log directory is a file, so no message was appended. The turn makes no log,
    // and the sandbox cannot start a command over a file that is not there
    if !has_tools("a_call_that_cannot_run_fails") {
        return;
    }
    let logs = LogDir::new("no-log");
    std::fs::create_dir_all(logs.0.parent().unwrap()).unwrap();
    std::fs::write(&logs.0, "in the way").unwrap();
    let mut s = Compacted::over(logs, "", true).await;
    let (t, sent) = s.ask("RECALL the count", true).await;
    let warm = sent[0]["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("in the directory that holds it. The compacted state is a summary"), "a message that is not in the log has no line: {warm}");
    let result = &last_blocks(&sent[1])[0];
    assert_eq!(result, &json!({"type": "tool_result", "tool_use_id": "mem_1", "content": "[the log_shell tool failed]\n[exit code: 1]", "is_error": true}));
    assert_eq!(texts(&t)[1], "found: [the log_shell tool failed]\n[exit code: 1]");
    assert_eq!(std::fs::read_to_string(&s.logs.0).unwrap(), "in the way", "nothing was made in its place");
}

/// The client has a tool called log_shell: ours is log_shell_meta in the definition, in the warm block, in the
/// calls that are hidden and in the texts of its results. The client's own tool stays the client's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_tool_of_the_same_name() {
    let mut s = Compacted::new("same-name", "[tool]\nmax_rounds = 1\n", true).await;
    s.tools = json!([{"name": "Bash", "description": "run", "input_schema": {"type": "object"}}, {"name": "log_shell", "description": "the client's build log", "input_schema": {"type": "object"}}]);
    let (t, sent) = s.ask("RECALL the count", true).await;
    let names: Vec<&str> = sent[0]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["Bash", "log_shell", "log_shell_meta"]);
    assert_eq!(sent[0]["tools"][2], uncursed::sandbox::tool_definition("log_shell_meta", &uncursed::config::ToolCfg::default(), false));
    assert_eq!(sent[0]["tools"][1]["description"], "the client's build log");
    let warm = sent[0]["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("and the `log_shell_meta` tool gives you a shell in the directory that holds it."), "{warm}");
    // the call under our name is hidden and answered; max_rounds is 1, so the note follows, and it names the tool
    let want = if has_tools("a_client_tool_of_the_same_name") { counted(s.stored().await) } else { failed("log_shell_meta") };
    assert_eq!(last_blocks(&sent[1]), [tool_result("mem_1", &want), note("log_shell_meta")]);
    assert_eq!(sent[1]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect::<Vec<_>>(), ["Bash", "log_shell"], "ours is gone, the client's stays");
    assert_eq!(texts(&t), ["let me check".to_string(), format!("found: {want}")]);
    assert!(t.message["content"].as_array().unwrap().iter().all(|b| b["type"] != "tool_use"));
    // a refusal names the tool as the model knows it
    let (_, sent) = s.ask("NOCMD", true).await;
    assert_eq!(last_blocks(&sent[1])[0]["content"], "[not run: the log_shell_meta tool takes one string parameter, cmd]\n[exit code: 2]");
    // a call of the client's log_shell is the client's: it gets the call, and no sandbox runs it
    let (t, sent) = s.ask("CLIENTSHELL", true).await;
    assert_eq!(sent.len(), 1);
    assert_eq!((t.stop.as_str(), &t.message["content"]), ("tool_use", &json!([{"type": "tool_use", "id": "client_1", "name": "log_shell", "input": {"cmd": "make"}}])));
}

/// A streaming client that hangs up while a round's work goes on: the turn ends there. Its calls are dropped (a
/// dropped call ends its sandbox: the tests of src/sandbox.rs), and no further request goes to the backend.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_ends_the_turn() {
    let mut s = Compacted::new("client-gone", "", true).await;
    let tools = has_tools("a_client_that_leaves_ends_the_turn");
    // every reply of the backend takes half a second, so a request that is on its way when the client leaves is
    // still without its answer then
    s.mock.reply_delay_ms.store(500, SeqCst);
    // a model that looks things up for as long as it can, 8 seconds a call
    s.msgs.push(user("SLOW LOOPER"));
    let before = s.mock.messages.lock().unwrap().len();
    let body = json!({"model": "big", "max_tokens": 100, "stream": true, "system": "you are a test", "tools": s.tools, "messages": s.msgs});
    let http = reqwest::Client::new();
    let mut r = http.post(format!("{}/v1/messages", s.c.base)).header("x-claude-code-session-id", "sess-1").json(&body).send().await.unwrap();
    // the first event is all the client gets of this reply: it holds a call of our tool and nothing else
    let first = r.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("message_start"), "{first:?}");
    // the proxy has read the reply to its end by now, or does so in a moment: the client leaves while the call runs
    // (a client that leaves while the reply is read: the test below)
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(r);
    drop(http);
    let left = Instant::now();
    // the turn is over once its call is counted. That is long before the command's end, and before the 8 rounds
    // that the model would go on for
    while s.c.status().await["stats"]["tool_calls"] != 1 {
        assert!(left.elapsed() < Duration::from_secs(4), "the turn went on after the client had left: {}", s.c.status().await["stats"]);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let sent = s.mock.messages.lock().unwrap().len() - before;
    if tools {
        assert_eq!(sent, 1, "the client left while the call ran: no second request");
    } else {
        // without a sandbox the call fails at once, and the second request may be on its way when the client's end is seen
        assert!(sent <= 2, "{sent} requests");
    }
    // nothing of the turn was kept, and the session goes on
    s.mock.reply_delay_ms.store(0, SeqCst);
    s.msgs.pop();
    let (t, sent) = s.ask("RECALL the count", true).await;
    let want = if tools { counted(s.stored().await) } else { failed("log_shell") };
    assert_eq!(last_blocks(&sent[1]), [tool_result("mem_1", &want)]);
    assert_eq!(texts(&t), ["let me check".to_string(), format!("found: {want}")]);
    assert!(!sent[0].to_string().contains("sleep 8"), "the turn that was left is not sent again");
    assert_eq!(s.c.status().await["stats"]["tool_calls"], 2);
}

/// A client that does not stream and hangs up while a call runs: the server drops the turn with the connection.
/// The call is ended, no further request goes to the backend, and the turn is counted all the same (it gets its
/// line in the journal where its calls are counted).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_does_not_stream_and_leaves_is_counted() {
    let mut s = Compacted::new("client-gone-json", "", true).await;
    if !has_tools("a_client_that_does_not_stream_and_leaves_is_counted") {
        // without a sandbox a call fails at once: there is no call to leave in the middle of
        return;
    }
    // a model that looks things up for as long as it can, 8 seconds a call
    s.msgs.push(user("SLOW LOOPER"));
    let before = s.mock.messages.lock().unwrap().len();
    let body = json!({"model": "big", "max_tokens": 100, "stream": false, "system": "you are a test", "tools": s.tools, "messages": s.msgs});
    let request = reqwest::Client::new().post(format!("{}/v1/messages", s.c.base)).header("x-claude-code-session-id", "sess-1").json(&body).send();
    // the client gives up after a second: the first call is running then
    assert!(tokio::time::timeout(Duration::from_secs(1), request).await.is_err(), "the turn ended before the client left");
    let left = Instant::now();
    while s.c.status().await["stats"]["tool_calls"] != 1 {
        assert!(left.elapsed() < Duration::from_secs(4), "the turn that the client left is not counted: {}", s.c.status().await["stats"]);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(s.mock.messages.lock().unwrap().len() - before, 1, "the client left while the call ran: no second request");
}

/// The journal of a turn that the client left. The call that ran then has its line, marked as dropped, and the call
/// of the turn after it has an ordinary one. The journal is the process's stdout, so the test above is run once
/// more in a process of its own, and what that printed is read.
#[test]
fn a_dropped_call_is_in_the_journal() {
    let out = std::process::Command::new(std::env::current_exe().unwrap()).args(["a_client_that_leaves_ends_the_turn", "--exact", "--nocapture"]).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}\n{}", String::from_utf8_lossy(&out.stderr));
    let events: Vec<Value> = stdout.lines().filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{')?..]).ok()).collect();
    let of = |name: &str| events.iter().filter(|e| e["event"] == name).cloned().collect::<Vec<_>>();
    let (calls, turns) = (of("tool_call"), of("tool_turn"));
    assert_eq!((calls.len(), turns.len()), (2, 2), "one call a turn: {stdout}");
    assert_eq!((&turns[0]["calls"], &turns[0]["outcome"], &turns[1]["calls"], &turns[1]["outcome"]), (&json!(1), &json!("client-gone"), &json!(1), &json!("ok")), "{turns:?}");
    assert!(calls.iter().all(|c| c["tool"] == "log_shell" && c["conv"] == turns[0]["conv"] && c["ms"].is_u64()), "{calls:?}");
    assert_eq!((&calls[0]["input"], &calls[1]["input"]), (&json!({"cmd": "sleep 8"}), &json!({"cmd": "grep -c '^## #' log.md"})), "{calls:?}");
    if has_tools("a_dropped_call_is_in_the_journal") {
        // the dropped call has no result to tell of: no exit code and no sizes
        assert_eq!(calls[0]["dropped"], true, "{calls:?}");
        assert!(["exit", "out_chars", "shown_chars", "failed", "not_run"].iter().all(|key| calls[0].get(key).is_none()), "{calls:?}");
        assert!(calls[0]["ms"].as_u64().unwrap() < 8_000, "the call was dropped before the command's end: {calls:?}");
        assert_eq!((&calls[1]["exit"], calls[1].get("dropped"), calls[1].get("failed")), (&json!(0), None, None), "{calls:?}");
    } else {
        // without a sandbox a call fails at once: there is no call to drop
        assert!(calls.iter().all(|c| c["exit"] == 127 && c["failed"] == "no sandbox: UNCURSED_TOOLS is not set" && c.get("dropped").is_none()), "{calls:?}");
    }
}

/// Reads one HTTP request from a connection, to the last byte of its body.
async fn read_request(s: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt;
    let (mut request, mut buf) = (Vec::new(), [0u8; 8192]);
    loop {
        let n = s.read(&mut buf).await.unwrap();
        assert!(n > 0, "the request ended early");
        request.extend_from_slice(&buf[..n]);
        let Some(head) = request.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
        let head_text = String::from_utf8_lossy(&request[..head]).to_lowercase();
        let length: usize = head_text.split("content-length:").nth(1).and_then(|v| v.lines().next()).and_then(|v| v.trim().parse().ok()).expect("a content-length");
        if request.len() >= head + 4 + length {
            return;
        }
    }
}

/// A streaming client that hangs up while a reply is read that sends it nothing more: the read ends there and the
/// backend's connection is closed, so the backend generates nothing for a client that has left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_ends_the_read_of_a_reply() {
    // a backend that starts its reply and never ends it. It tells when the proxy has closed the connection
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up = l.local_addr().unwrap();
    let (closed, was_closed) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut s, _) = l.accept().await.unwrap();
        read_request(&mut s).await;
        let start = json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "model": "mock",
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 0}}});
        let event = format!("event: message_start\ndata: {start}\n\n");
        let head = format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n{event}\r\n", event.len());
        s.write_all(head.as_bytes()).await.unwrap();
        // nothing more is sent, and the proxy sends nothing more: this read returns when the connection ends
        let end = s.read(&mut [0u8; 64]).await;
        assert!(matches!(end, Ok(0) | Err(_)), "{end:?}");
        let _ = closed.send(());
    });
    // no compactor, and a conversation of three times max_live: the request is rewritten (an emergency trim), so
    // the turn is the proxy's to run
    let logs = LogDir::new("client-gone-read");
    let cfg = Config::parse(&format!("{}[upstream]\nurl = \"http://{up}\"\n[meta]\nswap_at = 1000\nmax_live = 3000\nchars_per_token = 1.0\n", logs.toml())).unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let base = format!("http://{}", serve_meta(app).await);
    let filler = "lorem ipsum dolor sit amet ".repeat(10);
    let mut msgs = vec![user("hi")];
    for i in 0..30 {
        msgs.push(json!({"role": "assistant", "content": format!("answer {i}")}));
        msgs.push(user(&format!("question {i}: {filler}")));
    }
    let body = json!({"model": "big", "max_tokens": 100, "stream": true, "system": "you are a test", "messages": msgs});
    let http = reqwest::Client::new();
    let mut r = http.post(format!("{base}/v1/messages")).header("x-claude-code-session-id", "sess-1").json(&body).send().await.unwrap();
    assert_eq!(r.headers()["x-meta-mode"], "meta");
    let first = r.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("message_start"), "{first:?}");
    drop(r);
    drop(http);
    tokio::time::timeout(Duration::from_secs(4), was_closed).await.expect("the reply was read on after the client had left").expect("the backend's side of the test failed");
}

/// A round after the first that fails: a client that does not stream gets an error with an error's status, not a
/// 200, and the turn's calls are counted all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_that_fails_is_an_error_for_the_client() {
    let mut s = Compacted::new("round-fails", "", true).await;
    s.msgs.push(user("RECALL the count, then BREAK"));
    let body = json!({"model": "big", "max_tokens": 100, "stream": false, "system": "you are a test", "tools": s.tools, "messages": s.msgs});
    let r = s.c.http.post(format!("{}/v1/messages", s.c.base)).header("x-claude-code-session-id", "sess-1").json(&body).send().await.unwrap();
    assert_eq!(r.status(), 502);
    assert_eq!(r.headers()["x-meta-mode"], "meta");
    let v: Value = r.json().await.unwrap();
    assert_eq!((&v["type"], &v["error"]["type"]), (&json!("error"), &json!("api_error")), "{v}");
    assert!(v["error"]["message"].as_str().unwrap().starts_with("upstream HTTP 500 Internal Server Error on the round after a tool call: "), "{v}");
    assert!(v.get("content").is_none(), "{v}");
    assert_eq!(s.c.status().await["stats"]["tool_calls"], 1);
    // a turn without a failure keeps the backend's status
    s.msgs.pop();
    let (t, _) = s.ask("RECALL the count", false).await;
    assert_eq!(texts(&t).len(), 2);
}

/// After a hidden round, a last reply that the backend could not take again as it came: one that calls our tool and
/// is cut off (the call gets a result), and one with nothing in it (the turn is not recorded). The next request is
/// a valid one in both cases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_last_reply_that_is_cut_off_or_empty() {
    let mut s = Compacted::new("last-reply", "", true).await;
    let assistants = |request: &Value| request["messages"].as_array().unwrap().iter().filter(|m| m["role"] == "assistant").cloned().collect::<Vec<_>>();
    for stream in [true, false] {
        // cut off in a second call: the client gets both texts and the backend's stop reason
        let (t, sent) = s.ask("CUTOFF", stream).await;
        assert_eq!(sent.len(), 2);
        assert_eq!((texts(&t), t.stop.as_str()), (vec!["let me check".to_string(), "one more".to_string()], "max_tokens"), "stream {stream}");
        assert!(t.message["content"].as_array().unwrap().iter().all(|b| b["type"] == "text"));
        // the next request holds the cut-off call, and its result rides with the client's message
        let (_, sent) = s.ask("thanks", stream).await;
        let seen = sent[0]["messages"].as_array().unwrap();
        let (cut_off, next) = (&seen[seen.len() - 2], seen.last().unwrap());
        assert_eq!(cut_off["content"], json!([{"type": "text", "text": "one more"}, {"type": "tool_use", "id": "cut_2", "name": "log_shell", "input": {"cmd": "grep -c x log.md"}}]));
        assert_eq!(next["content"], json!([{"type": "tool_result", "tool_use_id": "cut_2", "content": "[not run: the reply ended with the stop reason max_tokens]\n[exit code: 2]"}, {"type": "text", "text": "thanks"}]));
        assert!(seen[seen.len() - 4]["content"].to_string().contains("cut_1"), "the round before it is sent again too");
        assert!(uncursed::view::check_messages(seen).is_empty(), "stream {stream}: {:?}", uncursed::view::check_messages(seen));

        // a reply of only thinking, without a lookup and with no limit reached: the words say so, not that lookups ran
        // out
        let (t, sent) = s.ask("THINKONLY: which needle?", stream).await;
        assert_eq!(sent.len(), 1, "stream {stream}: no lookup");
        assert_eq!((texts(&t), t.stop.as_str()), (vec![NO_REPLY.to_string()], "end_turn"), "stream {stream}");

        // nothing after the lookup: the client has the first reply's text
        let (t, sent) = s.ask("EMPTYLAST", stream).await;
        assert_eq!(sent.len(), 2);
        assert_eq!((texts(&t), t.stop.as_str()), (vec!["let me check".to_string()], "end_turn"), "stream {stream}");
        // the next request has the client's copy of that turn: no empty message, and no hidden round
        let (_, sent) = s.ask("thanks", stream).await;
        let seen = sent[0]["messages"].as_array().unwrap();
        assert!(seen.iter().all(|m| m["content"].as_str().is_some_and(|c| !c.is_empty()) || m["content"].as_array().is_some_and(|c| !c.is_empty())), "stream {stream}: {seen:?}");
        assert_eq!(seen[seen.len() - 2], json!({"role": "assistant", "content": [{"type": "text", "text": "let me check"}]}));
        assert!(!assistants(&sent[0]).iter().any(|m| m["content"].to_string().contains("empty_1")));
        assert!(uncursed::view::check_messages(seen).is_empty(), "stream {stream}: {:?}", uncursed::view::check_messages(seen));
    }
    // per pass: cut_1 and cut_2 (refused), empty_1
    let stats = s.c.status().await["stats"].clone();
    assert_eq!((&stats["tool_calls"], &stats["tool_rounds"]), (&json!(6), &json!(4)), "{stats}");
}

/// A session with two turns that look the same to the client: each made one lookup, with a command of its own, and
/// then said "Yes.".
struct SameAnswer {
    s: Compacted,
    /// Each turn's hidden round as the backend saw it: the reply with the call, and the message with its result.
    rounds: [Vec<Value>; 2],
    /// The messages of the second turn's last request.
    last: Vec<Value>,
    /// Where the view of both turns began (x-meta-cut).
    cut: String,
}

/// The reply "Yes." as the backend sent it, and as the client sends it back.
fn yes() -> Value {
    json!({"role": "assistant", "content": [{"type": "text", "text": "Yes."}]})
}

async fn same_answer(test: &str) -> SameAnswer {
    let mut s = Compacted::new(test, "", true).await;
    let tools = has_tools(test);
    let (mut rounds, mut last, mut cuts) = (Vec::new(), Vec::new(), Vec::new());
    for word in ["one", "two"] {
        let (t, sent) = s.ask(&format!("YESMAN `echo {word}`"), true).await;
        assert_eq!((sent.len(), texts(&t), t.message.clone()), (2, vec!["Yes.".to_string()], yes()), "the turn of {word}");
        last = sent[1]["messages"].as_array().unwrap().clone();
        // the round has its turn's command, and what that command printed
        let round = last[last.len() - 2..].to_vec();
        let call = &round[0]["content"][0];
        assert_eq!((&call["name"], &call["input"]), (&json!("log_shell"), &json!({"cmd": format!("echo {word}")})), "{call}");
        let want = if tools { format!("{word}\n[exit code: 0]") } else { failed("log_shell") };
        assert_eq!(round[1]["content"], json!([tool_result(call["id"].as_str().unwrap(), &want)]));
        rounds.push(round);
        cuts.push(h(&t, "x-meta-cut"));
    }
    // these tests compare requests message by message: the turns are small, so that no compaction comes between them
    assert_eq!(cuts[0], cuts[1], "the view of the second turn begins where the first one's did");
    assert_ne!(rounds[0], rounds[1]);
    SameAnswer { s, rounds: [rounds[0].clone(), rounds[1].clone()], last, cut: cuts[0].clone() }
}

/// Two turns that look the same to the client keep their own hidden rounds: a later request holds each round before
/// its own "Yes.", and so it goes on from the request before it, message for message (the backend's prefix cache
/// hits, and the model reads no lookup that belongs to another turn).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turns_with_the_same_answer_keep_their_own_hidden_rounds() {
    let SameAnswer { mut s, rounds, last, cut } = same_answer("same-answer").await;
    let (t, sent) = s.ask("thanks", true).await;
    assert_eq!((sent.len(), h(&t, "x-meta-cut")), (1, cut), "one request, with the view of the turns before it");
    let seen = sent[0]["messages"].as_array().unwrap();
    // both rounds, each before its own "Yes.": the first with the first command and its result, the second with the second
    let answers: Vec<usize> = (0..seen.len()).filter(|&k| seen[k] == yes()).collect();
    assert_eq!(answers.len(), 2, "{seen:?}");
    for (turn, (&k, round)) in answers.iter().zip(&rounds).enumerate() {
        assert_eq!(seen[k - 2..k], round[..], "the hidden round before the \"Yes.\" of turn {turn}");
    }
    assert_eq!(seen.iter().filter(|m| m["role"] == "assistant" && m["content"].to_string().contains("\"tool_use\"")).count(), 2, "and no other call");
    // the request goes on from the last request of the turn before it
    assert!(seen.len() > last.len());
    for (k, m) in last.iter().enumerate() {
        assert_eq!(&seen[k], m, "message {k} of the third turn's request is not the one the second turn's last request had there");
    }
    assert_eq!(seen[last.len()..], [yes(), user("thanks")]);
    assert!(uncursed::view::check_messages(seen).is_empty(), "{:?}", uncursed::view::check_messages(seen));
    // one record a turn
    assert_eq!(s.c.status().await["store"]["expansions"], 2);
}

/// A client that goes back: it sends the history up to the first "Yes." and says something else. The request holds
/// the hidden round of that turn, and not the one of the turn that the client left behind. A client that changed a
/// message before a reply gets that turn as it has it, without a hidden round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_gets_the_hidden_round_of_its_own_turn() {
    let SameAnswer { mut s, rounds, cut, .. } = same_answer("branch").await;
    // the session ends with: the first question, "Yes.", the second question, "Yes."
    s.msgs.truncate(s.msgs.len() - 2);
    let (t, sent) = s.ask("and now?", true).await;
    assert_eq!((sent.len(), h(&t, "x-meta-cut")), (1, cut.clone()));
    let seen = sent[0]["messages"].as_array().unwrap();
    let n = seen.len();
    assert_eq!(seen[n - 4..n - 2], rounds[0][..], "the first turn's hidden round, before its \"Yes.\"");
    assert_eq!(seen[n - 2..], [yes(), user("and now?")]);
    assert!(!seen.iter().any(|m| rounds[1].contains(m)) && !sent[0]["messages"].to_string().contains("echo two"), "nothing of the second turn: {seen:?}");
    assert_eq!(seen.iter().filter(|m| m["content"].to_string().contains("\"tool_use\"")).count(), 1);
    assert!(uncursed::view::check_messages(seen).is_empty(), "{:?}", uncursed::view::check_messages(seen));

    // the client changes the first question (to one of the same size): the "Yes." after it is no longer the reply
    // to the messages that its record was made for
    let question = s.msgs.len() - 4;
    assert_eq!(s.msgs[question], user("YESMAN `echo one`"));
    s.msgs[question] = user("YESMAN `echo uno`");
    let (t, sent) = s.ask("and then?", true).await;
    assert_eq!((sent.len(), h(&t, "x-meta-cut")), (1, cut));
    let seen = sent[0]["messages"].as_array().unwrap();
    let n = seen.len();
    assert_eq!(seen[n - 5..n - 3], [user("YESMAN `echo uno`"), yes()], "the turn as the client has it");
    assert!(!sent[0]["messages"].to_string().contains("tool_use"), "no hidden round: {seen:?}");
    assert!(uncursed::view::check_messages(seen).is_empty(), "{:?}", uncursed::view::check_messages(seen));
}

/// A call of our tool whose input is no JSON object (here a string and a list): it is refused, and its tool_use
/// block goes back to the backend with an object as its input, in the next round and on the next turn. The Messages
/// API takes nothing else there, and a backend that refuses the block would refuse every later request of the
/// session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_whose_input_is_no_object_goes_back_with_one() {
    let mut s = Compacted::new("bad-input", "", true).await;
    let calls = json!({"role": "assistant", "content": [
        {"type": "tool_use", "id": "bad_1", "name": "log_shell", "input": {"_unparsed": "\"ls\""}},
        {"type": "tool_use", "id": "bad_2", "name": "log_shell", "input": {"_unparsed": "[1,2]"}}]});
    let refusal = "[not run: the log_shell tool takes one string parameter, cmd]\n[exit code: 2]";
    let results = json!({"role": "user", "content": [tool_result("bad_1", refusal), tool_result("bad_2", refusal)]});
    for stream in [true, false] {
        let (t, sent) = s.ask("BADINPUT", stream).await;
        assert_eq!((sent.len(), texts(&t)), (2, vec!["bad done".to_string()]), "stream {stream}");
        // the next round's request
        let seen = sent[1]["messages"].as_array().unwrap();
        assert_eq!(seen[seen.len() - 2..], [calls.clone(), results.clone()], "stream {stream}");
        assert!(uncursed::view::check_messages(seen).is_empty(), "stream {stream}: {:?}", uncursed::view::check_messages(seen));
        // the next turn's request
        let (_, sent) = s.ask("thanks", stream).await;
        let seen = sent[0]["messages"].as_array().unwrap();
        let n = seen.len();
        assert_eq!(seen[n - 4..n - 2], [calls.clone(), results.clone()], "stream {stream}");
        assert_eq!(seen[n - 2]["content"], json!([{"type": "text", "text": "bad done"}]));
        assert!(uncursed::view::check_messages(seen).is_empty(), "stream {stream}: {:?}", uncursed::view::check_messages(seen));
    }
    // every tool_use block that went to the backend in this session has an object as its input
    for request in s.mock.messages.lock().unwrap().iter() {
        for m in request["messages"].as_array().unwrap() {
            for b in m["content"].as_array().into_iter().flatten().filter(|b| b["type"] == "tool_use") {
                assert!(b["input"].is_object(), "{b}");
            }
        }
    }
    assert_eq!(s.c.status().await["stats"]["tool_calls"], 4);
}

/// `uncursed try-tool` names the tool as the config does: the name is in the text of a call that fails.
#[test]
fn try_tool_takes_the_name_from_the_config() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("e2e-try-tool-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let run = |config: &str| {
        let path = dir.join("config.toml");
        std::fs::write(&path, config).unwrap();
        // a log that is not there: the sandbox cannot start the command, and the result names the tool
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).arg("try-tool").arg(dir.join("no-such-log.md")).arg("true").arg("--config").arg(&path).output().unwrap();
        (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let cases = [("", "log_shell"), ("[tool]\nkind = \"python\"\n", "log_python"), ("[tool]\nname = \"recall\"\n", "recall"), ("[tool]\nkind = \"python\"\nname = \"recall\"\n", "recall")];
    let tools = has_tools("try_tool_takes_the_name_from_the_config");
    for (config, name) in cases {
        let (ok, stdout, stderr) = run(config);
        if tools {
            assert_eq!((ok, stdout.as_str()), (false, format!("[the {name} tool failed]\n[exit code: 1]\n").as_str()), "{config:?}: {stderr}");
        } else {
            assert!(!ok && stdout.is_empty() && stderr.contains("UNCURSED_TOOLS is not set"), "{config:?}: {stdout} {stderr}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `store.path` that starts with "file:" is a file name like any other. SQLite would read it as a URI, and the open
/// would then write to another file than the one that was looked at. Here the URI names a store of the removed
/// design: it must stay what it is. The proxy runs as a process of its own, because such a name is always taken from
/// the working directory, and the one of the tests is the checkout.
#[test]
fn a_store_path_that_starts_with_file_is_a_file_name() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("e2e-store-file-name-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // a store of the removed design, closed. As the URI "file:old.db" it is this file
    let old = dir.join("old.db");
    let conn = rusqlite::Connection::open(&old).unwrap();
    conn.execute_batch("CREATE TABLE messages (id INTEGER PRIMARY KEY, conv TEXT NOT NULL); CREATE TABLE episodes (id INTEGER PRIMARY KEY, conv TEXT NOT NULL);").unwrap();
    drop(conn);
    let before = std::fs::read(&old).unwrap();
    // the file of that name, empty: what a start of the proxy with this config makes
    let named = dir.join("file:old.db");
    std::fs::write(&named, "").unwrap();
    std::fs::write(dir.join("config.toml"), "[listen]\nport = 0\n[store]\npath = \"file:old.db\"\n[log]\ndir = \"logs\"\n").unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).args(["rebuild-logs", "config.toml"]).current_dir(&dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(std::fs::read(&old).unwrap() == before, "the store that the URI names is what it was, byte for byte");
    assert!(std::fs::read(&named).unwrap().starts_with(b"SQLite format 3"), "the file of that name is the store that was opened");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store of the build that kept a turn's hidden rounds without the turn's place: the open drops those records and
/// the journal says how many. The journal is the process's stdout, so a process of its own opens the store
/// (rebuild-logs: a store without a session gives it nothing else to print).
#[test]
fn the_journal_tells_of_the_expansions_that_an_open_drops() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("e2e-expansions-dropped-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // a store of this build, with the expansions table of the build before it and two rows
    let db = dir.join("store.db");
    drop(Store::open(&db).unwrap());
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch(
        "DROP TABLE expansions;
         CREATE TABLE expansions (conv TEXT NOT NULL, fp TEXT NOT NULL, thor TEXT NOT NULL, extras TEXT NOT NULL, created_ms INTEGER NOT NULL, PRIMARY KEY (conv, fp));
         INSERT INTO expansions VALUES ('c', 'fp1', '[]', '[]', 1), ('c', 'fp2', '[]', '[]', 2);",
    )
    .unwrap();
    drop(conn);
    std::fs::write(dir.join("config.toml"), "[listen]\nport = 0\n[store]\npath = \"store.db\"\n[log]\ndir = \"logs\"\n").unwrap();
    let journal = || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).args(["rebuild-logs", "config.toml"]).current_dir(&dir).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).lines().map(|l| serde_json::from_str::<Value>(l).expect("a line of the journal")).collect::<Vec<_>>()
    };
    let lines = journal();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!((&lines[0]["event"], &lines[0]["rows"]), (&json!("expansions_dropped"), &json!(2)), "{lines:?}");
    // the table is this build's now: the next open drops nothing and says nothing
    assert!(journal().is_empty());
    let conn = rusqlite::Connection::open(&db).unwrap();
    let columns: Vec<String> = conn.prepare("SELECT name FROM pragma_table_info('expansions')").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(columns, ["conv", "at", "fp", "thor", "extras", "created_ms"]);
    drop(conn);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Served by thor-router as a model of its own: what goes back upstream names the configured big-tier model and
/// carries x-localmaxxing (the router's loop guard).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upstream_model_and_hop_header() {
    let mock = Arc::new(Mock::default());
    let up = serve_mock(mock.clone()).await;
    let logs = LogDir::new("hop");
    let cfg = Config::parse(&format!("{}[upstream]\nurl = \"http://{up}\"\nmodel = \"Real-Big\"\n", logs.toml())).unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let addr = serve_meta(app).await;
    let http = reqwest::Client::new();
    let r = http.post(format!("http://{addr}/v1/messages")).json(&json!({"model": "QFN-3.8-MCTX-100m", "max_tokens": 5, "messages": [user("hi")]})).send().await.unwrap();
    assert!(r.status().is_success());
    assert_eq!(mock.messages.lock().unwrap().last().unwrap()["model"], "Real-Big");
    assert_eq!(mock.hop_headers.lock().unwrap().last().unwrap(), "1");
    // the client sent no session header: the proxy names the conversation for the router, with its own prefix
    assert!(mock.session_ids.lock().unwrap().last().unwrap().starts_with("uc-"));
    // pass-through paths are retargeted too (chat completions: the mock's compactor endpoint)
    let r = http.post(format!("http://{addr}/v1/chat/completions")).json(&json!({"model": "QFN-3.8-MCTX-100m", "messages": []})).send().await.unwrap();
    assert!(r.status().is_success());
    assert_eq!(mock.compactions.lock().unwrap().last().unwrap()["model"], "Real-Big");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upstream_down_and_garbage_bodies() {
    let logs = LogDir::new("down");
    let cfg = Config::parse(&format!("{}[upstream]\nurl = \"http://127.0.0.1:9\"\n", logs.toml())).unwrap();
    let app = Arc::new(App::new(cfg, Store::memory().unwrap()).unwrap());
    let addr = serve_meta(app).await;
    let http = reqwest::Client::new();
    let r = http.post(format!("http://{addr}/v1/messages")).body("not json").send().await.unwrap();
    assert_eq!(r.status(), 502);
    let r = http.post(format!("http://{addr}/v1/messages")).json(&json!({"messages": [{"role": "user", "content": "hi"}]})).send().await.unwrap();
    assert_eq!(r.status(), 502);
    let r = http.get(format!("http://{addr}/health")).send().await.unwrap();
    assert_eq!(r.status(), 200);
}

/// The API keys of the tests of cursed mode. The text of a key must reach no file name, no log, no store and no
/// journal: the tests look for it there.
const KEY: &str = "sk-cursed-test-key-0123456789";
const OTHER_KEY: &str = "sk-cursed-test-key-other-9876";

/// The name of a key's log directory: "k" and the first 32 hex digits of the SHA-1 of the key's text.
fn key_name(key: &str) -> String {
    use sha1::{Digest, Sha1};
    format!("k{}", hex::encode(&Sha1::digest(key.as_bytes())[..16]))
}

/// The note at the end of the system prompt of every rewritten request of a session with a key.
fn log_note(tool: &str, conv: &str) -> String {
    format!(
        "<conversation-log>\nEvery message of this conversation and of the other conversations made with the same API key is in log.md, and the `{tool}` tool gives you a shell in the directory that holds it. A header line there ends with the name of its conversation; this one is {conv}.\n</conversation-log>"
    )
}

/// The client's one tool in the tests of cursed mode.
fn bash() -> Value {
    json!({"name": "Bash", "description": "run", "input_schema": {"type": "object"}})
}

/// `uncursed --cursed` in front of the mock. Its config file, its store (a file: the tests read it for the key's
/// text) and its logs are in one directory of the test. No compactor: the sessions stay small and have no state.
struct Cursed {
    c: Client,
    mock: Arc<Mock>,
    dir: LogDir,
}

/// A client of the cursed proxy: the headers it sends (a session header, an API key: either, both or none) and its
/// messages so far.
struct Speaker {
    headers: Vec<(&'static str, String)>,
    msgs: Vec<Value>,
}

fn speaker(headers: &[(&'static str, &str)]) -> Speaker {
    Speaker { headers: headers.iter().map(|(name, value)| (*name, value.to_string())).collect(), msgs: Vec::new() }
}

impl Cursed {
    /// `config`: more of the config ([meta], [tool]).
    async fn new(test: &str, config: &str) -> Cursed {
        let dir = LogDir::new(test);
        std::fs::create_dir_all(&dir.0).unwrap();
        let mock = Arc::new(Mock::default());
        let up = serve_mock(mock.clone()).await;
        // port 0: the file is also the config that rebuild-logs runs with, and a test takes no fixed port
        let toml = format!("[listen]\nport = 0\n[store]\npath = {:?}\n[log]\ndir = {:?}\n[upstream]\nurl = \"http://{up}\"\n{config}", dir.0.join("store.db"), dir.0.join("logs"));
        std::fs::write(dir.0.join("config.toml"), &toml).unwrap();
        let mut cfg = Config::parse(&toml).unwrap();
        // what `uncursed --cursed` sets: the option is no key of the file
        cfg.cursed = true;
        let app = App::new(cfg, Store::open(&dir.0.join("store.db")).unwrap()).unwrap();
        let c = Client { http: reqwest::Client::new(), base: format!("http://{}", serve_meta(Arc::new(app)).await) };
        Cursed { c, mock, dir }
    }

    /// One turn of a speaker: it says `text`, and keeps the answer, so that its next turn sends it back. Returns what
    /// the client got and the requests the backend got for it.
    async fn ask(&self, who: &mut Speaker, text: &str, stream: bool) -> (Turn, Vec<Value>) {
        who.msgs.push(user(text));
        let before = self.mock.messages.lock().unwrap().len();
        let t = self.c.turn_as(&who.headers, json!([bash()]), &who.msgs, stream).await;
        who.msgs.push(t.message.clone());
        let sent = self.mock.messages.lock().unwrap()[before..].to_vec();
        (t, sent)
    }

    fn logs(&self) -> std::path::PathBuf {
        self.dir.0.join("logs")
    }

    /// The log.md in a directory of the log directory: a key's name, or the conv of a session with a log of its own.
    fn log(&self, name: &str) -> String {
        std::fs::read_to_string(self.logs().join(name).join("log.md")).unwrap()
    }
}

/// The header lines of a log, each cut at its spaces: "##", "#<position>", the role, the date, the time and, in the
/// log of a key, the conversation.
fn log_headers(log: &str) -> Vec<Vec<String>> {
    log.lines().filter(|l| l.starts_with("## #")).map(|l| l.split(' ').map(String::from).collect()).collect()
}

/// A log as it must be, its entries given as (position, role, conversation, text): the date and time of each header
/// are taken from the log itself. With a conversation the header has it as its fifth part.
fn log_of(log: &str, entries: &[(usize, &str, Option<&str>, &str)]) -> String {
    let stamps: Vec<String> = log_headers(log).iter().map(|h| format!("{} {}", h[3], h[4])).collect();
    assert_eq!(stamps.len(), entries.len(), "{log}");
    entries
        .iter()
        .zip(stamps)
        .map(|((position, role, conv, text), stamp)| match conv {
            Some(conv) => format!("## #{position} {role} {stamp} {conv}\n{text}\n"),
            None => format!("## #{position} {role} {stamp}\n{text}\n"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Every file and directory under `dir`, at any depth.
fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut all = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all.extend(walk(&path));
        }
        all.push(path);
    }
    all
}

/// Two sessions of one key, one sending it as x-api-key and the other as a bearer token, append to the key's one
/// log.md: in the order their messages are stored, each header with its conversation as a fifth part, positions
/// counted per session. The reply of a turn is in the log when the turn ends, and the request that brings it back
/// does not write it again; a client that sends it back changed has the changed one appended as well. A session
/// without a key has a log of its own and no tool. rebuild-logs writes the key's log again byte for byte. The text
/// of the key is in no file name, no log and not in the store (the journal: the test after this one).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sessions_of_a_key_share_one_log() {
    let p = Cursed::new("cursed-one-log", "").await;
    let mut a = speaker(&[("x-claude-code-session-id", "sess-a"), ("x-api-key", KEY)]);
    let bearer = format!("Bearer {KEY}");
    let mut b = speaker(&[("x-claude-code-session-id", "sess-b"), ("authorization", &bearer)]);
    let k = key_name(KEY);

    // the reply of a turn is in the key's log as soon as the turn is over, before any next request
    let (t, sent) = p.ask(&mut a, "alpha one", true).await;
    let ca = h(&t, "x-meta-conv");
    assert_eq!((h(&t, "x-meta-mode").as_str(), sent.len()), ("meta", 1));
    let log = p.log(&k);
    assert_eq!(log, log_of(&log, &[(0, "user", Some(&ca), "alpha one"), (1, "assistant", Some(&ca), "ok 1")]));
    let (t, _) = p.ask(&mut b, "beta one", false).await;
    let cb = h(&t, "x-meta-conv");
    assert_ne!(ca, cb, "two sessions");
    assert!(p.log(&k).ends_with(&format!(" {cb}\nok 1\n")), "the reply of a client that does not stream: {}", p.log(&k));
    // the next requests bring the replies back: they are not written again
    p.ask(&mut a, "alpha two", false).await;
    p.ask(&mut b, "beta two", true).await;
    // a client that sends a reply back changed: the changed one is stored and appended as well
    *a.msgs.last_mut().unwrap() = json!({"role": "assistant", "content": [{"type": "text", "text": "ok 3, edited"}]});
    let (t, _) = p.ask(&mut a, "alpha three", true).await;
    assert_eq!(texts(&t), ["ok 5"]);
    let log = p.log(&k);
    let (a_, b_) = (Some(ca.as_str()), Some(cb.as_str()));
    let want = [
        (0, "user", a_, "alpha one"),
        (1, "assistant", a_, "ok 1"),
        (0, "user", b_, "beta one"),
        (1, "assistant", b_, "ok 1"),
        (2, "user", a_, "alpha two"),
        (3, "assistant", a_, "ok 3"),
        (2, "user", b_, "beta two"),
        (3, "assistant", b_, "ok 3"),
        (3, "assistant", a_, "ok 3, edited"),
        (4, "user", a_, "alpha three"),
        (5, "assistant", a_, "ok 5"),
    ];
    assert_eq!(log, log_of(&log, &want));
    assert!(log_headers(&log).iter().all(|h| h.len() == 6), "five parts after the ##: {log}");

    // every request of the two sessions offered our tool, after the client's, and had the note of its session
    let requests = p.mock.messages.lock().unwrap().clone();
    assert_eq!(requests.len(), 5);
    for request in &requests {
        let conv = if request.to_string().contains("alpha") { &ca } else { &cb };
        assert_eq!(request["tools"], json!([bash(), uncursed::sandbox::tool_definition("log_shell", &uncursed::config::ToolCfg::default(), true)]));
        assert_eq!(request["system"], format!("you are a test\n\n{}", log_note("log_shell", conv)));
        assert!(uncursed::view::check_messages(request["messages"].as_array().unwrap()).is_empty());
    }

    // a session without a key: served as without --cursed, with a log of its own of four parts a header
    let mut n = speaker(&[("x-claude-code-session-id", "sess-n")]);
    let (t, sent) = p.ask(&mut n, "plain words", true).await;
    let cn = h(&t, "x-meta-conv");
    assert_eq!(h(&t, "x-meta-mode"), "raw");
    assert_eq!((&sent[0]["tools"], &sent[0]["system"]), (&json!([bash()]), &json!("you are a test")), "no tool, no note");
    p.ask(&mut n, "plain again", false).await;
    let plain = p.log(&cn);
    assert_eq!(plain, log_of(&plain, &[(0, "user", None, "plain words"), (1, "assistant", None, "ok 1"), (2, "user", None, "plain again")]));
    assert!(log_headers(&plain).iter().all(|h| h.len() == 5), "{plain}");

    // the log directories: the key's name and the session without a key
    let mut names: Vec<String> = std::fs::read_dir(p.logs()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    assert_eq!(names, [cn.clone(), k.clone()]);
    assert!(k.len() == 33 && k.starts_with('k') && k[1..].bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()), "{k}");
    // the store keeps each conversation's key by its name: NULL for the session without one
    let db = rusqlite::Connection::open(p.dir.0.join("store.db")).unwrap();
    let mut rows: Vec<(String, Option<String>)> = db.prepare("SELECT conv, key FROM convs").unwrap().query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    rows.sort();
    let mut want_rows = vec![(ca.clone(), Some(k.clone())), (cb.clone(), Some(k.clone())), (cn.clone(), None)];
    want_rows.sort();
    assert_eq!(rows, want_rows);
    drop(db);
    // the text of the key is in no name and in no file: not in a log, not in the store
    for path in walk(&p.dir.0) {
        assert!(!path.to_string_lossy().contains(KEY), "{}", path.display());
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            assert!(!bytes.windows(KEY.len()).any(|w| w == KEY.as_bytes()), "the key's text is in {}", path.display());
        }
    }

    // rebuild-logs: one line per log file, and the key's log again byte for byte, as it was appended
    let (key_log, plain_log) = (p.log(&k), p.log(&cn));
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).arg("rebuild-logs").arg(p.dir.0.join("config.toml")).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(String::from_utf8_lossy(&out.stdout), format!("{k}  11 messages  32 lines\n{cn}  3 messages  8 lines\n"));
    assert!(p.log(&k) == key_log, "the key's log, rebuilt: {}", p.log(&k));
    assert!(p.log(&cn) == plain_log);
}

/// The journal of the test above, which runs once more in a process of its own: the turns of the two sessions of
/// the key are marked as cursed, the session without a key has the one line `cursed_no_key`, and the text of the key
/// is nowhere in it.
#[test]
fn the_journal_of_cursed_mode() {
    let out = std::process::Command::new(std::env::current_exe().unwrap()).args(["the_sessions_of_a_key_share_one_log", "--exact", "--nocapture"]).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}\n{}", String::from_utf8_lossy(&out.stderr));
    assert!(!stdout.contains(KEY), "{stdout}");
    let events: Vec<Value> = stdout.lines().filter_map(|l| serde_json::from_str::<Value>(&l[l.find('{')?..]).ok()).collect();
    let of = |name: &str| events.iter().filter(|e| e["event"] == name).cloned().collect::<Vec<_>>();
    let turns = of("turn");
    let convs = |cursed: bool| {
        let mut c: Vec<String> = turns.iter().filter(|t| t.get("cursed").is_some() == cursed).map(|t| t["conv"].as_str().unwrap().to_string()).collect();
        c.sort();
        c.dedup();
        c
    };
    assert_eq!(turns.len(), 7, "{turns:?}");
    assert!(turns.iter().filter(|t| t.get("cursed").is_some()).all(|t| t["cursed"] == true), "{turns:?}");
    assert_eq!((convs(true).len(), convs(false).len()), (2, 1), "{turns:?}");
    let no_key = of("cursed_no_key");
    assert_eq!(no_key.len(), 1, "the first time the process sees the session, and only then: {no_key:?}");
    assert_eq!(no_key[0]["conv"], json!(convs(false)[0]));
}

/// The first request of a small session of a key offers the tool and the note, and the turn runs the model's calls:
/// the call reads the key's log.md (a line of the other session of the key, under its header), the client gets the
/// answer and no call, and every request the backend gets is a valid one. The next request of the session carries
/// the hidden round before its reply, and it goes on from the turn's last request (the backend's prefix cache).
/// count_tokens gets the body that the turn would send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_of_a_key_has_the_tool_from_its_first_request() {
    let p = Cursed::new("cursed-first-request", "").await;
    let tools = has_tools("a_session_of_a_key_has_the_tool_from_its_first_request");
    let mut b = speaker(&[("x-claude-code-session-id", "sess-b"), ("x-api-key", KEY)]);
    let (t, _) = p.ask(&mut b, "B-marker words", true).await;
    let cb = h(&t, "x-meta-conv");
    let mut a = speaker(&[("x-claude-code-session-id", "sess-a"), ("x-api-key", KEY)]);
    // the pattern does not match itself, so the one line it finds is B's
    let (t, sent) = p.ask(&mut a, "RECALL `grep -n -B1 'B-marke[r]' log.md`", true).await;
    let ca = h(&t, "x-meta-conv");
    assert_eq!((h(&t, "x-meta-mode").as_str(), h(&t, "x-meta-cut").as_str(), sent.len()), ("meta", "0", 2), "one lookup, then the answer");
    // the tool and the note from the first request on; the first request has the client's one message as it is
    let ours = uncursed::sandbox::tool_definition("log_shell", &uncursed::config::ToolCfg::default(), true);
    for request in &sent {
        assert_eq!(request["tools"], json!([bash(), ours]));
        assert_eq!(request["system"], format!("you are a test\n\n{}", log_note("log_shell", &ca)));
    }
    assert!(
        ours["description"].as_str().unwrap().contains(" /log (read-only, also the working directory) holds log.md, the log of every message of this conversation and of the other conversations made with the same API key, each under a header line \"## #<n> <role> <date> <time> <conversation>\" (UTC). "),
        "{ours}"
    );
    assert_eq!(sent[0]["messages"], json!(a.msgs[..1]));
    // the call ran over the key's log: B's line, under B's header
    let result = last_blocks(&sent[1])[0].clone();
    let want = if tools { format!("1-{}\n2:B-marker words\n[exit code: 0]", p.log(&key_name(KEY)).lines().next().unwrap()) } else { failed("log_shell") };
    assert_eq!(result, tool_result("mem_1", &want));
    if tools {
        assert!(want.starts_with("1-## #0 user ") && want.contains(&format!(" {cb}\n2:")), "{want}");
    }
    // the client gets the answer and no call
    assert!(t.message["content"].as_array().unwrap().iter().all(|b| b["type"] != "tool_use"), "{}", t.message);
    assert_eq!(texts(&t), ["let me check".to_string(), format!("found: {}", want.chars().take(60).collect::<String>())]);
    // the reply as the client got it is in the log, and nothing of the call
    let log = p.log(&key_name(KEY));
    assert!(log.ends_with(&format!(" {ca}\n[thinking] hmm\nlet me check\nfound: {}\n", want.chars().take(60).collect::<String>())), "{log}");
    assert!(!log.contains("mem_1") && !log.contains("→ log_shell"), "{log}");

    // count_tokens: the body that the next turn sends
    let mut next = a.msgs.clone();
    next.push(user("thanks"));
    let body = json!({"model": "big", "system": "you are a test", "tools": [bash()], "messages": next});
    let mut r = p.c.http.post(format!("{}/v1/messages/count_tokens", p.c.base));
    for (name, value) in &a.headers {
        r = r.header(*name, value);
    }
    let r = r.json(&body).send().await.unwrap();
    assert_eq!(r.headers()["x-meta-mode"], "meta");
    let counted = r.json::<Value>().await.unwrap()["input_tokens"].as_u64().unwrap() as usize;

    // the next request: the turn's last request, the reply as the backend saw it, and the new message
    let (_, sent2) = p.ask(&mut a, "thanks", true).await;
    let last = sent[1]["messages"].as_array().unwrap();
    let seen = sent2[0]["messages"].as_array().unwrap();
    assert_eq!(seen.len(), last.len() + 2, "{seen:?}");
    for (k, m) in last.iter().enumerate() {
        assert_eq!(&seen[k], m, "message {k} of the next request is not the one the turn's last request had there");
    }
    assert_eq!(seen[last.len()]["content"], json!([{"type": "text", "text": texts(&t)[1]}]));
    assert_eq!(seen[last.len() + 1], user("thanks"));
    assert_eq!(counted, seen.len(), "count_tokens counted the messages that the turn sent");
    // every request the backend got is a valid one
    for request in p.mock.messages.lock().unwrap().iter() {
        let msgs = request["messages"].as_array().unwrap();
        assert!(uncursed::view::check_messages(msgs).is_empty(), "{:?}", uncursed::view::check_messages(msgs));
    }
}

/// Two keys with the same session header are two conversations, and neither reaches the log of the other: a call in
/// the session of one key sees that key's log.md and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_does_not_reach_the_log_of_another() {
    let p = Cursed::new("cursed-two-keys", "").await;
    let tools = has_tools("a_key_does_not_reach_the_log_of_another");
    let mut a = speaker(&[("x-claude-code-session-id", "same"), ("x-api-key", KEY)]);
    let mut b = speaker(&[("x-claude-code-session-id", "same"), ("x-api-key", OTHER_KEY)]);
    let (ta, _) = p.ask(&mut a, "A-secret words", true).await;
    let a_log = p.logs().join(key_name(KEY)).join("log.md");
    let (tb, sent) = p.ask(&mut b, &format!("RECALL `cat log.md; ls -A /log; cat {}`", a_log.display()), true).await;
    assert_ne!(h(&ta, "x-meta-conv"), h(&tb, "x-meta-conv"), "the same session header with another key is another conversation");
    assert_eq!(sent.len(), 2);
    let (la, lb) = (p.log(&key_name(KEY)), p.log(&key_name(OTHER_KEY)));
    assert!(la.contains("\nA-secret words\n") && !la.contains("RECALL"), "{la}");
    assert!(!lb.contains("A-secret") && lb.contains("RECALL `cat log.md"), "{lb}");
    let result = last_blocks(&sent[1])[0]["content"].as_str().unwrap().to_string();
    if tools {
        // cat log.md: B's message alone. ls: log.md alone. A's log: not there
        let b_first = lb.split("\n\n## #").next().unwrap();
        assert_eq!(result, format!("{b_first}\nlog.md\ncat: {}: No such file or directory\n[exit code: 1]", a_log.display()));
        assert!(!result.contains("A-secret"));
    } else {
        assert_eq!(result, failed("log_shell"));
    }
}

/// A request that comes to the session of a key by its name alone (no key, and a session header made so that it
/// hashes like that session) is sent upstream as it came: no tool, no note, no x-meta headers, and nothing of it is
/// stored or written to a log. The key's session goes on as before. A bearer token that is empty is no key, also over
/// the wire, where the server hands "Bearer " on as "Bearer": no log of a key "Bearer" that such clients would share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_without_the_key_gets_nothing_of_its_session() {
    let p = Cursed::new("cursed-forged", "").await;
    let mut a = speaker(&[("x-claude-code-session-id", "sess-a"), ("x-api-key", KEY)]);
    let (ta, _) = p.ask(&mut a, "A-secret words", true).await;
    let before = p.log(&key_name(KEY));

    // "<key name>/sess-a" with no agent header hashes as "<key name>/sess-a/", the string of A's session
    let forged_id = format!("{}/sess-a", key_name(KEY));
    let mut f = Speaker { headers: vec![("x-claude-code-session-id", forged_id)], msgs: Vec::new() };
    let (tf, sent) = p.ask(&mut f, "forged hello", true).await;
    assert_eq!(h(&tf, "x-meta-mode"), "", "sent as it came, without the meta layer");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["system"], json!("you are a test"), "no note");
    assert_eq!(sent[0]["tools"], json!([bash()]), "no tool over a log");
    assert_eq!(p.log(&key_name(KEY)), before, "the key's log is what it was");
    let logs: Vec<String> = walk(&p.logs()).iter().filter(|f| f.ends_with("log.md")).map(|f| std::fs::read_to_string(f).unwrap()).collect();
    assert!(logs.iter().all(|l| !l.contains("forged hello")), "the forged request is in no log");

    // the key's session goes on as before
    let (ta2, _) = p.ask(&mut a, "A again", true).await;
    assert_eq!((h(&ta2, "x-meta-mode"), h(&ta2, "x-meta-conv")), ("meta".to_string(), h(&ta, "x-meta-conv")));

    // an empty bearer token, over the wire: the request is served as one without a key (a log of its own, no tool)
    let body = json!({"model": "big", "max_tokens": 100, "stream": false, "system": "you are a test", "messages": [user("empty token")]}).to_string();
    let request = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nAuthorization: Bearer \r\nx-claude-code-session-id: empty-token\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let addr = p.c.base.trim_start_matches("http://").to_string();
    let answer = tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        s.write_all(request.as_bytes()).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        out
    })
    .await
    .unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.to_ascii_lowercase().contains("\r\nx-meta-mode: raw\r\n"), "{answer}");
    assert!(!p.logs().join(key_name("Bearer")).exists(), "no log of a key \"Bearer\"");
}

/// A turn of a session of a key that ends without an answer (the lookups ran out, and the client gets the proxy's own
/// words) stores no reply, and neither does a turn whose round after a call fails. What such a client sends back is
/// stored with its next request, as any message of the client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_without_an_answer_stores_no_reply() {
    let p = Cursed::new("cursed-no-answer", "[tool]\nmax_rounds = 1\n").await;
    let mut a = speaker(&[("x-claude-code-session-id", "sess-a"), ("x-api-key", KEY)]);
    let (t, sent) = p.ask(&mut a, "STUBBORN: which needle?", true).await;
    let ca = h(&t, "x-meta-conv");
    assert_eq!((sent.len(), texts(&t)), (2, vec![no_answer(1)]));
    let log = p.log(&key_name(KEY));
    assert_eq!(log, log_of(&log, &[(0, "user", Some(&ca), "STUBBORN: which needle?")]), "no reply");
    // a round after a call that fails: the client gets an error, and nothing is kept of the turn
    a.msgs.push(user("RECALL the count, then BREAK"));
    let body = json!({"model": "big", "max_tokens": 100, "stream": false, "system": "you are a test", "tools": [bash()], "messages": a.msgs});
    let mut r = p.c.http.post(format!("{}/v1/messages", p.c.base));
    for (name, value) in &a.headers {
        r = r.header(*name, value);
    }
    assert_eq!(r.json(&body).send().await.unwrap().status(), 502);
    let log = p.log(&key_name(KEY));
    let words = no_answer(1);
    let want = [(0, "user", Some(ca.as_str()), "STUBBORN: which needle?"), (1, "assistant", Some(&ca), words.as_str()), (2, "user", Some(&ca), "RECALL the count, then BREAK")];
    assert_eq!(log, log_of(&log, &want), "the proxy's words came back with the request, and the failed turn left no reply");
}

/// A session of a key that is over max_live before any compaction: the emergency trim leaves its oldest messages out,
/// and the request keeps the tool over the key's log and the note.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_emergency_trim_keeps_the_note() {
    let p = Cursed::new("cursed-trim", "[meta]\nswap_at = 1000\nmax_live = 3000\nchars_per_token = 1.0\n").await;
    let mut a = speaker(&[("x-claude-code-session-id", "sess-a"), ("x-api-key", KEY)]);
    let filler = "lorem ipsum dolor sit amet ".repeat(10);
    a.msgs.push(user("hi"));
    for i in 0..30 {
        a.msgs.push(json!({"role": "assistant", "content": format!("answer {i}")}));
        a.msgs.push(user(&format!("question {i}: {filler}")));
    }
    a.msgs.push(json!({"role": "assistant", "content": "ok"}));
    let (t, sent) = p.ask(&mut a, "what now?", true).await;
    let (ca, cut) = (h(&t, "x-meta-conv"), h(&t, "x-meta-cut").parse::<usize>().unwrap());
    assert_eq!((h(&t, "x-meta-mode").as_str(), sent.len()), ("meta", 1));
    assert!(cut > 10 && h(&t, "x-meta-live-est").parse::<usize>().unwrap() <= 3_000, "the oldest messages are left out: cut {cut}");
    let request = &sent[0];
    assert_eq!(request["system"], format!("you are a test\n\n{}", log_note("log_shell", &ca)));
    assert_eq!(request["tools"], json!([bash(), uncursed::sandbox::tool_definition("log_shell", &uncursed::config::ToolCfg::default(), true)]));
    let warm = request["messages"][0]["content"][0]["text"].as_str().unwrap();
    assert!(warm.contains("(no compacted state yet)") && warm.contains("<compaction-gap>\nMessages #0–#"), "{warm}");
    assert!(uncursed::view::check_messages(request["messages"].as_array().unwrap()).is_empty());
    assert!(request.to_string().len() < 4_500, "{}", request.to_string().len());
}

/// `uncursed --cursed` is served: the option goes on to the start of the proxy, before or after the config, and a
/// port that is taken fails there as it does without the option. The usage names the option.
#[test]
fn the_option_cursed_is_served() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("e2e-cursed-option-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    std::fs::write(dir.join("config.toml"), format!("[listen]\nport = {port}\n[store]\npath = \"store.db\"\n[log]\ndir = \"logs\"\n")).unwrap();
    for args in [["--cursed", "config.toml"], ["config.toml", "--cursed"]] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).args(args).current_dir(&dir).output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(stderr.contains(&format!("cannot listen on 127.0.0.1:{port}")) && !stderr.contains("not built"), "{args:?}: {stderr}");
    }
    assert!(!dir.join("store.db").exists(), "the store is opened after the bind");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_uncursed")).arg("--help").output().unwrap();
    let usage = String::from_utf8_lossy(&out.stdout);
    assert!(usage.starts_with("usage: uncursed [--cursed] [config.toml]\n") && usage.ends_with("\noptions:\n  --cursed  one log for all sessions of a key\n"), "{usage}");
    drop(taken);
    let _ = std::fs::remove_dir_all(&dir);
}
