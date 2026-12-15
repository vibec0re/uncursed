//! HTTP: `/v1/messages` (rewritten; the model's calls of the log tool are run in the sandbox and answered inside the
//! one stream the client gets), `count_tokens` (rewritten), status pages, everything else passed through. Any
//! internal failure falls back to forwarding the client's request unchanged.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use hyper::{HeaderMap, Request, Response};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::app::{App, Prepared};
use crate::canon;
use crate::logfile;
use crate::sandbox::{self, Outcome};
use crate::sse::{self, Parser, Round};
use crate::view::Expansion;
use crate::{log, now_ms};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub type RespBody = UnsyncBoxBody<Bytes, BoxError>;

fn full(status: u16, ctype: &'static str, body: impl Into<Bytes>) -> Response<RespBody> {
    let mut r = Response::new(Full::new(body.into()).map_err(|never| match never {}).boxed_unsync());
    *r.status_mut() = hyper::StatusCode::from_u16(status).unwrap_or(hyper::StatusCode::INTERNAL_SERVER_ERROR);
    r.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(ctype));
    r
}

fn json_resp(status: u16, v: &Value) -> Response<RespBody> {
    full(status, "application/json", serde_json::to_vec_pretty(v).unwrap_or_default())
}

fn api_error(status: u16, kind: &str, msg: &str) -> Response<RespBody> {
    json_resp(status, &json!({"type": "error", "error": {"type": kind, "message": msg}}))
}

const SKIP_UP: [&str; 11] =
    ["connection", "keep-alive", "proxy-connection", "transfer-encoding", "te", "trailer", "upgrade", "host", "content-length", "accept-encoding", "expect"];
const SKIP_DOWN: [&str; 8] = ["connection", "keep-alive", "proxy-connection", "transfer-encoding", "te", "trailer", "upgrade", "content-length"];

fn upstream_headers(h: &HeaderMap, session: Option<&str>) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (k, v) in h {
        if !SKIP_UP.contains(&k.as_str()) {
            out.append(k.clone(), v.clone());
        }
    }
    if let Some(s) = session
        && let Ok(v) = HeaderValue::from_str(s)
    {
        out.insert(HeaderName::from_static("x-session-id"), v);
    }
    // lets thor-router refuse a call back that names this proxy's own (meta) model: that would loop
    // the header keeps the name x-localmaxxing after the fork: thor-router knows only this name, and it is not ours to change
    out.insert(HeaderName::from_static("x-localmaxxing"), HeaderValue::from_static("1"));
    out
}

fn copy_down(from: &HeaderMap, to: &mut HeaderMap, rewritten: bool) {
    for (k, v) in from {
        let k_s = k.as_str();
        if SKIP_DOWN.contains(&k_s) || (rewritten && k_s == "content-encoding") {
            continue;
        }
        to.append(k.clone(), v.clone());
    }
}

fn relay_body(resp: reqwest::Response) -> RespBody {
    let s = resp.bytes_stream().map(|r| r.map(Frame::data).map_err(|e| Box::new(e) as BoxError));
    StreamBody::new(s).boxed_unsync()
}

fn relay(resp: reqwest::Response, extra: &[(&'static str, String)]) -> Response<RespBody> {
    let status = resp.status();
    let mut headers = HeaderMap::new();
    copy_down(resp.headers(), &mut headers, false);
    let mut r = Response::new(relay_body(resp));
    *r.status_mut() = status;
    *r.headers_mut() = headers;
    add_headers(r.headers_mut(), extra);
    r
}

fn add_headers(h: &mut HeaderMap, extra: &[(&'static str, String)]) {
    for (k, v) in extra {
        if let Ok(v) = HeaderValue::from_str(v) {
            h.insert(HeaderName::from_static(k), v);
        }
    }
}

fn upstream_url(app: &App, req_uri: &hyper::Uri) -> String {
    let pq = req_uri.path_and_query().map_or("/", |p| p.as_str());
    format!("{}{}", app.cfg.upstream.url.trim_end_matches('/'), pq)
}

async fn read_body(app: &App, body: Incoming) -> Result<Bytes, Box<Response<RespBody>>> {
    let limit = app.cfg.upstream.max_body_mb * 1024 * 1024;
    match Limited::new(body, limit).collect().await {
        Ok(b) => Ok(retarget(app.cfg.upstream.model.as_deref(), b.to_bytes())),
        Err(e) => Err(Box::new(api_error(413, "request_too_large", &format!("cannot read request body: {e}")))),
    }
}

/// `upstream.model`: a JSON object body with a `model` gets that model instead (anything else is left alone).
fn retarget(model: Option<&str>, raw: Bytes) -> Bytes {
    let Some(model) = model else { return raw };
    if raw.iter().find(|c| !c.is_ascii_whitespace()) != Some(&b'{') {
        return raw;
    }
    match serde_json::from_slice::<Value>(&raw) {
        Ok(mut v) if v.get("model").is_some_and(|m| m.as_str() != Some(model)) => {
            v["model"] = Value::String(model.to_string());
            serde_json::to_vec(&v).map(Bytes::from).unwrap_or(raw)
        }
        _ => raw,
    }
}

pub async fn handle(app: Arc<App>, req: Request<Incoming>) -> Response<RespBody> {
    let path = req.uri().path().to_string();
    match (req.method().as_str(), path.as_str()) {
        ("GET", "/health") => json_resp(200, &json!({"ok": true, "impl": "uncursed"})),
        ("GET", "/meta/status") => json_resp(200, &app.status_json()),
        ("GET", p) if p.starts_with("/meta/conv/") => json_resp(200, &app.conv_json(&p["/meta/conv/".len()..])),
        ("POST", "/meta/ingest") => ingest(app, req).await,
        ("POST", "/v1/messages") => messages(app, req, false).await,
        ("POST", "/v1/messages/count_tokens") => messages(app, req, true).await,
        _ => passthrough(app, req).await,
    }
}

async fn ingest(app: Arc<App>, req: Request<Incoming>) -> Response<RespBody> {
    let (parts, body) = req.into_parts();
    let raw = match read_body(&app, body).await {
        Ok(b) => b,
        Err(r) => return *r,
    };
    let Ok(json) = serde_json::from_slice::<Value>(&raw) else { return api_error(400, "invalid_request_error", "body is not JSON") };
    if !json.get("messages").is_some_and(Value::is_array) {
        return api_error(400, "invalid_request_error", "body needs a messages array (an Anthropic Messages request)");
    }
    match app.ingest(&parts.headers, &json).await {
        Ok(v) => json_resp(200, &v),
        Err(e) => api_error(500, "api_error", &format!("ingest: {e}")),
    }
}

async fn passthrough(app: Arc<App>, req: Request<Incoming>) -> Response<RespBody> {
    let (parts, body) = req.into_parts();
    let raw = match read_body(&app, body).await {
        Ok(b) => b,
        Err(r) => return *r,
    };
    app.stat(|s| s.passthrough += 1);
    forward(&app, &parts, raw, None, &[]).await
}

async fn forward(app: &App, parts: &hyper::http::request::Parts, raw: Bytes, session: Option<&str>, extra: &[(&'static str, String)]) -> Response<RespBody> {
    let url = upstream_url(app, &parts.uri);
    let req = app.client.request(parts.method.clone(), url).headers(upstream_headers(&parts.headers, session)).body(raw);
    match req.send().await {
        Ok(resp) => relay(resp, extra),
        Err(e) => {
            app.stat(|s| s.upstream_errors += 1);
            api_error(502, "api_error", &format!("uncursed: upstream unreachable: {e}"))
        }
    }
}

async fn messages(app: Arc<App>, req: Request<Incoming>, count_only: bool) -> Response<RespBody> {
    let t0 = Instant::now();
    let (parts, body) = req.into_parts();
    let raw = match read_body(&app, body).await {
        Ok(b) => b,
        Err(r) => return *r,
    };
    let Ok(json) = serde_json::from_slice::<Value>(&raw) else { return forward(&app, &parts, raw, None, &[]).await };
    if !json.get("messages").is_some_and(Value::is_array) {
        return forward(&app, &parts, raw, None, &[]).await;
    }
    let stream = json.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let prep = match app.prepare(&parts.headers, &json, count_only) {
        Ok(p) => p,
        Err(e) => {
            // fail open: the client still gets an answer, just without the meta layer
            app.stat(|s| s.internal_errors += 1);
            log(json!({"event": "prepare_error", "error": e}));
            return forward(&app, &parts, raw, None, &[]).await;
        }
    };
    drop(json);
    let mut extra: Vec<(&'static str, String)> = vec![
        ("x-meta-mode", if prep.body.is_some() { "meta" } else { "raw" }.into()),
        ("x-meta-conv", prep.conv.clone()),
        ("x-meta-raw-est", prep.raw_est.to_string()),
        ("x-meta-live-est", prep.live_est.to_string()),
    ];
    if prep.body.is_some() {
        extra.push(("x-meta-cut", prep.cut.to_string()));
    }
    if let Some(id) = prep.state_id {
        extra.push(("x-meta-state", id.to_string()));
        extra.push(("x-meta-swap", (prep.swapped as u8).to_string()));
    }
    if let Some(j) = prep.job {
        extra.push(("x-meta-job", j.into()));
    }
    let up_bytes = match &prep.body {
        Some(b) => Bytes::from(serde_json::to_vec(b).unwrap_or_default()),
        None => raw.clone(),
    };
    let url = upstream_url(&app, &parts.uri);
    let headers = upstream_headers(&parts.headers, prep.session_header.as_deref());
    let resp = match app.client.post(&url).headers(headers.clone()).body(up_bytes).send().await {
        Ok(r) => r,
        Err(e) => {
            app.stat(|s| s.upstream_errors += 1);
            return api_error(502, "api_error", &format!("uncursed: upstream unreachable: {e}"));
        }
    };
    let backend = resp.headers().get("x-router-backend").and_then(|v| v.to_str().ok()).map(String::from);
    if !count_only {
        app.note_backend(&prep.conv, backend.as_deref());
        let mut event = json!({"event": "turn", "conv": prep.conv, "mode": if prep.body.is_some() { "meta" } else { "raw" }, "state": prep.state_id,
            "cut": prep.cut, "swap": prep.swapped, "raw_est": prep.raw_est, "live_est": prep.live_est, "job": prep.job,
            "backend": backend, "status": resp.status().as_u16(), "ttfb_ms": t0.elapsed().as_millis() as u64});
        // a session of an API key (cursed mode)
        if prep.key.is_some() {
            event["cursed"] = json!(true);
        }
        log(event);
    }
    let is_sse = resp.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|c| c.starts_with("text/event-stream"));
    let Some(body) = prep.body.clone() else { return relay(resp, &extra) };
    if count_only || !resp.status().is_success() {
        return relay(resp, &extra);
    }
    let turn = Turn::new(app.clone(), &prep, url, headers, body);
    if stream && is_sse {
        let status = resp.status();
        let mut h = HeaderMap::new();
        copy_down(resp.headers(), &mut h, true);
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(64);
        tokio::spawn(turn.run_stream(resp, tx));
        let s = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|x| (x, rx)) });
        let mut r = Response::new(StreamBody::new(s).boxed_unsync());
        *r.status_mut() = status;
        *r.headers_mut() = h;
        add_headers(r.headers_mut(), &extra);
        return r;
    }
    if !stream {
        let mut h = HeaderMap::new();
        copy_down(resp.headers(), &mut h, true);
        let (status, out) = turn.run_json(resp).await;
        let mut r = json_resp(status, &out);
        for (k, v) in &h {
            if k != CONTENT_TYPE {
                r.headers_mut().insert(k.clone(), v.clone());
            }
        }
        add_headers(r.headers_mut(), &extra);
        return r;
    }
    relay(resp, &extra)
}

enum Fail {
    /// The client went away: stop, drop the upstream stream (cancels the generation).
    Gone,
    Upstream(String),
}

/// One client turn in meta mode: relays the backend's replies (rounds, counted from 0), hides the calls of our tool,
/// runs them in the sandbox over the session's log.md (its own, or its key's) and asks for the next round with their
/// results.
struct Turn {
    app: Arc<App>,
    conv: String,
    /// Cursed mode: the name of the session's API key, whose log.md the calls read and the reply goes to
    /// (`Prepared::key`). None: the session's own log, and the reply waits for the client to send it back.
    key: Option<String>,
    /// The place of the turn's reply in the conversation (`Prepared::at`).
    at: String,
    /// The reply's position: it is message #n of the conversation (`Prepared::n`).
    n: usize,
    /// The name of our tool in this request.
    tool: String,
    url: String,
    headers: HeaderMap,
    body: Value,
    /// What the backend got to see in the first request of the turn, in estimated tokens.
    live_est: usize,
    next_idx: u64,
    sent_start: bool,
    /// Rounds that ended in calls of our tool alone: assistant + hidden results, as the backend saw them.
    thor_rounds: Vec<Value>,
    /// Blocks the client received, across rounds.
    visible: Vec<Value>,
    out_tokens: u64,
    calls: u64,
    rounds: u64,
    /// What the hidden rounds have added to the request so far, in estimated tokens: their assistant content and
    /// the results of their calls.
    hidden_est: usize,
    /// Set once our tool is taken away for the rest of the turn, with what struck: "rounds" or "budget". The
    /// requests from then on go out without the tool, so the model has to write its answer.
    forced: Option<&'static str>,
    /// When the turn began, and whether its end is written (`done_log`).
    began: Instant,
    logged: AtomicBool,
}

/// A turn that is dropped before its end is written: a client that does not stream has left, and the server drops
/// the turn with the connection. (A streaming turn runs in a task of its own and sees the client leave:
/// `run_stream`.) Its running calls are dropped with it, and each writes its line (`Unfinished`). Here the turn
/// writes its own, and its calls are counted.
impl Drop for Turn {
    fn drop(&mut self) {
        self.done_log("client-gone");
    }
}


/// The calls of our tool that one round may run. Each one beyond them gets a refusal as its result (loop.mjs:17,
/// MAX_CALLS_PER_ROUND).
const MAX_CALLS: usize = 8;

/// What the journal keeps of a call's input, in characters of its JSON text. A command may have 100,000 characters,
/// and a call that is refused for its length has more: one event is one line, and journald cuts a line at 48 kB.
const JOURNAL_INPUT_CHARS: usize = 2_000;

/// A call's input in its journal event: as it is when it is short. A long one becomes the first
/// JOURNAL_INPUT_CHARS characters of its JSON text, and `input_chars` says how long that text was.
fn journal_input(event: &mut Value, call: &Value) {
    let input = call.get("input").cloned().unwrap_or(Value::Null);
    let text = input.to_string();
    let chars = text.chars().count();
    if chars <= JOURNAL_INPUT_CHARS {
        event["input"] = input;
    } else {
        event["input"] = json!(text.chars().take(JOURNAL_INPUT_CHARS).collect::<String>());
        event["input_chars"] = json!(chars);
    }
}

/// The journal's line of a call that the turn drops before it has ended: the client left (`run_stream`), and the
/// call's sandbox ends with it. Without this line the journal would not tell that the call was made.
struct Unfinished<'a> {
    turn: &'a Turn,
    call: &'a Value,
    since: Instant,
    ended: bool,
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if !self.ended {
            let ms = self.since.elapsed().as_millis() as u64;
            let mut event = json!({"event": "tool_call", "conv": self.turn.conv, "tool": self.turn.tool, "input": null, "dropped": true, "ms": ms});
            journal_input(&mut event, self.call);
            log(event);
        }
    }
}

fn has_answer(blocks: &[Value]) -> bool {
    blocks.iter().any(|b| is_tool_use(b) || b.get("text").and_then(Value::as_str).is_some_and(|t| !t.trim().is_empty()))
}

fn is_tool_use(b: &Value) -> bool {
    b.get("type").and_then(Value::as_str) == Some("tool_use")
}

impl Turn {
    fn new(app: Arc<App>, prep: &Prepared, url: String, headers: HeaderMap, body: Value) -> Turn {
        Turn {
            app,
            conv: prep.conv.clone(),
            key: prep.key.clone(),
            at: prep.at.clone(),
            n: prep.n,
            tool: prep.tool.clone(),
            url,
            headers,
            body,
            live_est: prep.live_est,
            next_idx: 0,
            sent_start: false,
            thor_rounds: Vec::new(),
            visible: Vec::new(),
            out_tokens: 0,
            calls: 0,
            rounds: 0,
            hidden_est: 0,
            forced: None,
            began: Instant::now(),
            logged: AtomicBool::new(false),
        }
    }

    fn is_ours(&self, b: &Value) -> bool {
        is_tool_use(b) && b.get("name").and_then(Value::as_str) == Some(self.tool.as_str())
    }

    /// One call of our tool, from its start to its line in the journal: call `k` of its round. The line is written
    /// when the call ends, and not after the round's last call: a round that is dropped has then lost no line of a
    /// call that ended, and each call that it drops writes its own (`Unfinished`).
    async fn run_call(&self, k: usize, call: &Value) -> Outcome {
        let mut unfinished = Unfinished { turn: self, call, since: Instant::now(), ended: false };
        let r = self.outcome(k, call).await;
        unfinished.ended = true;
        self.journal(call, &r);
        r
    }

    /// What call `k` of a round ends as. The call is awaited here, in the turn's task, and the sandbox runs it in a
    /// task of its own (`Sandbox::run`): nothing on the way may hand the thread on.
    async fn outcome(&self, k: usize, call: &Value) -> Outcome {
        if k >= MAX_CALLS {
            return sandbox::not_run(&format!("at most {MAX_CALLS} calls per round"));
        }
        let text = match sandbox::call_text(&self.tool, self.app.cfg.tool.kind, call.get("input").unwrap_or(&Value::Null)) {
            Ok(text) => text,
            Err(refused) => return refused,
        };
        let Some(sb) = &self.app.sandbox else {
            return sandbox::failed(&self.tool, 127, format!("no sandbox: {} is not set", sandbox::TOOLS_ENV), 0);
        };
        // the file may not be there (the appends failed): the sandbox then cannot start the command, and that is
        // the call's result. A turn makes no log, and it takes no lock on one. A session of a key reads the key's log:
        // the sandbox mounts that one file, so a session of one key cannot read the log of another
        match logfile::log_path(&self.app.cfg.log.dir, self.key.as_deref().unwrap_or(&self.conv)) {
            Ok(log) => sb.run(&self.tool, Some(&log), text).await,
            Err(e) => sandbox::failed(&self.tool, 127, e, 0),
        }
    }

    /// The line of one call in the journal.
    fn journal(&self, call: &Value, r: &Outcome) {
        let mut event = json!({"event": "tool_call", "conv": self.conv, "tool": self.tool, "input": null, "exit": r.exit,
            "out_chars": r.out_chars, "shown_chars": r.shown_chars, "ms": r.ms});
        journal_input(&mut event, call);
        if r.timed_out {
            event["timed_out"] = json!(true);
        }
        for (key, value) in [("not_run", r.not_run_reason()), ("failed", r.failure.as_deref()), ("warning", r.warning.as_deref())] {
            if let Some(v) = value {
                event[key] = json!(v);
            }
        }
        log(event);
    }

    /// The tool_result block of one call. Only a call that failed is an error: a command that ends with another
    /// exit code than 0 has run, and a call that was not run says so in its text.
    fn result(call: &Value, r: Outcome) -> Value {
        let mut block = json!({"type": "tool_result", "tool_use_id": call.get("id"), "content": r.text});
        if r.failure.is_some() {
            block["is_error"] = json!(true);
        }
        block
    }

    /// Remember what the backend saw for this client message, so later turns replay it faithfully.
    fn record(&self, last: Value, extras: Vec<Value>) {
        let has_identity = has_answer(&self.visible);
        if !has_identity {
            return;
        }
        let mut thor = self.thor_rounds.clone();
        thor.push(last);
        // The key of the record: the turn's place (the hash of the messages before the reply) and what the client
        // saw of the reply. The place tells two turns apart that look the same to the client ("Yes." twice, each
        // after its own lookup). Two branches that have the same messages before a reply and the same visible reply
        // share a key (the reply was made again and reads the same): the newer record replaces the older one
        let fp = canon::fingerprint_blocks(&self.visible);
        if let Err(e) = self.app.store.put_expansion(&self.conv, &self.at, &fp, &Expansion { thor, extras }, now_ms()) {
            log(json!({"event": "expansion_error", "conv": self.conv, "error": e}));
        } else {
            self.app.stat(|s| s.expansions += 1);
        }
    }

    /// Cursed mode: a turn of a session of a key that ends with an answer has its reply, as the client got it, stored
    /// and appended to the key's log (`App::record_reply`), so that the last reply of a session is in the log too. It
    /// is called before the end of the message reaches the client: a client that has the whole reply finds it in the
    /// log. A turn without an answer (the proxy's own words stand in for it) stores nothing, and neither does one
    /// whose reply was no success: such a turn never gets here.
    fn keep_reply(&self) {
        if self.key.is_none() || !has_answer(&self.visible) {
            return;
        }
        let reply = json!({"role": "assistant", "content": self.visible});
        if let Err(e) = self.app.record_reply(&self.conv, &self.at, self.n, &reply) {
            log(json!({"event": "reply_error", "conv": self.conv, "error": e}));
        }
    }

    /// Decide after a finished round: Some(next round's extra messages) to continue, None when the turn is over.
    async fn after_round(&mut self, mut content: Vec<Value>, stop_reason: Option<&str>, round: u32) -> (bool, Option<(Value, Value)>) {
        // A call of our tool whose input is no JSON object (a string, a list, null) goes back to the backend in the
        // next round and on every later turn, and the Messages API takes only an object there: a backend that
        // refuses the block would refuse every later request of the session. Such an input becomes the object that
        // src/sse.rs makes of a call whose JSON was cut off. The call is refused as before: the object has no
        // string under the tool's parameter. The client's own calls are the client's, and are not touched
        for b in content.iter_mut().filter(|b| self.is_ours(b)) {
            if !b.get("input").is_some_and(Value::is_object) {
                let text = b.get("input").unwrap_or(&Value::Null).to_string();
                b["input"] = json!({"_unparsed": text});
            }
        }
        let (ours, vis): (Vec<Value>, Vec<Value>) = content.iter().cloned().partition(|b| self.is_ours(b));
        let has_client_tools = vis.iter().any(is_tool_use);
        self.visible.extend(vis);
        let empty = content.is_empty();
        let assistant = json!({"role": "assistant", "content": content});
        if ours.is_empty() {
            // a reply with nothing in it is not recorded: later turns would send an empty assistant message
            // between two others, and that is no valid request. They send the client's own copy of this turn
            // instead, without its hidden rounds
            if !self.thor_rounds.is_empty() && !empty {
                self.record(assistant, Vec::new());
            }
            return (true, None);
        }
        self.calls += ours.len() as u64;
        // Two kinds of reply end the turn with calls that are not run: one that did not stop for its tool calls
        // (cut off at max_tokens, say), and one that calls our tool although the request did not offer it any
        // more. Each call still gets a result: a recorded tool_use without one would make every later request of
        // the session invalid. The results ride with the client's next message, should the turn have given the
        // client anything to send back
        let refused = match stop_reason {
            Some("tool_use") => self.forced.map(|_| format!("the {} tool is no longer available in this turn", self.tool)),
            Some(other) => Some(format!("the reply ended with the stop reason {other}")),
            None => Some("the reply ended without a stop reason".to_string()),
        };
        if let Some(reason) = refused {
            let refuse = |c: &Value| {
                let r = sandbox::not_run(&reason);
                self.journal(c, &r);
                Turn::result(c, r)
            };
            self.record(assistant, ours.iter().map(refuse).collect());
            return (true, None);
        }
        // side by side: the calls of one round do not wait for each other, only for a free slot of the sandbox
        let outcomes = futures_util::future::join_all(ours.iter().enumerate().map(|(k, c)| self.run_call(k, c))).await;
        let mut results: Vec<Value> = ours.iter().zip(outcomes).map(|(c, r)| Turn::result(c, r)).collect();
        if has_client_tools {
            // the client's own tool calls go out now; our results ride along with their results next turn
            self.record(assistant, results);
            return (true, None);
        }
        // what this round adds to the next request, by the estimate that live_est is made with
        let cpt = self.app.cfg.meta.chars_per_token;
        let added = canon::tokens(canon::msg_chars(&assistant), cpt) + canon::tokens(canon::msg_chars(&json!({"role": "user", "content": results})), cpt);
        self.hidden_est += added;
        if round + 1 >= self.app.cfg.tool.max_rounds {
            self.forced = Some("rounds");
        } else if self.live_est + self.hidden_est > self.app.cfg.meta.max_live {
            self.forced = Some("budget");
        }
        if self.forced.is_some() {
            // one last round without our tool, so the model has to write its answer
            results.push(json!({"type": "text", "text": format!("The {} tool is no longer available in this turn. Answer the request now with what you have found so far.", self.tool)}));
        }
        let user = json!({"role": "user", "content": results});
        self.thor_rounds.push(assistant.clone());
        self.thor_rounds.push(user.clone());
        (false, Some((assistant, user)))
    }

    async fn resend(&mut self, extra: (Value, Value), stream: bool) -> Result<reqwest::Response, String> {
        if let Some(m) = self.body.get_mut("messages").and_then(Value::as_array_mut) {
            m.push(extra.0);
            m.push(extra.1);
        }
        self.body["stream"] = Value::Bool(stream);
        if self.forced.is_some() {
            let tool = self.tool.clone();
            if let Some(ts) = self.body.get_mut("tools").and_then(Value::as_array_mut) {
                ts.retain(|t| t.get("name").and_then(Value::as_str) != Some(tool.as_str()));
            }
        }
        let bytes = serde_json::to_vec(&self.body).unwrap_or_default();
        let resp = self.app.client.post(&self.url).headers(self.headers.clone()).body(bytes).send().await.map_err(|e| format!("upstream: {e}"))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let t = resp.text().await.unwrap_or_default();
            return Err(format!("upstream HTTP {st} on the round after a tool call: {}", t.chars().take(300).collect::<String>()));
        }
        Ok(resp)
    }

    /// The end of a turn: its calls are counted, and a turn that had calls gets its line in the journal. Every way
    /// out of a turn comes through here, and the first one counts: a turn that is dropped comes through its `Drop`.
    fn done_log(&self, outcome: &str) {
        if self.logged.swap(true, Ordering::Relaxed) {
            return;
        }
        self.app.note_tool(&self.conv, self.calls, self.rounds.saturating_sub(1));
        if self.calls > 0 {
            let mut event = json!({"event": "tool_turn", "conv": self.conv, "calls": self.calls, "rounds": self.rounds, "ms": self.began.elapsed().as_millis() as u64, "outcome": outcome});
            if let Some(what) = self.forced {
                event["forced"] = json!(what);
            }
            log(event);
        }
    }

    /// The proxy's own words when a turn would otherwise end with nothing visible. They say what ended it: a limit
    /// that took the tool away (and the model still wrote nothing), or the model, which ended its reply without text on
    /// its own. Until 2026-12-14 the words of a limit were shown for both, and Qwen4 had ended 4 of 1,282 replies of
    /// one session that way, each with only its thinking and after no lookup.
    fn no_answer(&self) -> String {
        let tail = "before an answer was written. Ask again to continue.)";
        match self.forced {
            Some("rounds") => {
                let n = self.app.cfg.tool.max_rounds;
                format!("(uncursed: the lookups of this turn ran out ({n} round{}) {tail}", if n == 1 { "" } else { "s" })
            }
            Some(_) => format!("(uncursed: the lookups of this turn reached the context limit ({} tokens) {tail}", self.app.cfg.meta.max_live),
            None => "(uncursed: the model ended its reply without writing an answer. Ask again to continue.)".to_string(),
        }
    }

    async fn send(&self, tx: &mpsc::Sender<Result<Frame<Bytes>, BoxError>>, v: &Value) -> Result<(), Fail> {
        tx.send(Ok(Frame::data(sse::encode(v)))).await.map_err(|_| Fail::Gone)
    }

    async fn stream_round(&mut self, resp: reqwest::Response, tx: &mpsc::Sender<Result<Frame<Bytes>, BoxError>>) -> Result<Round, Fail> {
        let mut parser = Parser::default();
        let mut round = Round::default();
        let mut map: HashMap<u64, Option<u64>> = HashMap::new();
        let mut s = resp.bytes_stream();
        let mut events = Vec::new();
        loop {
            let chunk = s.next().await;
            let done = chunk.is_none();
            match chunk {
                Some(Ok(c)) => events.extend(parser.push(&c)),
                Some(Err(e)) => return Err(Fail::Upstream(format!("upstream stream: {e}"))),
                None => events.extend(parser.finish()),
            }
            for ev in events.drain(..) {
                let Ok(v) = serde_json::from_str::<Value>(&ev.data) else { continue };
                round.on_event(&v);
                let idx = v.get("index").and_then(Value::as_u64).unwrap_or(0);
                match v.get("type").and_then(Value::as_str).unwrap_or("") {
                    "message_start" => {
                        if !self.sent_start {
                            self.sent_start = true;
                            self.send(tx, &v).await?;
                        }
                    }
                    "content_block_start" => {
                        if self.is_ours(v.get("content_block").unwrap_or(&Value::Null)) {
                            map.insert(idx, None);
                        } else {
                            let ci = self.next_idx;
                            self.next_idx += 1;
                            map.insert(idx, Some(ci));
                            let mut v2 = v.clone();
                            v2["index"] = json!(ci);
                            self.send(tx, &v2).await?;
                        }
                    }
                    "content_block_delta" | "content_block_stop" => {
                        if let Some(Some(ci)) = map.get(&idx) {
                            let mut v2 = v.clone();
                            v2["index"] = json!(ci);
                            self.send(tx, &v2).await?;
                        }
                    }
                    "message_delta" | "message_stop" => {}
                    _ => self.send(tx, &v).await?,
                }
            }
            if done {
                return Ok(round);
            }
        }
    }

    async fn finish_stream(&mut self, tx: &mpsc::Sender<Result<Frame<Bytes>, BoxError>>, delta: Option<Value>) -> Result<(), Fail> {
        if !has_answer(&self.visible) {
            let words = self.no_answer();
            let i = self.next_idx;
            self.next_idx += 1;
            self.send(tx, &json!({"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}})).await?;
            self.send(tx, &json!({"type": "content_block_delta", "index": i, "delta": {"type": "text_delta", "text": words}})).await?;
            self.send(tx, &json!({"type": "content_block_stop", "index": i})).await?;
            self.visible.push(json!({"type": "text", "text": words}));
        }
        let mut d = delta.unwrap_or_else(|| json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {}}));
        if !self.visible.iter().any(is_tool_use) && d.pointer("/delta/stop_reason").and_then(Value::as_str) == Some("tool_use") {
            d["delta"]["stop_reason"] = json!("end_turn");
        }
        if !d.get("usage").is_some_and(Value::is_object) {
            d["usage"] = json!({});
        }
        d["usage"]["output_tokens"] = json!(self.out_tokens);
        self.send(tx, &d).await?;
        self.send(tx, &json!({"type": "message_stop"})).await
    }

    async fn run_stream(mut self, first: reqwest::Response, tx: mpsc::Sender<Result<Frame<Bytes>, BoxError>>) {
        let mut resp = first;
        for round in 0u32.. {
            self.rounds += 1;
            // A reply that holds only calls of our tool sends the client nothing, so no failed send tells that the
            // client has left. Reading the reply, the calls and the next request are therefore raced against the
            // client's end. The client is looked at first: a reply is not read on for a client that has left, and
            // dropping the read drops the upstream stream (cancels the generation)
            let read = tokio::select! {
                biased;
                _ = tx.closed() => Err(Fail::Gone),
                read = self.stream_round(resp, &tx) => read,
            };
            let r = match read {
                Ok(r) => r,
                Err(Fail::Gone) => return self.done_log("client-gone"),
                Err(Fail::Upstream(e)) => {
                    let _ = self.send(&tx, &json!({"type": "error", "error": {"type": "api_error", "message": e}})).await;
                    return self.done_log("upstream-error");
                }
            };
            if r.error.is_some() {
                return self.done_log("upstream-error-event"); // already forwarded
            }
            self.out_tokens += r.output_tokens();
            // Dropping the round's work drops its calls, and a dropped call ends its sandbox (`Sandbox::run`) and
            // writes its line in the journal (`Unfinished`). The round is polled first, so that a round whose calls
            // were started is counted in the journal
            let after = tokio::select! {
                biased;
                after = self.after_round(r.content(), r.stop_reason(), round) => Some(after),
                _ = tx.closed() => None,
            };
            let Some((done, next)) = after else { return self.done_log("client-gone") };
            if done {
                self.keep_reply();
                let _ = self.finish_stream(&tx, r.message_delta.clone()).await;
                return self.done_log("ok");
            }
            let Some(next) = next else { return self.done_log("ok") };
            // the client is looked at first: nothing is sent upstream for a client that has left
            let sent = tokio::select! {
                biased;
                _ = tx.closed() => None,
                sent = self.resend(next, true) => Some(sent),
            };
            resp = match sent {
                None => return self.done_log("client-gone"),
                Some(Ok(r)) => r,
                Some(Err(e)) => {
                    let _ = self.send(&tx, &json!({"type": "error", "error": {"type": "api_error", "message": e}})).await;
                    return self.done_log("upstream-error");
                }
            };
        }
    }

    /// The turn of a client that does not stream: the status and the body it gets. The status is the first reply's,
    /// unless a round fails: the client then gets 502 with the error, not a 200 that it would read as a message.
    async fn run_json(mut self, first: reqwest::Response) -> (u16, Value) {
        let status = first.status().as_u16();
        let mut resp = first;
        let mut first_msg: Option<Value> = None;
        for round in 0u32.. {
            self.rounds += 1;
            let v: Value = match resp.json().await {
                Ok(v) => v,
                Err(e) => {
                    self.done_log("upstream-error");
                    return (502, json!({"type": "error", "error": {"type": "api_error", "message": format!("upstream: {e}")}}));
                }
            };
            if first_msg.is_none() {
                first_msg = Some(v.clone());
            }
            self.out_tokens += v.pointer("/usage/output_tokens").and_then(Value::as_u64).unwrap_or(0);
            let content = v.get("content").and_then(Value::as_array).cloned().unwrap_or_default();
            let stop = v.get("stop_reason").and_then(Value::as_str).map(String::from);
            let (done, next) = self.after_round(content, stop.as_deref(), round).await;
            if done || next.is_none() {
                let mut out = first_msg.unwrap_or(v.clone());
                self.keep_reply();
                if !has_answer(&self.visible) {
                    let words = self.no_answer();
                    self.visible.push(json!({"type": "text", "text": words}));
                }
                out["content"] = Value::Array(self.visible.clone());
                let mut stop = stop.unwrap_or_else(|| "end_turn".into());
                if stop == "tool_use" && !self.visible.iter().any(is_tool_use) {
                    stop = "end_turn".into();
                }
                out["stop_reason"] = json!(stop);
                if !out.get("usage").is_some_and(Value::is_object) {
                    out["usage"] = json!({});
                }
                out["usage"]["output_tokens"] = json!(self.out_tokens);
                self.done_log("ok");
                return (status, out);
            }
            resp = match self.resend(next.unwrap_or_default(), false).await {
                Ok(r) => r,
                Err(e) => {
                    self.done_log("upstream-error");
                    return (502, json!({"type": "error", "error": {"type": "api_error", "message": e}}));
                }
            };
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_input_is_cut_in_the_journal() {
        // a short input is the event's input as it came, in its place among the keys
        let mut event = json!({"event": "tool_call", "input": null, "ms": 1});
        journal_input(&mut event, &json!({"id": "a", "input": {"cmd": "grep -c x log.md"}}));
        assert_eq!(event.to_string(), r#"{"event":"tool_call","input":{"cmd":"grep -c x log.md"},"ms":1}"#);
        // a command of 100,005 characters: the first 2,000 characters of the input's JSON text, and its length
        let long = format!("echo {}", "ä".repeat(100_000));
        let mut event = json!({"event": "tool_call", "input": null, "ms": 1});
        journal_input(&mut event, &json!({"id": "a", "input": {"cmd": long}}));
        let text = event["input"].as_str().expect("a cut input is a text");
        assert_eq!(text.chars().count(), JOURNAL_INPUT_CHARS);
        assert!(text.starts_with(r#"{"cmd":"echo äää"#), "{}", text.chars().take(20).collect::<String>());
        assert_eq!(event["input_chars"], json!(100_015));
        assert!(event.to_string().len() < 5_000, "one line of a journal");
        // exactly at the limit nothing is cut, and a call without an input has none
        let fits = "x".repeat(JOURNAL_INPUT_CHARS - 10);
        let mut event = json!({"input": null});
        journal_input(&mut event, &json!({"input": {"cmd": fits}}));
        assert_eq!((event["input"]["cmd"].as_str().map(str::len), event.get("input_chars")), (Some(JOURNAL_INPUT_CHARS - 10), None));
        let mut event = json!({"input": 1});
        journal_input(&mut event, &json!({"id": "a"}));
        assert_eq!(event, json!({"input": null}));
    }
}
