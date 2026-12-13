//! uncursed [--cursed] [config.toml]          serve (default config: ./config.toml); --cursed: one log per API key
//! uncursed replay <captures-dir> [...]       offline: what the meta layer would do with captured traffic
//! uncursed try-compact <request.json> [...]  one real rebuild job on a captured request, printed
//! uncursed rebuild-logs [config.toml]        every log.md again (a session's, or a key's), from the store
//! uncursed try-tool <log.md> <text> [...]    one call of the model's tool over a log, printed

use std::collections::HashSet;
use std::convert::Infallible;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use serde_json::{Value, json};
use tokio::signal::unix::{SignalKind, signal};

use uncursed::app::App;
use uncursed::compactor::{self, Job};
use uncursed::config::Config;
use uncursed::plan::{self, Conversation, JobPlan, Kind};
use uncursed::sandbox::{self, Sandbox};
use uncursed::store::Store;
use uncursed::{log, logfile, proxy, replay, view};

const USAGE: &str = "usage: uncursed [--cursed] [config.toml]\n       uncursed replay <captures-dir> [--config config.toml] [--lag N] [--state-tokens N] [--swap-at N] [--json]\n       uncursed try-compact <request.json> [--config config.toml] [--cut N]\n       uncursed rebuild-logs [config.toml]\n       uncursed try-tool <log.md> <text> [--config config.toml]\noptions:\n  --cursed  one log for all sessions of a key";

/// What the command line of the serve mode asks for.
#[derive(Debug, PartialEq)]
struct ServeArgs {
    config: PathBuf,
    cursed: bool,
}

/// `[--cursed] [config.toml]`, the option before or after the path. None: more than one path (print the usage).
fn serve_args(args: &[OsString]) -> Option<ServeArgs> {
    let (mut config, mut cursed) = (None::<PathBuf>, false);
    for a in args {
        if a == "--cursed" {
            cursed = true;
        } else if config.is_none() {
            config = Some(PathBuf::from(a));
        } else {
            return None;
        }
    }
    Some(ServeArgs { config: config.unwrap_or_else(|| "config.toml".into()), cursed })
}

/// The config that `serve` runs with: the file's, in the mode of the command line. --cursed is not a key of the file
/// (Config::cursed): each deployed instance is one model name, and the mode is the daemon's.
fn serve_config(args: &ServeArgs) -> Result<Config, String> {
    let mut cfg = Config::load(&args.config)?;
    cfg.cursed = args.cursed;
    Ok(cfg)
}

fn runtime() -> Result<tokio::runtime::Runtime, ExitCode> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| {
        eprintln!("uncursed: cannot start the async runtime: {e}");
        ExitCode::FAILURE
    })
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    match args.first().and_then(|a| a.to_str()) {
        Some("replay") => return replay::main(&args[1..]),
        Some("try-compact") => {
            return match runtime() {
                Ok(rt) => rt.block_on(try_compact(&args[1..])),
                Err(c) => c,
            };
        }
        Some("rebuild-logs") => return rebuild_logs(&args[1..]),
        Some("try-tool") => {
            return match runtime() {
                Ok(rt) => rt.block_on(try_tool(&args[1..])),
                Err(c) => c,
            };
        }
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        _ => {}
    }
    let Some(args) = serve_args(&args) else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    let cfg = match serve_config(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("uncursed: {}: {e}", args.config.display());
            return ExitCode::FAILURE;
        }
    };
    match runtime() {
        Ok(rt) => rt.block_on(serve(cfg)),
        Err(c) => c,
    }
}

async fn serve(cfg: Config) -> ExitCode {
    // bound before the store is opened: opening creates the file and writes the schema, so a start with the config
    // of a proxy that is running must fail here, with that proxy's store untouched. (A store that holds a table of the
    // removed design, written by localmaxxing or by a build of uncursed that still had the hand-built views, is
    // refused by the open itself, before it writes to it: Store::open.)
    let (host, port) = (cfg.listen.host.clone(), cfg.listen.port);
    let listener = match tokio::net::TcpListener::bind((host.as_str(), port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("uncursed: cannot listen on {host}:{port}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let store = match Store::open(std::path::Path::new(&cfg.store.path)) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("uncursed: store {}: {e}", cfg.store.path);
            return ExitCode::FAILURE;
        }
    };
    let app = match App::new(cfg, store) {
        Ok(a) => Arc::new(a),
        Err(e) => {
            eprintln!("uncursed: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = check_tool(app.cfg.meta.enabled, app.sandbox.as_ref()).await {
        eprintln!("uncursed: {e}");
        return ExitCode::FAILURE;
    }
    let (mut term, mut int) = match (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) {
        (Ok(t), Ok(i)) => (t, i),
        _ => {
            eprintln!("uncursed: cannot install signal handlers");
            return ExitCode::FAILURE;
        }
    };
    log(json!({"event": "listening", "host": host, "port": port, "upstream": app.cfg.upstream.url, "store": app.cfg.store.path,
        "log": app.cfg.log.dir, "meta": app.cfg.meta.enabled, "tool": app.sandbox.as_ref().map(|s| json!({"kind": s.kind().as_str(), "scope": s.scoped()})), "compactors": app.cfg.compactor.backends.iter().map(|b| b.name.clone()).collect::<Vec<_>>()}));

    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(60));
    let graceful = GracefulShutdown::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((sock, _)) => {
                    let _ = sock.set_nodelay(true);
                    let app = app.clone();
                    let svc = service_fn(move |req| {
                        let app = app.clone();
                        async move { Ok::<_, Infallible>(proxy::handle(app, req).await) }
                    });
                    let conn = graceful.watch(http.serve_connection(TokioIo::new(sock), svc));
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
            _ = term.recv() => break,
            _ = int.recv() => break,
        }
    }
    drop(listener);
    let drain = std::env::var("UNCURSED_DRAIN_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(600u64);
    log(json!({"event": "shutdown", "drain_s": drain}));
    let how = tokio::select! {
        _ = graceful.shutdown() => "drained",
        _ = tokio::time::sleep(Duration::from_secs(drain)) => "drain-timeout",
        _ = term.recv() => "second-signal",
        _ = int.recv() => "second-signal",
    };
    log(json!({"event": "stopped", "how": how}));
    ExitCode::SUCCESS
}

/// The meta layer gives the model its tool. So it does not start without the tool's programs, or with a sandbox that
/// cannot run a command. With the meta layer off no turn has the tool, and nothing is asked of it.
async fn check_tool(meta: bool, sandbox: Option<&Sandbox>) -> Result<(), String> {
    match (meta, sandbox) {
        (false, _) => Ok(()),
        (true, Some(sandbox)) => sandbox.self_check().await,
        (true, None) => Err(sandbox::NO_TOOLS.into()),
    }
}

/// `uncursed try-tool <log.md> <text> [--config config.toml]`: one call of the configured tool over a file, the way
/// a turn makes it, and its result text on stdout. Without --config the defaults hold. A failure of the sandbox has
/// its reason on stderr: it is not part of the result text.
async fn try_tool(args: &[OsString]) -> ExitCode {
    let (mut rest, mut config) = (Vec::new(), None::<PathBuf>);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--config" {
            config = it.next().map(PathBuf::from);
            if config.is_none() {
                eprintln!("{USAGE}");
                return ExitCode::FAILURE;
            }
        } else {
            rest.push(a);
        }
    }
    let [log, text] = rest[..] else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    let Some(text) = text.to_str() else {
        eprintln!("uncursed: try-tool: the text is not UTF-8");
        return ExitCode::FAILURE;
    };
    let cfg = match config {
        Some(path) => match Config::load(&path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("uncursed: {}: {e}", path.display());
                return ExitCode::FAILURE;
            }
        },
        None => Config::default(),
    };
    let Some(tools) = std::env::var_os(sandbox::TOOLS_ENV) else {
        eprintln!("uncursed: try-tool: {}", sandbox::NO_TOOLS);
        return ExitCode::FAILURE;
    };
    let sandbox = match Sandbox::open(std::path::Path::new(&tools), &cfg.tool) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("uncursed: try-tool: {}: {e}", sandbox::TOOLS_ENV);
            return ExitCode::FAILURE;
        }
    };
    // the configured name, as a turn has it when the client has no tool of that name
    let name = cfg.tool.tool_name();
    // the text goes the way a call's input goes, so what a turn would refuse is refused here
    let input = json!({ sandbox::parameter(cfg.tool.kind): text });
    let r = match sandbox::call_text(name, cfg.tool.kind, &input) {
        Ok(text) => sandbox.run(name, Some(std::path::Path::new(log)), text).await,
        Err(refused) => refused,
    };
    println!("{}", r.text);
    if let Some(warning) = &r.warning {
        eprintln!("uncursed: try-tool: the sandbox wrote: {warning}");
    }
    match &r.failure {
        Some(reason) => {
            eprintln!("uncursed: try-tool: the sandbox did not start the command: {reason}");
            ExitCode::FAILURE
        }
        None => ExitCode::SUCCESS,
    }
}

/// `uncursed rebuild-logs [config.toml]`: writes every log.md again from the store, a session's own and a key's
/// (cursed mode: the sessions of the key in one file), whatever the option of the proxy is. One line per log file:
/// the conv or the key, messages, lines. (Before them, the first run on a store whose hidden rounds cannot be placed
/// prints the journal line
/// `expansions_dropped` of the open: Store::open.) It does not run beside the proxy of that config: a message the
/// proxy stores during the run could miss the new file.
fn rebuild_logs(args: &[OsString]) -> ExitCode {
    if args.len() > 1 {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    }
    let path = args.first().map_or_else(|| PathBuf::from("config.toml"), PathBuf::from);
    let cfg = match Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("uncursed: {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };
    // the proxy's port is taken before the store is opened, as in `serve`, and held until the rebuild is done. The
    // rebuild writes every prompt as plain text, and the lines of the new files into the store: with the config of a
    // proxy that is running, the bind fails and that proxy's store stays untouched. No proxy can start with this
    // config during the run either. The host is one address (Config::validate), so this bind sees what `serve`
    // would take
    let (host, port) = (cfg.listen.host.as_str(), cfg.listen.port);
    let _port_held = match std::net::TcpListener::bind((host, port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("uncursed: rebuild-logs: cannot take {host}:{port}: {e}. If a proxy is listening there, stop it first: the logs are not rebuilt beside a running proxy");
            return ExitCode::FAILURE;
        }
    };
    // opening a store that is not there would make an empty one
    if !std::path::Path::new(&cfg.store.path).exists() {
        eprintln!("uncursed: store {}: no such file", cfg.store.path);
        return ExitCode::FAILURE;
    }
    let store = match Store::open(std::path::Path::new(&cfg.store.path)) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("uncursed: store {}: {e}", cfg.store.path);
            return ExitCode::FAILURE;
        }
    };
    match logfile::rebuild_all(&store, &cfg.log.dir, |name, messages, lines| println!("{name}  {messages} messages  {lines} lines")) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("uncursed: rebuild-logs: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Run one rebuild job from scratch on a captured request and print what the backend would get.
async fn try_compact(args: &[OsString]) -> ExitCode {
    let (mut file, mut config, mut cut_arg) = (None::<PathBuf>, None::<PathBuf>, None::<usize>);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.to_str().unwrap_or("") {
            "--config" => config = it.next().map(PathBuf::from),
            "--cut" => cut_arg = it.next().and_then(|v| v.to_str()).and_then(|v| v.parse().ok()),
            _ => file = Some(PathBuf::from(a)),
        }
    }
    let Some(file) = file else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    let cfg = match Config::load(&config.unwrap_or_else(|| "config.toml".into())) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config: {e}");
            return ExitCode::FAILURE;
        }
    };
    let body: Value = match std::fs::read_to_string(&file).map_err(|e| e.to_string()).and_then(|t| serde_json::from_str(&t).map_err(|e| e.to_string())) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{}: {e}", file.display());
            return ExitCode::FAILURE;
        }
    };
    let meta = &cfg.meta;
    let msgs: Vec<Value> = body.get("messages").and_then(Value::as_array).cloned().unwrap_or_default();
    let c = Conversation::from_body(&body, meta.chars_per_token);
    let cut = match cut_arg.or_else(|| plan::choose_cut(&c, 0, meta.keep_tail, meta.max_job_input)) {
        Some(k) if k >= 1 && k + 2 <= c.n() && c.roles[k] == "assistant" => k,
        _ => {
            eprintln!("no usable cut (need an assistant message with at least two messages after it, within max_job_input from the start)");
            return ExitCode::FAILURE;
        }
    };
    let store = Store::memory().expect("in-memory sqlite");
    let compactor = match compactor::Compactor::new(cfg.compactor.clone(), meta.clone()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let verbatim: HashSet<String> = view::extract_verbatim(&msgs, cut, meta).reminders.into_iter().collect();
    let input = compactor::render_slice(&msgs, 0, cut, &verbatim, meta.compactor_result_chars);
    eprintln!("rebuild from scratch: messages #0–#{} ({} est. tokens of {} in the conversation), compactor input {} chars", cut - 1, c.span(0, cut), c.raw_live(), input.len());
    let job = Job {
        conv: "try".into(),
        plan: JobPlan { kind: Kind::I, base: None, input_from: 0, cut, p_since_rebuild: 0 },
        cut_hash: c.chain[cut].clone(),
        base_state: Default::default(),
        input,
        avoid: None,
    };
    match compactor.run(&store, job).await {
        Ok(r) => {
            let row = store.state(r.state_id).ok().flatten().expect("state just written");
            let state: compactor::State = serde_json::from_str(&row.state).unwrap_or_default();
            let tool = view::tool_name_for(&body, cfg.tool.tool_name());
            let v = view::extract_verbatim(&msgs, cut, meta);
            // no line: a captured request has no log
            let warm = view::render_warm(cut, &tool, cfg.tool.kind, None, &v, &state.render_md());
            let warm_tokens = uncursed::canon::tokens(warm.len(), meta.chars_per_token);
            println!("{warm}\n");
            eprintln!(
                "backend {} in {:.1} s; state {} tok, warm block {} tok ({} reminders, {} dropped); live context would be {} instead of {}",
                r.backend,
                r.ms as f64 / 1000.0,
                row.tokens,
                warm_tokens,
                v.reminders.len(),
                v.dropped,
                c.sys_tools + warm_tokens + c.span(cut, c.n()),
                c.raw_live()
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("job failed: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A directory for one test under target/tmp, removed again when the test ends, also when it fails. A relative
    /// path: cargo runs tests in the package directory, and the name of that directory must not get into a store
    /// path (a checkout under a directory called localmaxxing would trip the store guard).
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Scratch {
            let dir = std::path::Path::new("target/tmp").join(format!("{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Scratch(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn parse(args: &[&str]) -> Option<ServeArgs> {
        serve_args(&args.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn serve_args_take_cursed_before_or_after_the_config() {
        let want = |config: &str, cursed| Some(ServeArgs { config: config.into(), cursed });
        assert_eq!(parse(&[]), want("config.toml", false));
        assert_eq!(parse(&["my.toml"]), want("my.toml", false));
        assert_eq!(parse(&["--cursed"]), want("config.toml", true));
        assert_eq!(parse(&["--cursed", "my.toml"]), want("my.toml", true));
        assert_eq!(parse(&["my.toml", "--cursed"]), want("my.toml", true));
        assert_eq!(parse(&["a.toml", "b.toml"]), None);
        assert_eq!(parse(&["a.toml", "--cursed", "b.toml"]), None);
    }

    #[tokio::test]
    async fn a_taken_port_fails_before_the_store_is_opened() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        // a relative path: cargo runs tests in the package directory, and the name of that directory must not get into
        // the store path (a checkout under a directory called localmaxxing would trip the store guard)
        let dir = std::path::Path::new("target/tmp").join(format!("taken-port-{}", std::process::id()));
        let db = dir.join("store.db");
        let cfg = Config::parse(&format!("[listen]\nport = {}\n[store]\npath = {:?}\n", taken.local_addr().unwrap().port(), db.to_str().unwrap())).unwrap();
        assert_eq!(serve(cfg).await, ExitCode::FAILURE);
        assert!(!dir.exists(), "neither the store nor its directory was made");
    }

    #[test]
    fn usage_names_the_option() {
        assert!(USAGE.ends_with("\noptions:\n  --cursed  one log for all sessions of a key"), "{USAGE}");
        assert!(!USAGE.contains("not built"));
    }

    /// --cursed is served: it reaches the proxy through its config, and the file cannot set it.
    #[test]
    fn the_option_cursed_reaches_the_config() {
        let scratch = Scratch::new("serve-config");
        let path = scratch.0.join("config.toml");
        std::fs::write(&path, "[listen]\nport = 4302\n").unwrap();
        for cursed in [false, true] {
            let cfg = serve_config(&ServeArgs { config: path.clone(), cursed }).unwrap();
            assert_eq!((cfg.cursed, cfg.listen.port), (cursed, 4302));
        }
        std::fs::write(&path, "cursed = true\n").unwrap();
        let err = serve_config(&ServeArgs { config: path.clone(), cursed: true }).unwrap_err();
        assert!(err.contains("unknown field `cursed`"), "{err}");
        assert!(serve_config(&ServeArgs { config: scratch.0.join("missing.toml"), cursed: true }).is_err());
    }

    /// A store of the build before cursed mode (its convs table has no column `key`) gets the column, NULL in every
    /// row, and its sessions keep their logs: a rebuild writes each one as it was.
    #[test]
    fn rebuild_logs_keeps_the_logs_of_a_store_before_cursed_mode() {
        let scratch = Scratch::new("rebuild-logs-before-cursed");
        let dir = &scratch.0;
        let (config, db, logs) = (dir.join("config.toml"), dir.join("store.db"), dir.join("logs"));
        std::fs::write(&config, format!("[listen]\nport = 0\n[store]\npath = {:?}\n[log]\ndir = {:?}\n", db.to_str().unwrap(), logs.to_str().unwrap())).unwrap();
        let args = [OsString::from(&config)];
        let msgs = [json!({"role": "user", "content": "hi"}), json!({"role": "assistant", "content": "hello"})];
        let chain = uncursed::canon::chain(&msgs);
        let rows: Vec<uncursed::store::MsgRow> = msgs
            .iter()
            .enumerate()
            .map(|(i, m)| uncursed::store::MsgRow { hash: chain[i + 1].clone(), idx: i, role: uncursed::canon::role(m).into(), tokens: 1, body: uncursed::canon::canonical(m).to_string() })
            .collect();
        let store = Store::open(&db).unwrap();
        store.insert_messages("c0123", &rows, 0).unwrap();
        store.put_conv(&uncursed::store::ConvRow { conv: "c0123".into(), requests: 2, ..Default::default() }).unwrap();
        drop(store);
        assert_eq!(rebuild_logs(&args), ExitCode::SUCCESS);
        let log = std::fs::read_to_string(logs.join("c0123/log.md")).unwrap();
        assert_eq!(log, "## #0 user 1970-01-01 00:00\nhi\n\n## #1 assistant 1970-01-01 00:00\nhello\n");
        // the convs table as the build before this step had it
        rusqlite::Connection::open(&db).unwrap().execute_batch("ALTER TABLE convs DROP COLUMN key").unwrap();
        assert_eq!(rebuild_logs(&args), ExitCode::SUCCESS);
        assert_eq!(std::fs::read_to_string(logs.join("c0123/log.md")).unwrap(), log, "the session's own log, as it was");
        let conn = rusqlite::Connection::open(&db).unwrap();
        let row: (String, i64, Option<String>) = conn.query_row("SELECT conv, requests, key FROM convs", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!(row, ("c0123".to_string(), 2, None));
    }

    #[tokio::test]
    async fn the_meta_layer_does_not_start_without_the_tool() {
        let err = check_tool(true, None).await.unwrap_err();
        assert!(err.starts_with("UNCURSED_TOOLS is not set") && err.contains("./result/bin/uncursed") && err.contains("nix develop"), "{err}");
        assert_eq!(check_tool(false, None).await, Ok(()), "with the meta layer off nothing needs the tool");
        // with the tool's programs the check is one call in the sandbox
        let Some(tools) = std::env::var_os(sandbox::TOOLS_ENV) else {
            println!("UNCURSED_TOOLS is not set: this test started no sandbox");
            return;
        };
        for kind in ["shell", "python"] {
            let cfg = Config::parse(&format!("[tool]\nkind = {kind:?}\n")).unwrap();
            let sandbox = Sandbox::open(std::path::Path::new(&tools), &cfg.tool).unwrap();
            assert_eq!(check_tool(true, Some(&sandbox)).await, Ok(()), "{kind}");
        }
    }

    #[tokio::test]
    async fn try_tool_runs_one_call_over_a_file() {
        assert!(USAGE.contains("uncursed try-tool <log.md> <text> [--config config.toml]"));
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        // the usage: no text, a third argument, --config without a file
        for bad in [&["log.md"][..], &["log.md", "true", "more"], &["log.md", "true", "--config"]] {
            assert_eq!(try_tool(&args(bad)).await, ExitCode::FAILURE, "{bad:?}");
        }
        assert_eq!(try_tool(&args(&["log.md", "true", "--config", "target/tmp/no-such-config.toml"])).await, ExitCode::FAILURE);
        if std::env::var_os(sandbox::TOOLS_ENV).is_none() {
            println!("UNCURSED_TOOLS is not set: this test started no sandbox");
            assert_eq!(try_tool(&args(&["log.md", "true"])).await, ExitCode::FAILURE, "no tool without its programs");
            return;
        }
        let scratch = Scratch::new("try-tool");
        let (log, config) = (scratch.0.join("log.md"), scratch.0.join("config.toml"));
        std::fs::write(&log, "## #0 user 2026-12-12 09:05\nhi\n").unwrap();
        std::fs::write(&config, "[tool]\nkind = \"python\"\n").unwrap();
        let (log, config) = (log.to_str().unwrap(), config.to_str().unwrap());
        // the defaults (no config file), a command that fails, a text that starts with a dash, and the other kind
        assert_eq!(try_tool(&args(&[log, "grep -c hi log.md"])).await, ExitCode::SUCCESS);
        assert_eq!(try_tool(&args(&[log, "exit 3"])).await, ExitCode::SUCCESS, "the command's exit code is in the text");
        assert_eq!(try_tool(&args(&[log, "-x"])).await, ExitCode::SUCCESS);
        assert_eq!(try_tool(&args(&["--config", config, log, "print(open('log.md').read())"])).await, ExitCode::SUCCESS);
        // a sandbox that cannot start the command
        assert_eq!(try_tool(&args(&["target/tmp/no-such-dir/log.md", "true"])).await, ExitCode::FAILURE);
    }

    #[test]
    fn rebuild_logs_writes_the_logs_of_a_store() {
        assert!(USAGE.contains("uncursed rebuild-logs [config.toml]"));
        let scratch = Scratch::new("rebuild-logs");
        let dir = &scratch.0;
        let (config, db, logs) = (dir.join("config.toml"), dir.join("store.db"), dir.join("logs"));
        // port 0: rebuild-logs takes the port of its config, and a test takes no fixed one
        std::fs::write(&config, format!("[listen]\nport = 0\n[store]\npath = {:?}\n[log]\ndir = {:?}\n", db.to_str().unwrap(), logs.to_str().unwrap())).unwrap();
        let args = [OsString::from(&config)];
        assert_eq!(rebuild_logs(&args), ExitCode::FAILURE, "no store");
        assert!(!db.exists() && !logs.exists(), "and none was made");
        assert_eq!(rebuild_logs(&[OsString::from(&config), OsString::from("more")]), ExitCode::FAILURE);

        // a store whose messages are in no log: two messages, no line
        let msgs = [json!({"role": "user", "content": "hi"}), json!({"role": "assistant", "content": "hello\nthere"})];
        let chain = uncursed::canon::chain(&msgs);
        let rows: Vec<uncursed::store::MsgRow> = msgs
            .iter()
            .enumerate()
            .map(|(i, m)| uncursed::store::MsgRow { hash: chain[i + 1].clone(), idx: i, role: uncursed::canon::role(m).into(), tokens: 1, body: uncursed::canon::canonical(m).to_string() })
            .collect();
        let store = Store::open(&db).unwrap();
        store.insert_messages("c0123", &rows, 0).unwrap();
        drop(store);
        assert_eq!(rebuild_logs(&args), ExitCode::SUCCESS);
        assert_eq!(std::fs::read_to_string(logs.join("c0123/log.md")).unwrap(), "## #0 user 1970-01-01 00:00\nhi\n\n## #1 assistant 1970-01-01 00:00\nhello\nthere\n");
        assert_eq!(std::fs::read_dir(logs.join("c0123")).unwrap().count(), 1, "the temporary file is gone");
        let store = Store::open(&db).unwrap();
        assert_eq!((store.log_line("c0123", &chain[1]).unwrap(), store.log_line("c0123", &chain[2]).unwrap()), (Some(1), Some(4)));
    }

    #[test]
    fn rebuild_logs_with_a_taken_port_fails_before_the_store_is_opened() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let scratch = Scratch::new("rebuild-logs-taken-port");
        let dir = &scratch.0;
        let (db, logs) = (dir.join("store.db"), dir.join("logs"));
        let config = |name: &str, port: u16| {
            let path = dir.join(name);
            std::fs::write(&path, format!("[listen]\nport = {port}\n[store]\npath = {:?}\n[log]\ndir = {:?}\n", db.to_str().unwrap(), logs.to_str().unwrap())).unwrap();
            [OsString::from(path)]
        };
        // a store with one message that is in no log
        let store = Store::open(&db).unwrap();
        let row = uncursed::store::MsgRow { hash: "h1".into(), idx: 0, role: "user".into(), tokens: 1, body: r#"{"role":"user","content":"hi"}"#.into() };
        store.insert_messages("c", &[row], 1).unwrap();
        drop(store);
        let before = std::fs::read(&db).unwrap();

        // the config of a proxy that is running
        assert_eq!(rebuild_logs(&config("taken.toml", taken.local_addr().unwrap().port())), ExitCode::FAILURE);
        assert!(std::fs::read(&db).unwrap() == before, "the store was not opened: it is the file it was, byte for byte");
        assert!(!logs.exists(), "and no log was written");

        // the same store and log directory with a port that is free: now the store is opened and the log written
        assert_eq!(rebuild_logs(&config("free.toml", 0)), ExitCode::SUCCESS);
        assert!(std::fs::read(&db).unwrap() != before, "the rebuild does write to this store: the line of the message");
        assert_eq!(std::fs::read_to_string(logs.join("c/log.md")).unwrap(), "## #0 user 1970-01-01 00:00\nhi\n");
    }

    /// rebuild-logs opens the store as `serve` does: a store of the removed design (localmaxxing's, or one of a build
    /// of uncursed that still had the hand-built views) is refused, and neither it nor a log is written.
    #[test]
    fn rebuild_logs_refuses_a_store_of_the_removed_design() {
        let scratch = Scratch::new("rebuild-logs-old-store");
        let dir = &scratch.0;
        let (config, db, logs) = (dir.join("config.toml"), dir.join("store.db"), dir.join("logs"));
        std::fs::write(&config, format!("[listen]\nport = 0\n[store]\npath = {:?}\n[log]\ndir = {:?}\n", db.to_str().unwrap(), logs.to_str().unwrap())).unwrap();
        // messages as that design stored them, and its table of archive entries
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE messages (id INTEGER PRIMARY KEY, conv TEXT NOT NULL, hash TEXT NOT NULL, idx INTEGER NOT NULL, role TEXT NOT NULL,
                 tokens INTEGER NOT NULL, body TEXT NOT NULL, text TEXT NOT NULL, created_ms INTEGER NOT NULL, UNIQUE (conv, hash));
             INSERT INTO messages (conv, hash, idx, role, tokens, body, text, created_ms) VALUES ('c', 'h1', 0, 'user', 1, '{\"role\":\"user\",\"content\":\"hi\"}', 'hi', 1);
             CREATE TABLE episodes (id INTEGER PRIMARY KEY, conv TEXT NOT NULL, title TEXT NOT NULL);",
        )
        .unwrap();
        drop(conn);
        let before = std::fs::read(&db).unwrap();
        assert_eq!(rebuild_logs(&[OsString::from(&config)]), ExitCode::FAILURE);
        assert!(std::fs::read(&db).unwrap() == before, "the store is the file it was, byte for byte");
        assert!(!logs.exists(), "and no log was written");
        let mut left: Vec<_> = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().file_name()).collect();
        left.sort();
        assert_eq!(left, ["config.toml", "store.db"], "nothing was made next to the store");
    }
}
