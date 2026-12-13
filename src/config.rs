//! TOML config, snake_case keys, every value has a default except the compactor backends.

use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listen: Listen,
    pub upstream: Upstream,
    pub store: StoreCfg,
    pub log: LogCfg,
    pub meta: Meta,
    pub tool: ToolCfg,
    pub compactor: Compactor,
    /// `uncursed --cursed`: the sessions of one API key share one log.md. The option of the command line, not a key
    /// of the file: each deployed instance is one model name, and the mode is the daemon's.
    #[serde(skip)]
    pub cursed: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Listen {
    pub host: String,
    pub port: u16,
}

impl Default for Listen {
    fn default() -> Self {
        Listen { host: "127.0.0.1".into(), port: 4300 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Upstream {
    /// Where the rewritten requests go (thor-router). Everything that is not /v1/messages is proxied unchanged.
    pub url: String,
    /// Header names whose first present value identifies the conversation (with `agent_headers`).
    pub session_headers: Vec<String>,
    pub agent_headers: Vec<String>,
    /// Request body limit in MB (the client sends the whole, ever-growing history).
    pub max_body_mb: usize,
    /// When set, the `model` of every JSON request sent upstream is replaced by this. Needed when the router serves
    /// this proxy as a model of its own (a `tier = "meta"` backend): the call back must name a big-tier model.
    pub model: Option<String>,
}

impl Default for Upstream {
    fn default() -> Self {
        Upstream {
            url: "http://127.0.0.1:4000".into(),
            session_headers: vec!["x-claude-code-session-id".into(), "x-session-id".into()],
            agent_headers: vec!["x-claude-code-agent-id".into()],
            max_body_mb: 256,
            model: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StoreCfg {
    /// SQLite file. Holds prompts: created with mode 0600.
    pub path: String,
}

impl Default for StoreCfg {
    fn default() -> Self {
        StoreCfg { path: "uncursed.db".into() }
    }
}

/// `[log]`: every stored message of a session as plain text, `<dir>/<conv>/log.md`; in cursed mode the sessions of an
/// API key share `<dir>/<key>/log.md` (src/logfile.rs).
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogCfg {
    /// One sub-directory per log: a session's, or a key's. Holds prompts: directories are made with mode 0700, files
    /// with mode 0600.
    pub dir: String,
}

impl Default for LogCfg {
    fn default() -> Self {
        LogCfg { dir: "logs".into() }
    }
}

/// All sizes are estimated tokens (characters / chars_per_token).
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Meta {
    /// Off: everything is proxied unchanged (messages are still recorded).
    pub enabled: bool,
    /// Background compaction starts once the raw conversation (system + tools + messages) is this big.
    pub start_folding_at: usize,
    /// A newer compaction is swapped in when the live context (what the backend sees) passes this.
    /// The first swap happens when the raw conversation passes it.
    pub swap_at: usize,
    /// The next compaction job starts when this much is not covered by the newest compaction.
    pub fold_at: usize,
    /// A job leaves at least this much of the newest messages verbatim after its cut.
    pub keep_tail: usize,
    /// Every n-th job is a rebuild from the raw history instead of an update of the previous state.
    pub rebuild_every: u32,
    /// A state bigger than this forces the next job to be a rebuild.
    pub state_max: usize,
    /// Raw input of one job is capped at this.
    pub max_job_input: usize,
    /// The first user message (without its reminders) is kept verbatim in the warm block when it is this small.
    pub first_message_verbatim_max: usize,
    /// Verbatim reminders (first message, inline system messages) are capped at this.
    pub reminders_max: usize,
    /// Tool results are cut to this many characters in compactor input (head + tail).
    pub compactor_result_chars: usize,
    pub chars_per_token: f64,
    /// Wait this long before retrying after a failed job.
    pub retry_after_s: u64,
    /// Emergency limit: if what the backend would see is still bigger than this (compaction failed or is far behind),
    /// the oldest uncompacted messages are left out of view (they are in log.md, as every message is). The hidden
    /// rounds of one turn stay under it too: when they have used it up, the tool is taken away for the rest of the
    /// turn. The size it is held against is the request as it is sent, with the hidden rounds of earlier turns:
    /// they leave the view with the reply they belong to. Those of the newest reply stay, so a request that is over
    /// the limit with them alone is sent as it is.
    /// Keep it below the backend's context window minus the reply.
    pub max_live: usize,
}

impl Default for Meta {
    fn default() -> Self {
        Meta {
            enabled: true,
            start_folding_at: 24_000,
            swap_at: 48_000,
            fold_at: 12_000,
            keep_tail: 4_000,
            rebuild_every: 4,
            state_max: 3_500,
            max_job_input: 64_000,
            first_message_verbatim_max: 1_500,
            reminders_max: 8_000,
            compactor_result_chars: 6_000,
            chars_per_token: 3.1,
            retry_after_s: 60,
            max_live: 150_000,
        }
    }
}

/// `[tool]`: the model's one tool over a session's log.md, the limits of one call (src/sandbox.rs) and of one turn
/// (src/proxy.rs). Where its programs are is not a key: that is the environment variable UNCURSED_TOOLS.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolCfg {
    /// The knob: a shell, or Python 3 in the same sandbox with the same limits.
    pub kind: ToolKind,
    /// The tool's name as the model sees it. Not set: the name of the kind (`tool_name`). If the client has a tool
    /// of the same name, `_meta` is appended.
    pub name: Option<String>,
    /// Rounds of tool calls inside one client turn. The request after the last of them goes out without the tool,
    /// so the model has to answer.
    pub max_rounds: u32,
    /// A call is killed after this many seconds.
    pub seconds: u64,
    /// What a call shows of its output, in characters; what is beyond is counted and dropped.
    pub out_chars: usize,
    /// What a call shows of one line, in characters.
    pub line_chars: usize,
}

impl Default for ToolCfg {
    fn default() -> Self {
        // the values of the experiments (cursed/CONCEPT.md, "Every call has limits")
        ToolCfg { kind: ToolKind::Shell, name: None, max_rounds: 8, seconds: 10, out_chars: 6_000, line_chars: 1_000 }
    }
}

impl ToolCfg {
    /// The configured name, or the one the concept decided on for the kind: it says what the tool is and what it
    /// is for, and keeps clear of a harness's own `shell`, `python` or `memory`.
    pub fn tool_name(&self) -> &str {
        self.name.as_deref().unwrap_or(match self.kind {
            ToolKind::Shell => "log_shell",
            ToolKind::Python => "log_python",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolKind {
    /// One parameter `cmd`: a command line for `sh -c`.
    Shell,
    /// One parameter `code`: Python 3 source, run as a script in a fresh process.
    Python,
}

impl ToolKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ToolKind::Shell => "shell",
            ToolKind::Python => "python",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Compactor {
    /// OpenAI-compatible endpoints (vLLM) that write the compactions. A job goes to a backend whose name differs
    /// from the box that served the conversation's last turn (the router's `x-router-backend`), if there is one.
    pub backends: Vec<CompactorBackend>,
    /// Jobs at a time per backend.
    pub concurrency: usize,
    pub timeout_s: u64,
    pub temperature: f64,
    pub top_p: f64,
    pub max_tokens: u32,
    /// Off by default: thinking costs decode time and the job is a summarisation.
    pub thinking: bool,
    /// Ask vLLM for schema-constrained JSON (`response_format: json_schema`); falls back to plain JSON parsing.
    pub structured_output: bool,
}

impl Default for Compactor {
    fn default() -> Self {
        Compactor {
            backends: Vec::new(),
            concurrency: 1,
            timeout_s: 900,
            temperature: 0.6,
            top_p: 0.95,
            max_tokens: 12_000,
            thinking: false,
            structured_output: true,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactorBackend {
    pub name: String,
    pub url: String,
    pub model: String,
    /// Extra request headers, e.g. `{ "x-router-background" = "1" }` when `url` is thor-router: the router then
    /// places each job on the box with room, counts it while it runs, and creates no pin and no token load.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read: {e}"))?;
        Config::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Config, String> {
        let cfg: Config = toml::from_str(text).map_err(|e| e.to_string())?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        // a copy of localmaxxing's config with only the port changed would bind, and then open and write that store
        if self.store.path.contains("localmaxxing") {
            return Err(format!("store.path {:?} names localmaxxing: that store belongs to the live proxy, give uncursed its own", self.store.path));
        }
        // a name can stand for several addresses (localhost: ::1 and 127.0.0.1), and a bind on a name takes the first
        // that is free: the bind that keeps a second process away from a running proxy's store would not see it
        if self.listen.host.parse::<std::net::IpAddr>().is_err() {
            return Err(format!("listen.host {:?} must be an IP address (127.0.0.1, ::1, 0.0.0.0), not a name", self.listen.host));
        }
        // "" does not turn the log off: the session directories would be made in the working directory itself
        if self.log.dir.is_empty() {
            return Err("log.dir must not be empty: it is the directory that holds the session logs, and the log cannot be turned off".into());
        }
        let m = &self.meta;
        if m.chars_per_token <= 0.5 {
            return Err("meta.chars_per_token must be > 0.5".into());
        }
        if m.rebuild_every == 0 {
            return Err("meta.rebuild_every must be >= 1".into());
        }
        if m.max_live <= m.swap_at {
            return Err("meta.max_live must be > meta.swap_at".into());
        }
        if m.max_job_input < m.fold_at {
            return Err("meta.max_job_input must be >= meta.fold_at".into());
        }
        if self.tool.name.as_deref() == Some("") {
            return Err("tool.name must not be empty".into());
        }
        // 0 seconds would kill every call at once, and 0 characters would show nothing of any output. A turn has at
        // least one round with the tool: that is what offering it means
        for (key, value) in [("max_rounds", u64::from(self.tool.max_rounds)), ("seconds", self.tool.seconds), ("out_chars", self.tool.out_chars as u64), ("line_chars", self.tool.line_chars as u64)] {
            if value == 0 {
                return Err(format!("tool.{key} must be >= 1"));
            }
        }
        if self.compactor.concurrency == 0 {
            return Err("compactor.concurrency must be >= 1".into());
        }
        for b in &self.compactor.backends {
            reqwest::Url::parse(&b.url).map_err(|e| format!("compactor backend {}: bad url {}: {e}", b.name, b.url))?;
        }
        reqwest::Url::parse(&self.upstream.url).map_err(|e| format!("upstream.url: {e}"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_example_parse() {
        let cfg = Config::parse("").unwrap();
        assert_eq!(cfg.listen.port, 4300);
        assert_eq!(cfg.store.path, "uncursed.db");
        assert_eq!(cfg.log.dir, "logs");
        let example = include_str!("../config.example.toml");
        let cfg = Config::parse(example).unwrap();
        assert_eq!(cfg.listen.port, 4300);
        assert_eq!(cfg.store.path, "uncursed.db");
        assert_eq!(cfg.log.dir, "logs");
        assert!(!cfg.compactor.backends.is_empty());
        let err = Config::parse("[log]\ndir = \"\"\n").unwrap_err();
        assert!(err.contains("log.dir must not be empty"), "{err}");
        let err = Config::parse("[listen]\nhost = \"localhost\"\n").unwrap_err();
        assert!(err.contains("listen.host") && err.contains("IP address"), "{err}");
        for host in ["127.0.0.1", "::1", "0.0.0.0"] {
            assert!(Config::parse(&format!("[listen]\nhost = {host:?}\n")).is_ok(), "{host}");
        }
    }

    #[test]
    fn a_store_of_localmaxxing_is_refused() {
        for path in ["localmaxxing.db", "/srv/localmaxxing/store.db"] {
            let err = Config::parse(&format!("[store]\npath = {path:?}\n")).unwrap_err();
            assert!(err.contains("store.path") && err.contains("live proxy"), "{err}");
        }
        assert!(Config::parse("[store]\npath = \"/srv/other/store.db\"\n").is_ok());
    }

    #[test]
    fn the_tool_section() {
        let t = Config::parse("").unwrap().tool;
        assert_eq!((t.kind, t.seconds, t.out_chars, t.line_chars), (ToolKind::Shell, 10, 6_000, 1_000));
        assert_eq!((t.tool_name(), &t.name, t.max_rounds), ("log_shell", &None, 8));
        // the example names the defaults
        let t = Config::parse(include_str!("../config.example.toml")).unwrap().tool;
        assert_eq!((t.kind, t.seconds, t.out_chars, t.line_chars), (ToolKind::Shell, 10, 6_000, 1_000));
        assert_eq!((t.tool_name(), &t.name, t.max_rounds), ("log_shell", &None, 8));
        let t = Config::parse("[tool]\nkind = \"python\"\nseconds = 2\nout_chars = 12000\nline_chars = 2000\nmax_rounds = 1\n").unwrap().tool;
        assert_eq!((t.kind, t.seconds, t.out_chars, t.line_chars), (ToolKind::Python, 2, 12_000, 2_000));
        // the name follows the kind, unless it is set
        assert_eq!((t.tool_name(), t.max_rounds), ("log_python", 1));
        for kind in ["shell", "python"] {
            let t = Config::parse(&format!("[tool]\nkind = {kind:?}\nname = \"memory\"\n")).unwrap().tool;
            assert_eq!(t.tool_name(), "memory", "{kind}");
        }
        assert_eq!(Config::parse("[tool]\nname = \"\"\n").unwrap_err(), "tool.name must not be empty");
        assert!(Config::parse("[tool]\nkind = \"bash\"\n").is_err());
        assert!(Config::parse("[tool]\ndir = \"/tools\"\n").is_err(), "the tools directory is not a key");
        for key in ["max_rounds", "seconds", "out_chars", "line_chars"] {
            let err = Config::parse(&format!("[tool]\n{key} = 0\n")).unwrap_err();
            assert_eq!(err, format!("tool.{key} must be >= 1"));
            assert!(Config::parse(&format!("[tool]\n{key} = 1\n")).is_ok(), "{key}");
        }
    }

    /// Cursed mode is the option of the command line (src/main.rs), and the file cannot set it.
    #[test]
    fn cursed_is_no_key_of_the_file() {
        assert!(!Config::parse("").unwrap().cursed && !Config::default().cursed);
        for text in ["cursed = true\n", "cursed = false\n", "[meta]\ncursed = true\n"] {
            let err = Config::parse(text).unwrap_err();
            assert!(err.contains("unknown field `cursed`"), "{text}: {err}");
        }
    }

    #[test]
    fn unknown_keys_rejected() {
        assert!(Config::parse("[meta]\nswap_att = 1\n").is_err());
        // the sections and keys of the parts that are gone: a config that still has them is refused, and is not
        // read as if they did something
        for old in [
            "[memory]\ntool_name = \"memory\"\n",
            "[memory]\nmax_rounds = 8\n",
            "[memory]\npage_tokens = 6000\nsearch_limit = 8\n",
            "[digest]\nenabled = true\n",
            "[rollout]\nenabled = true\n",
            "[meta]\nmax_index_entries = 40\n",
            "[meta]\nmerge_batch = 10\n",
        ] {
            let err = Config::parse(old).unwrap_err();
            assert!(err.contains("unknown field"), "{old}: {err}");
        }
    }
}
