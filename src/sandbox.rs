//! The model's one tool: one command per call, run by bubblewrap over a session's log.md.
//!
//! A port of the tool of the experiment (cursed/evidence/2026-12-11/maxx/sandbox.mjs, its modes "read" and "python";
//! "sandbox.mjs:N" below names the lines a part comes from). Inside a call there are the tools' store paths, /bin,
//! /log with the session's log.md (read-only, the working directory), /dev and a small /tmp: no network and nothing
//! else of the host. The programs come from the flake's package `tools`; the environment variable UNCURSED_TOOLS
//! names that directory. A turn runs the model's calls through it (src/proxy.rs, `Turn::run_call`).

use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::sync::{Semaphore, SemaphorePermit, oneshot};

use crate::config::{ToolCfg, ToolKind};

/// The environment variable that names the directory with the tool's programs. The built package's binary and the
/// dev shell set it (flake.nix).
pub const TOOLS_ENV: &str = "UNCURSED_TOOLS";
/// What to say when it is not set.
pub const NO_TOOLS: &str = "UNCURSED_TOOLS is not set: it names the directory with the programs of the model's tool (the flake's package `tools`). The built ./result/bin/uncursed and `nix develop` set it";

/// Calls running at once, over the whole process (sandbox.mjs:51).
const SANDBOXES: usize = 8;
static SLOTS: Semaphore = Semaphore::const_new(SANDBOXES);
/// The slot of one call. None only if the semaphore were closed, and nothing closes it.
type Slot = Option<SemaphorePermit<'static>>;
/// /tmp of a call, in bytes (sandbox.mjs:50).
const TMP_BYTES: u64 = 64 << 20;
/// After the kill at the time limit the pipes close as soon as the last process of the sandbox is gone. Should they
/// stay open, the call ends without them after this long: a call returns within its time limit and 5 s.
const GRACE: Duration = Duration::from_secs(4);
/// Python kind: characters of a script's stderr that are held until its stdout has ended (sandbox.mjs:281). What is
/// beyond is counted, never shown: the output cap is far below.
const ERR_KEEP: usize = 1_000_000;
/// Bytes kept of what bwrap, systemd-run and the launcher wrote themselves (sandbox.mjs:370), and the characters of
/// it that a failure reason or a warning holds (sandbox.mjs:345).
const OWN_KEEP: usize = 4_000;
const OWN_SHOWN: usize = 500;
/// A longer text is refused, not run (loop.mjs:195).
const TEXT_MAX: usize = 100_000;
/// And so is a text of more bytes than one argument of a program can have (Linux: 32 pages of 4 kB, with the NUL at
/// its end). The experiment did not refuse it: there the sandbox failed to start ("Argument list too long"), which
/// reads like a fault of the proxy, not of the call.
const TEXT_MAX_BYTES: usize = 131_071;

/// The call as a whole (bwrap and everything under it) runs in a transient systemd user scope with these limits
/// (sandbox.mjs:52-56). --expand-environment=no: systemd-run would expand "$$" and "${NAME}" in every argument, also
/// in the model's text, from the environment of this process. --description: without it the whole command line is
/// the journal's entry.
const SCOPE_ARGS: [&str; 12] =
    ["--user", "--scope", "--quiet", "--collect", "--expand-environment=no", "--description=uncursed tool call", "-p", "MemoryMax=2147483648", "-p", "MemorySwapMax=0", "-p", "TasksMax=300"];
/// A scope ends by itself this many seconds after the time limit of its call. By then the call has returned (GRACE).
const SCOPE_SPARE: u64 = 5;

/// The arguments of systemd-run for a call with this time limit: SCOPE_ARGS, and a lifetime of the scope itself
/// (the experiment had none). The proxy ends a call at its time limit, so the lifetime is for what the proxy cannot
/// end: a scope unit that was left without a process (the kill came before systemd had put the process in; the
/// user's systemd manager lists such a unit as running until somebody stops it), and a sandbox that a kill missed
/// while it started (`Started::kill`). systemd ends a scope with SIGTERM, and with SIGKILL 90 s later (its default)
/// if a process is left then.
fn scope_args(seconds: u64) -> Vec<String> {
    let mut args: Vec<String> = SCOPE_ARGS.iter().map(|a| a.to_string()).collect();
    args.extend(["-p".to_string(), format!("RuntimeMaxSec={}", seconds.saturating_add(SCOPE_SPARE))]);
    args
}
/// The scope is probed with a call that must hand this on untouched, within this time (sandbox.mjs:136).
const PROBE_TEXT: &str = "$$ ${HOME} ${x}";
const PROBE_LIMIT: Duration = Duration::from_secs(15);

/// The launcher writes this line to its stderr right before it starts the model's text (sandbox.mjs:58-62). What the
/// sandbox wrote before it is its own (bwrap, the launcher). Without the line the sandbox did not get as far as the
/// command.
const MARK: &[u8] = b"\x01uncursed: command started\n";
const MARK_SH: &str = r"printf '\001uncursed: command started\n' >&2";

/// The launcher of a call, the script of `/bin/sh -c` (sandbox.mjs:57-72): limits on processes and on address space
/// (kB) per process, then the model's text. The text is "$1": one argument, never parsed by a shell on the way.
/// The time limit is kept from outside: the whole sandbox is killed.
/// shell: the text goes to `sh -c` untouched ("--": it may start with a dash), its stderr into its stdout.
/// python: the text is written as it is to /tmp/script.py (the call's own scratch file system) and run as a script.
/// -u: nothing waits in a buffer, so a script that is killed at the time limit shows what it had printed.
/// One change from the experiment, which read the script's stderr from a descriptor of its own: here it is the
/// sandbox's stderr, and what comes after the mark is the script's.
fn launcher(kind: ToolKind, scoped: bool) -> String {
    let limits = if scoped { "ulimit -u 256 && ulimit -v 4194304" } else { "ulimit -u 128 && ulimit -v 2097152" };
    match kind {
        ToolKind::Shell => format!(r#"{limits} || exit 125; {MARK_SH}; exec sh -c -- "$1" 2>&1"#),
        ToolKind::Python => format!(r#"{limits} || exit 125; printf '%s' "$1" > /tmp/script.py || exit 125; {MARK_SH}; exec python3 -u /tmp/script.py"#),
    }
}

/// The tool's one parameter, and what the model's text is called in a message to it.
fn words(kind: ToolKind) -> (&'static str, &'static str) {
    match kind {
        ToolKind::Shell => ("cmd", "command"),
        ToolKind::Python => ("code", "code"),
    }
}

/// The name of the tool's one string parameter: `cmd` or `code`.
pub fn parameter(kind: ToolKind) -> &'static str {
    words(kind).0
}

/// 1288895 as "1,288,895", the way the experiment wrote its numbers (sandbox.mjs:170).
fn n(x: u64) -> String {
    let digits = x.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The tool as the model sees it, in the Anthropic shape (sandbox.mjs:179-201, toolDefinition in the read mode without
/// notes, and pythonToolDefinition). The limits in the text are the ones the calls run with. `keyed`: the session has
/// an API key in cursed mode, and its log.md is the key's, with the other sessions of the key in it. The description
/// says what is in the log it reads, and every other word stays.
pub fn tool_definition(name: &str, cfg: &ToolCfg, keyed: bool) -> Value {
    const LOG_IS: &str = "/log (read-only, also the working directory) holds log.md, the log of every message of the conversation, each under a header line \"## #<n> <role> <date> <time>\" (UTC).";
    const KEY_LOG_IS: &str = "/log (read-only, also the working directory) holds log.md, the log of every message of this conversation and of the other conversations made with the same API key, each under a header line \"## #<n> <role> <date> <time> <conversation>\" (UTC).";
    let log_is = if keyed { KEY_LOG_IS } else { LOG_IS };
    let limits = format!("A call ends after {} s; output beyond {} chars is cut, and so is a line beyond {} chars.", n(cfg.seconds), n(cfg.out_chars as u64), n(cfg.line_chars as u64));
    let (description, about) = match cfg.kind {
        ToolKind::Shell => (
            format!("Run a shell command in the directory of the conversation's log. {log_is} Programs: sh, coreutils, grep, sed, awk, rg, jq, python3. No network. {limits} Returns stdout and stderr, then the exit code."),
            "Command line for sh -c.",
        ),
        ToolKind::Python => (
            format!("Run Python 3 code in the directory of the conversation's log. {log_is} The code runs as a script with the standard library and no network; each call starts fresh. Returns what the script prints. {limits}"),
            "Python 3 source.",
        ),
    };
    let param = parameter(cfg.kind);
    json!({"name": name, "description": description, "input_schema": {"type": "object", "properties": {param: {"type": "string", "description": about}}, "required": [param]}})
}

/// What one call hands back.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// The tool result, as the model gets it.
    pub text: String,
    /// The command's exit code. 124 when it was killed at the time limit, 137 when a signal ended it. A call that was
    /// refused has 2, and one whose sandbox failed has what the sandbox ended with.
    pub exit: i32,
    /// Characters the command printed.
    pub out_chars: u64,
    /// Characters of them that `text` shows.
    pub shown_chars: usize,
    /// Lines that were cut because they were longer than a line may be.
    pub long_lines: usize,
    /// From the start of the sandbox's process to its end, without the wait for a slot.
    pub ms: u64,
    pub timed_out: bool,
    /// The call was not run: `text` says why (`not_run_reason`), and the exit code is 2.
    pub not_run: bool,
    /// Set when the sandbox did not get as far as the command (bwrap or systemd-run could not start it, a path is
    /// gone). It can hold host paths: it is for the journal, never for the model, and never part of `text`.
    pub failure: Option<String>,
    /// What bwrap, systemd-run or the launcher wrote although the command ran. Never shown to the model, and not a
    /// failure.
    pub warning: Option<String>,
}

impl Outcome {
    fn without_output(text: String, exit: i32, ms: u64, failure: Option<String>) -> Outcome {
        Outcome { text, exit, out_chars: 0, shown_chars: 0, long_lines: 0, ms, timed_out: false, not_run: false, failure, warning: None }
    }

    /// Why the call was not run, for the journal. None: it was run, or its sandbox failed. The reason is read from
    /// the text and not kept beside it. The flag tells such a text from the same words printed by a command.
    pub fn not_run_reason(&self) -> Option<&str> {
        self.text.strip_prefix("[not run: ").and_then(|t| t.strip_suffix("]\n[exit code: 2]")).filter(|_| self.not_run)
    }
}

/// A call whose sandbox did not get as far as the command (sandbox.mjs:280). The reason stays beside the text.
/// A turn builds one too, for a call that has no sandbox to run in or no log to run over (src/proxy.rs).
pub fn failed(name: &str, exit: i32, reason: String, ms: u64) -> Outcome {
    Outcome::without_output(format!("[the {name} tool failed]\n[exit code: {exit}]"), exit, ms, Some(reason))
}

/// A call that is not run (loop.mjs:192-198): the result says why, and the exit code is 2. A turn builds one too,
/// for a call beyond the calls of one round and for a call of the tool after it was taken away (src/proxy.rs).
pub fn not_run(reason: &str) -> Outcome {
    Outcome { not_run: true, ..Outcome::without_output(format!("[not run: {reason}]\n[exit code: 2]"), 2, 0, None) }
}

/// The text to run of one call of the tool, from the call's input, or the result of a call that is not run
/// (loop.mjs:192-198): the input has no string under the tool's one parameter, or the text holds a NUL byte (it
/// cannot be an argument of a program), or it is longer than 100,000 characters, or than 131,071 bytes (it must be
/// one argument).
pub fn call_text<'a>(name: &str, kind: ToolKind, input: &'a Value) -> Result<&'a str, Outcome> {
    let (param, what) = words(kind);
    let Some(text) = input.get(param).and_then(Value::as_str) else {
        return Err(not_run(&format!("the {name} tool takes one string parameter, {param}")));
    };
    if text.contains('\0') {
        return Err(not_run(&format!("the {what} holds a NUL byte")));
    }
    if text.chars().count() > TEXT_MAX {
        return Err(not_run(&format!("the {what} is longer than {} chars", n(TEXT_MAX as u64))));
    }
    if text.len() > TEXT_MAX_BYTES {
        return Err(not_run(&format!("the {what} is longer than {} bytes", n(TEXT_MAX_BYTES as u64))));
    }
    Ok(text)
}

/// The first `room` characters of `s`, how many they are, and how many follow them.
fn take_chars(s: &str, room: usize) -> (&str, usize, u64) {
    let chars = s.chars().count();
    if chars <= room {
        return (s, chars, 0);
    }
    let at = s.char_indices().nth(room).map_or(s.len(), |(i, _)| i);
    (&s[..at], room, (chars - room) as u64)
}

/// What the model gets of a command's output (sandbox.mjs:246-266, shaper): every line cut after `line_chars`
/// characters, with "[+N characters]" for what was cut, and the result of that cut after `cap` characters. Output
/// past the cap is counted and dropped, and nothing is ever kept beyond the first `line_chars` characters of the line
/// being read. A character is a Unicode scalar value (the experiment counted UTF-16 units; the two differ only
/// outside the BMP).
pub struct Shaper {
    cap: usize,
    line_chars: usize,
    shown: String,
    shown_chars: usize,
    total: u64,
    /// The line being read: what is kept of it, and the characters of it that are not.
    cur: String,
    cur_chars: usize,
    extra: u64,
    capped: bool,
    long_lines: usize,
}

/// The output of a call after the cuts.
#[derive(Debug, Clone, PartialEq)]
pub struct Shape {
    pub shown: String,
    pub shown_chars: usize,
    /// Characters the command printed.
    pub total: u64,
    /// The cap struck: there was more than `shown`.
    pub capped: bool,
    pub long_lines: usize,
    pub cap: usize,
}

impl Shaper {
    pub fn new(cap: usize, line_chars: usize) -> Shaper {
        Shaper { cap, line_chars, shown: String::new(), shown_chars: 0, total: 0, cur: String::new(), cur_chars: 0, extra: 0, capped: false, long_lines: 0 }
    }

    pub fn feed(&mut self, s: &str) {
        self.total += s.chars().count() as u64;
        let mut rest = s;
        while !self.capped && !rest.is_empty() {
            let (seg, ends) = match rest.find('\n') {
                Some(j) => (&rest[..j], true),
                None => (rest, false),
            };
            let (head, kept, cut) = take_chars(seg, self.line_chars - self.cur_chars);
            self.cur.push_str(head);
            self.cur_chars += kept;
            self.extra += cut;
            if !ends {
                break;
            }
            self.end_line(true);
            rest = &rest[seg.len() + 1..];
        }
    }

    fn end_line(&mut self, newline: bool) {
        let mut line = std::mem::take(&mut self.cur);
        if self.extra > 0 {
            self.long_lines += 1;
            line.push_str(&format!("[+{} characters]", n(self.extra)));
        }
        if newline {
            line.push('\n');
        }
        let (head, kept, cut) = take_chars(&line, self.cap - self.shown_chars);
        self.shown.push_str(head);
        self.shown_chars += kept;
        self.capped = cut > 0;
        self.cur_chars = 0;
        self.extra = 0;
    }

    pub fn end(mut self) -> Shape {
        if !self.capped && (!self.cur.is_empty() || self.extra > 0) {
            self.end_line(false);
        }
        Shape { shown: self.shown, shown_chars: self.shown_chars, total: self.total, capped: self.capped, long_lines: self.long_lines, cap: self.cap }
    }
}

/// The tool result (sandbox.mjs:271-277, resultText): the shaped output, where the cap and the time limit struck, and
/// the exit code as the last line.
pub fn result_text(shape: &Shape, exit: i32, timed_out: bool, kind: ToolKind, seconds: u64) -> String {
    let mut text = shape.shown.clone();
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    if shape.capped {
        let what = if kind == ToolKind::Python { "script" } else { "command" };
        text.push_str(&format!("[output cap: cut here after {} chars; the {what} printed {} chars and ran on]\n", n(shape.cap as u64), n(shape.total)));
    }
    if timed_out {
        text.push_str(&format!("[time limit: killed after {} s]\n", n(seconds)));
    }
    text.push_str(&format!("[exit code: {exit}]"));
    text
}

/// UTF-8 as it comes from a pipe (the experiment's TextDecoder, sandbox.mjs:321): a broken sequence becomes U+FFFD,
/// and a character that two reads share is put together.
#[derive(Default)]
struct Utf8 {
    /// The start of a character whose end has not come yet: at most 3 bytes.
    pending: Vec<u8>,
}

impl Utf8 {
    fn feed(&mut self, bytes: &[u8], out: &mut String) {
        let joined;
        let mut rest = if self.pending.is_empty() {
            bytes
        } else {
            self.pending.extend_from_slice(bytes);
            joined = std::mem::take(&mut self.pending);
            &joined[..]
        };
        while !rest.is_empty() {
            match std::str::from_utf8(rest) {
                Ok(s) => {
                    out.push_str(s);
                    return;
                }
                Err(e) => {
                    let (good, bad) = rest.split_at(e.valid_up_to());
                    out.push_str(&String::from_utf8_lossy(good));
                    match e.error_len() {
                        Some(len) => {
                            out.push('\u{FFFD}');
                            rest = &bad[len..];
                        }
                        // the input ends inside a character: the next read may bring its end
                        None => {
                            self.pending = bad.to_vec();
                            return;
                        }
                    }
                }
            }
        }
    }

    fn end(&mut self, out: &mut String) {
        if !std::mem::take(&mut self.pending).is_empty() {
            out.push('\u{FFFD}');
        }
    }
}

/// Up to OWN_KEEP bytes of what the sandbox wrote itself.
fn keep(own: &mut Vec<u8>, bytes: &[u8]) {
    let room = OWN_KEEP.saturating_sub(own.len());
    own.extend_from_slice(&bytes[..bytes.len().min(room)]);
}

/// The two pipes of a call, as their bytes come (sandbox.mjs:321-345, the state of runOne and its feedOut, feedErr
/// and finish).
struct Pipes {
    kind: ToolKind,
    shape: Shaper,
    out: Utf8,
    /// The last character of the command's stdout: the script's stderr starts on a line of its own.
    last_out: char,
    /// stderr before the mark: what bwrap, systemd-run and the launcher wrote. The last bytes wait in `window`
    /// until it is clear that they are not the start of the mark (it can come in two reads).
    own: Vec<u8>,
    window: Vec<u8>,
    started: bool,
    /// shell: stderr after the mark. The command cannot write there (its stderr is its stdout): a warning.
    after: Vec<u8>,
    /// python: stderr after the mark is the script's. Held back until its stdout has ended, so that a traceback is
    /// the end of the result and never in the middle of what was printed.
    err: Utf8,
    held: String,
    held_chars: usize,
    held_more: u64,
}

impl Pipes {
    fn new(kind: ToolKind, cap: usize, line_chars: usize) -> Pipes {
        Pipes {
            kind,
            shape: Shaper::new(cap, line_chars),
            out: Utf8::default(),
            last_out: '\n',
            own: Vec::new(),
            window: Vec::new(),
            started: false,
            after: Vec::new(),
            err: Utf8::default(),
            held: String::new(),
            held_chars: 0,
            held_more: 0,
        }
    }

    fn stdout(&mut self, bytes: &[u8]) {
        let mut text = String::new();
        self.out.feed(bytes, &mut text);
        self.printed(&text);
    }

    fn printed(&mut self, text: &str) {
        if let Some(c) = text.chars().next_back() {
            self.last_out = c;
            self.shape.feed(text);
        }
    }

    fn stderr(&mut self, bytes: &[u8]) {
        if self.started {
            return self.after_mark(bytes);
        }
        self.window.extend_from_slice(bytes);
        if let Some(at) = self.window.windows(MARK.len()).position(|w| w == MARK) {
            let rest = self.window.split_off(at + MARK.len());
            keep(&mut self.own, &self.window[..at]);
            self.window = Vec::new();
            self.started = true;
            self.after_mark(&rest);
        } else {
            let sure = self.window.len().saturating_sub(MARK.len() - 1);
            keep(&mut self.own, &self.window[..sure]);
            self.window.drain(..sure);
        }
    }

    fn after_mark(&mut self, bytes: &[u8]) {
        match self.kind {
            ToolKind::Shell => keep(&mut self.after, bytes),
            ToolKind::Python => {
                let mut text = String::new();
                self.err.feed(bytes, &mut text);
                self.hold(&text);
            }
        }
    }

    fn hold(&mut self, text: &str) {
        let (head, kept, more) = take_chars(text, ERR_KEEP - self.held_chars);
        self.held.push_str(head);
        self.held_chars += kept;
        self.held_more += more;
    }

    /// The pipes have ended: the shaped output, whether the command was started, and what the sandbox wrote itself.
    fn end(mut self) -> (Shape, bool, String) {
        let mut text = String::new();
        self.out.end(&mut text);
        self.printed(&text);
        if self.kind == ToolKind::Python {
            let mut text = String::new();
            self.err.end(&mut text);
            self.hold(&text);
            if !self.held.is_empty() {
                if self.last_out != '\n' {
                    self.shape.feed("\n");
                }
                self.shape.feed(&self.held);
            }
        }
        let mut shape = self.shape.end();
        shape.total += self.held_more;
        if !self.started {
            keep(&mut self.own, &self.window);
        }
        self.own.extend_from_slice(&self.after);
        let own = String::from_utf8_lossy(&self.own).trim().chars().take(OWN_SHOWN).collect();
        (shape, self.started, own)
    }
}

/// One read of a pipe that is still open. A pipe that has ended is never polled (see `pump`).
async fn read(pipe: &mut Option<impl AsyncRead + Unpin>, buf: &mut [u8]) -> std::io::Result<usize> {
    match pipe {
        Some(p) => p.read(buf).await,
        None => Ok(0),
    }
}

/// One read of the two pipes of a call: of the one that has bytes first. A pipe that has ended (or cannot be read)
/// is set to None. One read at a time, so that the caller can look at what came (the mark) and stop between two.
async fn pump(out: &mut Option<impl AsyncRead + Unpin>, err: &mut Option<impl AsyncRead + Unpin>, pipes: &mut Pipes, bufs: &mut [Vec<u8>; 2]) {
    let [a, b] = bufs;
    tokio::select! {
        r = read(out, a), if out.is_some() => match r {
            Ok(len) if len > 0 => pipes.stdout(&a[..len]),
            _ => *out = None,
        },
        r = read(err, b), if err.is_some() => match r {
            Ok(len) if len > 0 => pipes.stderr(&b[..len]),
            _ => *err = None,
        },
        else => {}
    }
}

/// The name of this build's table of system calls, as a seccomp filter sees it (linux/audit.h: the machine of the
/// ELF header, 64 bit, little endian). The flake builds for these two architectures.
#[cfg(target_arch = "x86_64")]
const AUDIT_ARCH: u32 = 0xC000_0000 | libc::EM_X86_64 as u32;
#[cfg(target_arch = "aarch64")]
const AUDIT_ARCH: u32 = 0xC000_0000 | libc::EM_AARCH64 as u32;

/// One instruction of a seccomp filter (classic BPF, linux/filter.h). `jt` and `jf` are how many instructions to
/// skip when a comparison holds and when it does not.
const fn bpf(code: u32, jt: u8, jf: u8, k: u32) -> libc::sock_filter {
    libc::sock_filter { code: code as u16, jt, jf, k }
}

/// The seccomp filter of a call: add_key, request_key and keyctl fail with "Operation not permitted", every other
/// system call runs. A filter sees the number of a call and the table that number is of, and the three have other
/// numbers in another table. So every call of another table fails too: of a foreign architecture (on x86-64 the
/// 32-bit calls of `int 0x80`), and of the x32 table (x86-64 only: its numbers start at 0x40000000, and no call of
/// another architecture has a number that high). The tool's programs are of this build's architecture and use
/// neither.
static NO_KEYS: [libc::sock_filter; 9] = {
    const LOAD: u32 = libc::BPF_LD | libc::BPF_W | libc::BPF_ABS;
    const EQUAL: u32 = libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K;
    const AT_LEAST: u32 = libc::BPF_JMP | libc::BPF_JGE | libc::BPF_K;
    const RETURN: u32 = libc::BPF_RET | libc::BPF_K;
    [
        // the kernel's seccomp_data: the table at byte 4, the number of the call at byte 0
        bpf(LOAD, 0, 0, 4),
        bpf(EQUAL, 0, 6, AUDIT_ARCH),
        bpf(LOAD, 0, 0, 0),
        bpf(AT_LEAST, 4, 0, 0x4000_0000),
        bpf(EQUAL, 3, 0, libc::SYS_add_key as u32),
        bpf(EQUAL, 2, 0, libc::SYS_request_key as u32),
        bpf(EQUAL, 1, 0, libc::SYS_keyctl as u32),
        bpf(RETURN, 0, 0, libc::SECCOMP_RET_ALLOW),
        bpf(RETURN, 0, 0, libc::SECCOMP_RET_ERRNO | libc::EPERM as u32),
    ]
};

/// Runs in the new process of a call right before it becomes systemd-run or bwrap, so what it sets holds for the
/// sandbox and everything inside. It runs between fork and exec: system calls only, no allocation, no lock.
///
/// No way to the kernel's keyrings, which bwrap does not separate. A call would share the session keyring of this
/// process. And the user keyring of this process's user is open to every process of that user, whatever its session
/// keyring: a command that has its number, which it can find by trying, can add keys to it (measured with the
/// number handed to the command). Such a key outlives the call, the next call of any session can read its name, and
/// it counts against the user's quota of keys. So a call gets a session keyring of its own, and then a seccomp
/// filter under which the system calls of the keyrings fail (`NO_KEYS`): a command reaches no keyring at all. The
/// keyring of its own is a second line, should the filter ever not hold. By itself it keeps a command from adding to
/// this process's session keyring and from searching or linking it ("Permission denied"); it does not keep it from
/// that keyring's name and the list of its keys, nor from the user keyring. The join comes first: it is one of the
/// calls that the filter ends. The filter needs "no new privileges" set, which bwrap sets anyway. On a kernel
/// without seccomp filters no call starts.
///
/// No descriptor from 3 up. The ones this process opens itself are closed at an exec anyway (Rust opens them so).
/// One that it was started with (`uncursed ... 7>>file`) is not, and it would reach the command through systemd-run
/// and bwrap: a file of the host to read or to write. Linux 5.11 has the call; on an older kernel no call starts.
fn seal() -> std::io::Result<()> {
    let filter = libc::sock_fprog { len: NO_KEYS.len() as libc::c_ushort, filter: NO_KEYS.as_ptr().cast_mut() };
    // SAFETY: four system calls. The one pointer of the first is null, which asks for a keyring without a name. The
    // last reads `filter` and `NO_KEYS`, which live through it, and the kernel writes to neither
    unsafe {
        if libc::syscall(libc::SYS_keyctl, libc::KEYCTL_JOIN_SESSION_KEYRING, std::ptr::null::<libc::c_char>()) == -1 {
            return Err(std::io::Error::last_os_error());
        }
        if libc::close_range(3, libc::c_uint::MAX, libc::CLOSE_RANGE_CLOEXEC as libc::c_int) == -1 {
            return Err(std::io::Error::last_os_error());
        }
        let (yes, no) = (1 as libc::c_ulong, 0 as libc::c_ulong);
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, yes, no, no, no) == -1 {
            return Err(std::io::Error::last_os_error());
        }
        if libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER as libc::c_ulong, &filter as *const libc::sock_fprog) == -1 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Starts the process of a call: stdin is empty, stdout and stderr are pipes.
fn start(program: &Path, args: &[OsString]) -> std::io::Result<Child> {
    let mut command = Command::new(program);
    command.args(args).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    // leader of a process group of its own, so that a kill reaches the whole of it (`Started::kill`)
    command.process_group(0);
    // SAFETY: `seal` keeps to what may run between fork and exec
    unsafe { command.pre_exec(seal) };
    command.spawn()
}

/// The process of a call that was started. Dropped before the process was waited for (the runtime ends, the task
/// panics), it kills the group, whatever the sandbox is at.
struct Started(Child);

impl Started {
    /// SIGKILL to the process group of the call. Its leader is the process that was started: bwrap, also under
    /// systemd-run (a scope's command takes systemd-run's place). bwrap's child is PID 1 of the sandbox's PID
    /// namespace and dies with bwrap (--die-with-parent), and the kernel then kills every process left in that
    /// namespace. But the child ties itself to bwrap only at the end of its set-up, some milliseconds after the
    /// start. A kill of bwrap alone before that leaves the child: asleep for good where it waits for bwrap's
    /// go-ahead, or on its way to run the command with nobody to end it (a quarter of 240 calls that were killed in
    /// their first 24 ms). For most of that time the child is still in bwrap's group, so the group is what is
    /// killed. Not for all of it: --new-session takes the child out a moment before it ties itself, and 2 of 3,000
    /// kills of the group left a sandbox that ran on. That is why the kill of a call waits for the mark where it
    /// can (`Call::run`).
    fn kill(&self) {
        // id() is None once the process was waited for: from then on its number can be another process's. Before,
        // the number is ours, also when the process has ended
        if let Some(pid) = self.0.id() {
            // SAFETY: a system call that takes two numbers
            unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
        }
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        self.kill();
    }
}

/// One call on its way: what its task needs of the sandbox and of the caller.
struct Call {
    program: PathBuf,
    args: Vec<OsString>,
    name: String,
    kind: ToolKind,
    seconds: u64,
    out_chars: usize,
    line_chars: usize,
}

impl Call {
    /// sandbox.mjs:318-380, runOne in the modes read and python. `gone` ends when nobody waits for the call any more.
    ///
    /// A call that nobody waits for is killed, but not while its sandbox starts. A kill in those milliseconds can
    /// leave a process behind (`Started::kill`), and under systemd-run a scope unit without a process, which the
    /// user's systemd manager goes on listing as running (9 of 150 calls that were killed 0 to 60 ms after their
    /// start). So the kill waits for the mark: by then systemd-run has made the scope and bwrap has set everything
    /// up. Kills after the mark left nothing: 6,000 without a scope, 150 with one. The kill comes at the time limit
    /// at the latest, and not at all when the sandbox ends by itself before. A kill at the time limit of a sandbox
    /// that has not started the command by then can still leave something: in a scope it ends with the scope
    /// (`scope_args`).
    async fn run(self, _slot: Slot, mut gone: oneshot::Receiver<()>) -> Outcome {
        let t0 = Instant::now();
        let ms = || t0.elapsed().as_millis() as u64;
        let mut child = match start(&self.program, &self.args) {
            Ok(child) => Started(child),
            Err(e) => return failed(&self.name, 127, format!("cannot start the sandbox: {e}"), ms()),
        };
        let (mut out, mut err) = (child.0.stdout.take(), child.0.stderr.take());
        let mut pipes = Pipes::new(self.kind, self.out_chars, self.line_chars);
        let mut bufs = [vec![0u8; 1 << 16], vec![0u8; 1 << 16]];
        let limit = tokio::time::sleep(Duration::from_secs(self.seconds));
        tokio::pin!(limit);
        let (mut waited_for, mut timed_out) = (true, false);
        // the pipes to their end, then the process. None: it has to be killed
        let mut ended = loop {
            if !waited_for && pipes.started {
                break None;
            }
            tokio::select! {
                _ = pump(&mut out, &mut err, &mut pipes, &mut bufs), if out.is_some() || err.is_some() => {}
                status = child.0.wait(), if out.is_none() && err.is_none() => break Some(status),
                _ = &mut limit => {
                    timed_out = true;
                    break None;
                }
                _ = &mut gone, if waited_for => waited_for = false,
            }
        };
        if ended.is_none() {
            child.kill();
            // what was printed before the kill is read to its end
            ended = tokio::time::timeout(GRACE, async {
                while out.is_some() || err.is_some() {
                    pump(&mut out, &mut err, &mut pipes, &mut bufs).await;
                }
                child.0.wait().await
            })
            .await
            .ok();
        }
        // None: a signal ended the process, or it could not be waited for
        let code = ended.and_then(Result::ok).and_then(|status| status.code());
        let exit = if timed_out { 124 } else { code.unwrap_or(137) };
        let (shape, started, own) = pipes.end();
        if !started {
            let reason = if !own.is_empty() {
                own
            } else if timed_out {
                "the sandbox did not start the command within the time limit".into()
            } else {
                format!("the sandbox ended before it started the command ({})", code.map_or("a signal ended it".into(), |c| format!("exit {c}")))
            };
            return failed(&self.name, exit, reason, ms());
        }
        Outcome {
            text: result_text(&shape, exit, timed_out, self.kind, self.seconds),
            exit,
            out_chars: shape.total,
            shown_chars: shape.shown_chars,
            long_lines: shape.long_lines,
            ms: ms(),
            timed_out,
            not_run: false,
            failure: None,
            warning: (!own.is_empty()).then_some(own),
        }
    }
}

/// Where systemd-run is: the system's, then the PATH's.
fn find_systemd_run() -> Option<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::iter::once(PathBuf::from("/run/current-system/sw/bin")).chain(std::env::split_paths(&path)).filter(|dir| dir.is_absolute()).map(|dir| dir.join("systemd-run")).find(|p| p.is_file())
}

/// Can a transient user scope be made here? (sandbox.mjs:131-139) It needs a systemd user manager with the memory and
/// the pids controller, and the call must hand "$$" and "${HOME}" on untouched. The path of systemd-run if so.
/// The probe has the arguments of a call, so a systemd that does not take one of them gives no scope.
fn probe_scope(tools: &Path, seconds: u64) -> Option<PathBuf> {
    let systemd_run = find_systemd_run()?;
    let mut child = std::process::Command::new(&systemd_run)
        .args(scope_args(seconds))
        .arg("--")
        .arg(tools.join("bin/sh"))
        .args(["-c", r#"printf %s "$1""#, "sh", PROBE_TEXT])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + PROBE_LIMIT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };
    if !status.success() {
        return None;
    }
    // the process has ended with exit 0, so what it printed is in the pipe: one read gets it and cannot wait
    let mut buf = [0u8; 64];
    let len = child.stdout.take()?.read(&mut buf).ok()?;
    (&buf[..len] == PROBE_TEXT.as_bytes()).then_some(systemd_run)
}

/// The sandbox of the tool: where its programs are, the kind and the limits of a call.
pub struct Sandbox {
    tools: PathBuf,
    /// The store paths the programs need: bound read-only into every call.
    closure: Vec<String>,
    kind: ToolKind,
    seconds: u64,
    out_chars: usize,
    line_chars: usize,
    /// systemd-run, when a call can run in a transient user scope.
    scope: Option<PathBuf>,
}

impl Sandbox {
    /// Opens the sandbox over the tools directory (the flake's package `tools`): its files must be there, and so must
    /// every store path its programs need (sandbox.mjs:144-153). Whether calls run in a systemd scope is probed here,
    /// once. No call is run: see `self_check`.
    pub fn open(tools: &Path, cfg: &ToolCfg) -> Result<Sandbox, String> {
        if tools.as_os_str().is_empty() {
            return Err("the tools directory has an empty name".into());
        }
        // a call's arguments name these paths, whatever the working directory is by then
        let tools = std::path::absolute(tools).map_err(|e| format!("the tools directory {}: {e}", tools.display()))?;
        let list = tools.join("closure.txt");
        let closure = std::fs::read_to_string(&list).map_err(|e| format!("{} cannot be read ({e}): the tools directory is the flake's package `tools`", list.display()))?;
        let closure: Vec<String> = closure.lines().map(str::trim).filter(|l| !l.is_empty()).map(String::from).collect();
        if closure.is_empty() || closure.iter().any(|p| !p.starts_with('/')) {
            return Err(format!("{} must name the store paths of the tool's programs, one absolute path per line", list.display()));
        }
        // python3 also when the tool is the shell: it is one of the programs the model is told about
        let files = ["bwrap", "ripgreprc", "bin/sh", "bin/python3"].map(|f| tools.join(f));
        let gone: Vec<String> = files.iter().map(PathBuf::as_path).chain(closure.iter().map(Path::new)).filter(|p| !p.exists()).map(|p| p.display().to_string()).collect();
        if !gone.is_empty() {
            return Err(format!("programs of the sandbox are missing (garbage collected?): {}", gone.join(" ")));
        }
        let scope = probe_scope(&tools, cfg.seconds);
        Ok(Sandbox { tools, closure, kind: cfg.kind, seconds: cfg.seconds, out_chars: cfg.out_chars, line_chars: cfg.line_chars, scope })
    }

    pub fn kind(&self) -> ToolKind {
        self.kind
    }

    /// Calls run in a systemd user scope (memory 2 GiB, 300 tasks). If not: under bwrap alone, with lower limits per
    /// process.
    pub fn scoped(&self) -> bool {
        self.scope.is_some()
    }

    /// The program and the arguments of one call: bwrap, inside a systemd user scope when one can be made
    /// (sandbox.mjs:210-235, bwrapArgs in the read mode without notes and without the search program, and
    /// commandLine). The directory inside is /log (the experiment's was /memory). The model's text is the last
    /// argument, as it is.
    pub fn command_line(&self, log: Option<&Path>, text: &str) -> (PathBuf, Vec<OsString>) {
        fn add(args: &mut Vec<OsString>, list: &[&str]) {
            args.extend(list.iter().map(OsString::from));
        }
        let mut args: Vec<OsString> = Vec::new();
        let a = &mut args;
        let bwrap = self.tools.join("bwrap");
        let program = match &self.scope {
            Some(systemd_run) => {
                a.extend(scope_args(self.seconds).into_iter().map(OsString::from));
                a.extend(["--".into(), bwrap.into_os_string()]);
                systemd_run.clone()
            }
            None => bwrap,
        };
        add(a, &["--unshare-all", "--die-with-parent", "--new-session"]);
        add(a, &["--clearenv", "--setenv", "PATH", "/bin", "--setenv", "LANG", "C.UTF-8", "--setenv", "RIPGREP_CONFIG_PATH", "/etc/ripgreprc"]);
        for p in &self.closure {
            add(a, &["--ro-bind", p, p]);
        }
        a.extend(["--ro-bind".into(), self.tools.join("bin").into_os_string(), "/bin".into()]);
        add(a, &["--symlink", "/bin/env", "/usr/bin/env"]);
        a.extend(["--ro-bind".into(), self.tools.join("ripgreprc").into_os_string(), "/etc/ripgreprc".into()]);
        add(a, &["--dir", "/log"]);
        if let Some(log) = log {
            let log = std::path::absolute(log).unwrap_or_else(|_| log.to_path_buf());
            a.extend(["--ro-bind".into(), log.into_os_string(), "/log/log.md".into()]);
        }
        add(a, &["--dev", "/dev"]);
        add(a, &["--size", &TMP_BYTES.to_string(), "--tmpfs", "/tmp"]);
        add(a, &["--remount-ro", "/dev", "--remount-ro", "/"]);
        add(a, &["--chdir", "/log"]);
        add(a, &["--", "/bin/sh", "-c", &launcher(self.kind, self.scope.is_some()), "sh", text]);
        (program, args)
    }

    /// One call of the tool (sandbox.mjs:291-294 and 314-317, runRead and runPython). `name` is the tool's name as
    /// the model knows it. `log` is the session's log.md; without one /log is empty. At most SANDBOXES calls run at
    /// once: a call waits for its slot, and its time limit does not count the wait. A call that is dropped (the
    /// client went away) has its sandbox killed: see `run_in`.
    pub async fn run(&self, name: &str, log: Option<&Path>, text: &str) -> Outcome {
        let slot = SLOTS.acquire().await.ok();
        self.run_in(slot, name, log, text).await
    }

    /// The call, once it has its slot. It runs in a task of its own, which owns the process, the pipes and the slot.
    /// So when this future is dropped, the sandbox is not killed on the spot, at whatever point of its start it is:
    /// the task is told, kills it when that leaves nothing behind (`Call::run`), waits for its end and then gives
    /// the slot back.
    ///
    /// The task also settles which thread starts the sandbox: a worker of the runtime, which lives as long as the
    /// runtime. That matters, because --die-with-parent ties the sandbox to the thread that started it, not to the
    /// process: when that thread ends, the sandbox is killed (seen as "[exit code: 137]" with no failure). So nothing
    /// may start a sandbox on a thread that ends before the call does, and no code of this process may hand a
    /// worker's place on (tokio's block_in_place does: the thread then ends some seconds later).
    async fn run_in(&self, slot: Slot, name: &str, log: Option<&Path>, text: &str) -> Outcome {
        let (program, args) = self.command_line(log, text);
        let call = Call { program, args, name: name.to_string(), kind: self.kind, seconds: self.seconds, out_chars: self.out_chars, line_chars: self.line_chars };
        // dropped with this future: that is how the task learns that nobody waits for the call any more
        let (_waiting, gone) = oneshot::channel::<()>();
        match tokio::spawn(call.run(slot, gone)).await {
            Ok(outcome) => outcome,
            // the task panicked, or the runtime is shutting down: either way its process was killed (`Started`)
            Err(e) => failed(name, 125, format!("the call did not run to its end: {e}"), 0),
        }
    }

    /// One call without a log, to see that the sandbox can run the tool at all (sandbox.mjs:392-406, selfCheck in the
    /// modes read and python): `true` for the shell, a script that prints 42 for Python.
    pub async fn self_check(&self) -> Result<(), String> {
        let (text, what) = match self.kind {
            ToolKind::Shell => ("true", "a command"),
            ToolKind::Python => ("print(6 * 7)", "the python tool"),
        };
        let r = self.run("self-check", None, text).await;
        let ok = r.failure.is_none()
            && r.exit == 0
            && match self.kind {
                ToolKind::Shell => r.out_chars == 0,
                ToolKind::Python => r.text == "42\n[exit code: 0]",
            };
        if ok {
            return Ok(());
        }
        let why = r.failure.unwrap_or_else(|| r.text.chars().take(300).collect());
        Err(format!("the sandbox cannot run {what} (exit {}: {why}); its programs are in {}", r.exit, self.tools.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logfile::TestDir;

    const LOG: &str = "## #0 user 2026-12-12 09:05\nhi\n\n## #1 assistant 2026-12-12 09:05\nhello\nthere\n";

    fn cfg(kind: ToolKind, seconds: u64) -> ToolCfg {
        ToolCfg { kind, seconds, ..ToolCfg::default() }
    }

    /// The sandbox of a test. None when UNCURSED_TOOLS is not set (the nix package build: it has no user namespaces
    /// to rely on): the test then says so in one line and passes. Where the variable is set, a sandbox that cannot
    /// be opened fails the test.
    fn sandbox(kind: ToolKind, seconds: u64) -> Option<Sandbox> {
        let Some(tools) = std::env::var_os(TOOLS_ENV) else {
            println!("UNCURSED_TOOLS is not set: this test started no sandbox");
            return None;
        };
        Some(Sandbox::open(Path::new(&tools), &cfg(kind, seconds)).expect("the sandbox opens"))
    }

    /// The same sandbox as on a machine where no systemd user scope can be made: bwrap alone, lower limits.
    fn without_scope(mut sb: Sandbox) -> Sandbox {
        sb.scope = None;
        sb
    }

    /// A log.md for one test, under target/tmp.
    fn log_file(tmp: &TestDir) -> PathBuf {
        let path = tmp.0.join("log.md");
        std::fs::write(&path, LOG).unwrap();
        path
    }

    /// One shell call that must have run: no failure, no warning.
    async fn sh(sb: &Sandbox, log: &Path, cmd: &str) -> Outcome {
        let r = sb.run("log_shell", Some(log), cmd).await;
        assert_eq!((&r.failure, &r.warning), (&None, &None), "{cmd}: {}", r.text);
        r
    }

    /// Processes of this machine whose command line holds `marker`.
    fn alive(marker: &str) -> usize {
        let Ok(dir) = std::fs::read_dir("/proc") else { return 0 };
        dir.flatten().filter(|e| std::fs::read(e.path().join("cmdline")).is_ok_and(|c| String::from_utf8_lossy(&c).contains(marker))).count()
    }

    /// Waits until no process holds `marker` in its command line, for up to 5 s. The count that is left.
    async fn gone(marker: &str) -> usize {
        for _ in 0..100 {
            if alive(marker) == 0 {
                return 0;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        alive(marker)
    }

    fn shaped(cap: usize, line: usize, parts: &[&str]) -> Shape {
        let mut s = Shaper::new(cap, line);
        parts.iter().for_each(|p| s.feed(p));
        s.end()
    }

    #[test]
    fn numbers_get_thousands_separators() {
        let all: Vec<String> = [0, 7, 999, 1_000, 6_000, 12_345, 100_000, 1_288_895, 1_000_000_000].into_iter().map(n).collect();
        assert_eq!(all, ["0", "7", "999", "1,000", "6,000", "12,345", "100,000", "1,288,895", "1,000,000,000"]);
    }

    #[test]
    fn the_shaper_cuts_lines_and_caps_the_output() {
        // short output is shown as it is, with or without a last line break, in one piece or in many
        let s = shaped(6_000, 1_000, &["one\ntwo\n"]);
        assert_eq!(s, Shape { shown: "one\ntwo\n".into(), shown_chars: 8, total: 8, capped: false, long_lines: 0, cap: 6_000 });
        assert_eq!(shaped(6_000, 1_000, &["one\ntwo"]).shown, "one\ntwo");
        assert_eq!(shaped(6_000, 1_000, &["o", "ne\n", "", "tw", "o"]).shown, "one\ntwo");
        assert_eq!(shaped(6_000, 1_000, &[]), Shape { shown: String::new(), shown_chars: 0, total: 0, capped: false, long_lines: 0, cap: 6_000 });

        // a long line: its first 1,000 characters, then what was cut. A line of exactly 1,000 is whole
        let long = format!("{}\nshort line\n", "x".repeat(5_000));
        let s = shaped(6_000, 1_000, &[&long]);
        assert_eq!(s.shown, format!("{}[+4,000 characters]\nshort line\n", "x".repeat(1_000)));
        assert_eq!((s.total, s.shown_chars, s.long_lines, s.capped), (5_012, 1_031, 1, false));
        let s = shaped(6_000, 1_000, &[&format!("{}\n", "x".repeat(1_000))]);
        assert_eq!((s.shown_chars, s.long_lines), (1_001, 0));
        // the same line in pieces, and without a line break at its end
        let s = shaped(6_000, 1_000, &["x".repeat(900).as_str(), "x".repeat(200).as_str(), "x".repeat(3_900).as_str()]);
        assert_eq!(s.shown, format!("{}[+4,000 characters]", "x".repeat(1_000)));
        assert_eq!((s.total, s.long_lines), (5_000, 1));

        // the cap: the first 10 characters of what the lines give; the rest is counted
        let s = shaped(10, 1_000, &["abc\ndef\nghi\njkl\n", "mno\n"]);
        assert_eq!(s, Shape { shown: "abc\ndef\ngh".into(), shown_chars: 10, total: 20, capped: true, long_lines: 0, cap: 10 });
        // output that ends at the cap was not cut
        let s = shaped(8, 1_000, &["abc\ndef\n"]);
        assert_eq!((s.shown.as_str(), s.capped), ("abc\ndef\n", false));
        let s = shaped(8, 1_000, &["abc\ndef\n", "g"]);
        assert_eq!((s.shown.as_str(), s.capped, s.total), ("abc\ndef\n", true, 9));
        // the cap counts what a cut line gives, its note included
        let s = shaped(8, 3, &["abcdef\nxyz\n"]);
        assert_eq!((s.shown.as_str(), s.capped, s.long_lines), ("abc[+3 c", true, 1));

        // a character is a scalar value, whatever its bytes
        let s = shaped(6_000, 3, &["äöü€𝄞\n"]);
        assert_eq!((s.shown.as_str(), s.total), ("äöü[+2 characters]\n", 6));
        let s = shaped(2, 1_000, &["€𝄞ä\n"]);
        assert_eq!((s.shown.as_str(), s.shown_chars, s.capped), ("€𝄞", 2, true));
    }

    #[test]
    fn bytes_are_decoded_as_they_come() {
        let decode = |parts: &[&[u8]]| {
            let (mut d, mut out) = (Utf8::default(), String::new());
            parts.iter().for_each(|p| d.feed(p, &mut out));
            d.end(&mut out);
            out
        };
        assert_eq!(decode(&[b"plain ", "ä€𝄞".as_bytes()]), "plain ä€𝄞");
        // a character that two or three reads share
        let clef = "𝄞".as_bytes();
        assert_eq!(decode(&[b"a", &clef[..1], &clef[1..3], &clef[3..], b"b"]), "a𝄞b");
        assert_eq!(decode(&[&"€".as_bytes()[..2], &"€".as_bytes()[2..]]), "€");
        // broken sequences: one U+FFFD each, and the text around them stays
        assert_eq!(decode(&[b"a\xffb"]), "a\u{FFFD}b");
        assert_eq!(decode(&[b"a\xe2\x82", b"b"]), "a\u{FFFD}b");
        assert_eq!(decode(&[b"a\xe2\x82"]), "a\u{FFFD}", "the output ends inside a character");
        assert_eq!(decode(&[b"\xc3", b"\xc3\xa4"]), "\u{FFFD}ä");
    }

    #[test]
    fn the_result_text() {
        let shape = |shown: &str, total: u64, capped: bool| Shape { shown: shown.into(), shown_chars: shown.chars().count(), total, capped, long_lines: 0, cap: 6_000 };
        assert_eq!(result_text(&shape("", 0, false), 0, false, ToolKind::Shell, 10), "[exit code: 0]");
        assert_eq!(result_text(&shape("a\nb\n", 4, false), 3, false, ToolKind::Shell, 10), "a\nb\n[exit code: 3]");
        assert_eq!(result_text(&shape("a\nb", 3, false), 0, false, ToolKind::Shell, 10), "a\nb\n[exit code: 0]");
        assert_eq!(
            result_text(&shape("1\n2", 1_288_895, true), 0, false, ToolKind::Shell, 10),
            "1\n2\n[output cap: cut here after 6,000 chars; the command printed 1,288,895 chars and ran on]\n[exit code: 0]"
        );
        assert_eq!(result_text(&shape("started\n", 8, false), 124, true, ToolKind::Shell, 10), "started\n[time limit: killed after 10 s]\n[exit code: 124]");
        assert_eq!(
            result_text(&shape("x", 7_000, true), 124, true, ToolKind::Python, 2),
            "x\n[output cap: cut here after 6,000 chars; the script printed 7,000 chars and ran on]\n[time limit: killed after 2 s]\n[exit code: 124]"
        );
    }

    #[test]
    fn a_failure_keeps_its_reason_out_of_the_text() {
        let r = failed("log_shell", 127, "cannot start the sandbox: /nix/store/x-bubblewrap/bin/bwrap: No such file or directory".into(), 3);
        assert_eq!(r.text, "[the log_shell tool failed]\n[exit code: 127]");
        assert_eq!((r.exit, r.out_chars, r.shown_chars, r.long_lines, r.ms, r.timed_out, r.not_run, r.not_run_reason(), &r.warning), (127, 0, 0, 0, 3, false, false, None, &None));
        assert_eq!(r.failure.as_deref(), Some("cannot start the sandbox: /nix/store/x-bubblewrap/bin/bwrap: No such file or directory"));
        assert_eq!(failed("log_python", 1, "x".into(), 0).text, "[the log_python tool failed]\n[exit code: 1]");
    }

    #[test]
    fn a_call_without_a_text_to_run_is_refused() {
        let text = |r: Result<&str, Outcome>| {
            let r = r.unwrap_err();
            assert_eq!((r.exit, r.out_chars, r.shown_chars, r.ms, r.timed_out, &r.failure, &r.warning), (2, 0, 0, 0, false, &None, &None));
            // the journal gets the reason that the text gives
            assert_eq!((r.not_run, r.text.as_str()), (true, format!("[not run: {}]\n[exit code: 2]", r.not_run_reason().expect("a reason")).as_str()));
            r.text
        };
        let (shell, python) = (ToolKind::Shell, ToolKind::Python);
        assert_eq!(call_text("log_shell", shell, &json!({"cmd": "grep -n hi log.md"})), Ok("grep -n hi log.md"));
        assert_eq!(call_text("log_python", python, &json!({"code": "print(1)"})), Ok("print(1)"));
        assert_eq!(call_text("log_shell", shell, &json!({"cmd": ""})), Ok(""), "an empty command is a command");

        // no string under the one parameter
        for input in [json!({}), json!({"code": "ls"}), json!({"cmd": 7}), json!({"cmd": ["ls"]}), json!({"cmd": null}), json!("ls"), json!(null), json!(["ls"])] {
            assert_eq!(text(call_text("log_shell", shell, &input)), "[not run: the log_shell tool takes one string parameter, cmd]\n[exit code: 2]", "{input}");
        }
        assert_eq!(text(call_text("log_python", python, &json!({"cmd": "ls"}))), "[not run: the log_python tool takes one string parameter, code]\n[exit code: 2]");
        // the name is the caller's
        assert_eq!(text(call_text("memory", shell, &json!({}))), "[not run: the memory tool takes one string parameter, cmd]\n[exit code: 2]");

        // a NUL byte
        assert_eq!(text(call_text("log_shell", shell, &json!({"cmd": "echo a\0b"}))), "[not run: the command holds a NUL byte]\n[exit code: 2]");
        assert_eq!(text(call_text("log_python", python, &json!({"code": "print('\0')"}))), "[not run: the code holds a NUL byte]\n[exit code: 2]");

        // longer than 100,000 characters
        let long = "x".repeat(100_000);
        assert_eq!(call_text("log_shell", shell, &json!({"cmd": long})), Ok(long.as_str()));
        let longer = format!("{long}x");
        assert_eq!(text(call_text("log_shell", shell, &json!({"cmd": longer}))), "[not run: the command is longer than 100,000 chars]\n[exit code: 2]");
        assert_eq!(text(call_text("log_python", python, &json!({"code": longer}))), "[not run: the code is longer than 100,000 chars]\n[exit code: 2]");
        // characters, not bytes: more of them than that says so, whatever their bytes
        let longer = "ä".repeat(100_001);
        assert_eq!(text(call_text("log_shell", shell, &json!({"cmd": longer}))), "[not run: the command is longer than 100,000 chars]\n[exit code: 2]");

        // not too many characters, but more bytes than one argument of a program can have
        let long = format!("{}x", "ä".repeat(65_535));
        assert_eq!((long.chars().count(), long.len()), (65_536, 131_071));
        assert_eq!(call_text("log_shell", shell, &json!({"cmd": long})), Ok(long.as_str()));
        let longer = "ä".repeat(65_536);
        assert_eq!(text(call_text("log_shell", shell, &json!({"cmd": longer}))), "[not run: the command is longer than 131,071 bytes]\n[exit code: 2]");
        let longer = "ä".repeat(100_000);
        assert_eq!(text(call_text("log_shell", shell, &json!({"cmd": longer}))), "[not run: the command is longer than 131,071 bytes]\n[exit code: 2]");
        assert_eq!(text(call_text("log_python", python, &json!({"code": longer}))), "[not run: the code is longer than 131,071 bytes]\n[exit code: 2]");
    }

    #[test]
    fn a_call_that_is_not_run_says_why() {
        let r = not_run("at most 8 calls per round");
        assert_eq!(r.text, "[not run: at most 8 calls per round]\n[exit code: 2]");
        assert_eq!((r.exit, r.out_chars, r.shown_chars, r.ms, r.timed_out, r.not_run, &r.failure, &r.warning), (2, 0, 0, 0, false, true, &None, &None));
        assert_eq!(r.not_run_reason(), Some("at most 8 calls per round"));
        // a command can print the same words and end with 2: that call was run
        let ran = Outcome { not_run: false, ..r };
        assert_eq!(ran.not_run_reason(), None);
    }

    #[test]
    fn the_tool_as_the_model_sees_it() {
        let shell = tool_definition("log_shell", &ToolCfg::default(), false);
        assert_eq!(
            shell.to_string(),
            r###"{"name":"log_shell","description":"Run a shell command in the directory of the conversation's log. /log (read-only, also the working directory) holds log.md, the log of every message of the conversation, each under a header line \"## #<n> <role> <date> <time>\" (UTC). Programs: sh, coreutils, grep, sed, awk, rg, jq, python3. No network. A call ends after 10 s; output beyond 6,000 chars is cut, and so is a line beyond 1,000 chars. Returns stdout and stderr, then the exit code.","input_schema":{"type":"object","properties":{"cmd":{"type":"string","description":"Command line for sh -c."}},"required":["cmd"]}}"###
        );
        let python = tool_definition("log_python", &cfg(ToolKind::Python, 10), false);
        assert_eq!(
            python.to_string(),
            r###"{"name":"log_python","description":"Run Python 3 code in the directory of the conversation's log. /log (read-only, also the working directory) holds log.md, the log of every message of the conversation, each under a header line \"## #<n> <role> <date> <time>\" (UTC). The code runs as a script with the standard library and no network; each call starts fresh. Returns what the script prints. A call ends after 10 s; output beyond 6,000 chars is cut, and so is a line beyond 1,000 chars.","input_schema":{"type":"object","properties":{"code":{"type":"string","description":"Python 3 source."}},"required":["code"]}}"###
        );
        // the numbers are the config's, and the name is the caller's
        let other = tool_definition("memory", &ToolCfg { seconds: 20, out_chars: 12_000, line_chars: 2_000, ..ToolCfg::default() }, false);
        assert_eq!(other["name"], "memory");
        assert!(other["description"].as_str().unwrap().contains(" A call ends after 20 s; output beyond 12,000 chars is cut, and so is a line beyond 2,000 chars. "));
    }

    /// In a session of an API key (cursed mode) the log is the key's: the description says so, and every other word
    /// of the definition stays.
    #[test]
    fn the_tool_over_the_log_of_a_key() {
        let shell = tool_definition("log_shell", &ToolCfg::default(), true);
        assert_eq!(
            shell.to_string(),
            r###"{"name":"log_shell","description":"Run a shell command in the directory of the conversation's log. /log (read-only, also the working directory) holds log.md, the log of every message of this conversation and of the other conversations made with the same API key, each under a header line \"## #<n> <role> <date> <time> <conversation>\" (UTC). Programs: sh, coreutils, grep, sed, awk, rg, jq, python3. No network. A call ends after 10 s; output beyond 6,000 chars is cut, and so is a line beyond 1,000 chars. Returns stdout and stderr, then the exit code.","input_schema":{"type":"object","properties":{"cmd":{"type":"string","description":"Command line for sh -c."}},"required":["cmd"]}}"###
        );
        let python = tool_definition("log_python", &cfg(ToolKind::Python, 10), true);
        assert_eq!(
            python.to_string(),
            r###"{"name":"log_python","description":"Run Python 3 code in the directory of the conversation's log. /log (read-only, also the working directory) holds log.md, the log of every message of this conversation and of the other conversations made with the same API key, each under a header line \"## #<n> <role> <date> <time> <conversation>\" (UTC). The code runs as a script with the standard library and no network; each call starts fresh. Returns what the script prints. A call ends after 10 s; output beyond 6,000 chars is cut, and so is a line beyond 1,000 chars.","input_schema":{"type":"object","properties":{"code":{"type":"string","description":"Python 3 source."}},"required":["code"]}}"###
        );
        // the one sentence about the log is all that differs
        for kind in [ToolKind::Shell, ToolKind::Python] {
            let (own, keyed) = (tool_definition("t", &cfg(kind, 10), false), tool_definition("t", &cfg(kind, 10), true));
            let (own, keyed) = (own["description"].as_str().unwrap(), keyed["description"].as_str().unwrap());
            assert_eq!(keyed.replace("of this conversation and of the other conversations made with the same API key", "of the conversation").replace(" <time> <conversation>", " <time>"), own);
        }
    }

    #[test]
    fn the_launchers() {
        assert_eq!(launcher(ToolKind::Shell, true), r#"ulimit -u 256 && ulimit -v 4194304 || exit 125; printf '\001uncursed: command started\n' >&2; exec sh -c -- "$1" 2>&1"#);
        assert_eq!(
            launcher(ToolKind::Python, false),
            r#"ulimit -u 128 && ulimit -v 2097152 || exit 125; printf '%s' "$1" > /tmp/script.py || exit 125; printf '\001uncursed: command started\n' >&2; exec python3 -u /tmp/script.py"#
        );
    }

    #[test]
    fn the_command_line_of_a_call() {
        let strs = |args: &[OsString]| args.iter().map(|a| a.to_str().unwrap().to_string()).collect::<Vec<_>>();
        let mut sb = Sandbox { tools: "/t".into(), closure: vec!["/nix/store/a-bash".into(), "/nix/store/b-glibc".into()], kind: ToolKind::Shell, seconds: 10, out_chars: 6_000, line_chars: 1_000, scope: None };
        // bwrap alone: the lower limits. The model's text is the last argument, as it is
        let text = "grep -c '^## #' log.md; echo \"$$ ${HOME}\"\n-- 'x'";
        let (program, args) = sb.command_line(Some(Path::new("/logs/c1/log.md")), text);
        assert_eq!(program, Path::new("/t/bwrap"));
        let inside = [
            "--unshare-all", "--die-with-parent", "--new-session", "--clearenv", "--setenv", "PATH", "/bin", "--setenv", "LANG", "C.UTF-8", "--setenv", "RIPGREP_CONFIG_PATH", "/etc/ripgreprc",
            "--ro-bind", "/nix/store/a-bash", "/nix/store/a-bash", "--ro-bind", "/nix/store/b-glibc", "/nix/store/b-glibc", "--ro-bind", "/t/bin", "/bin", "--symlink", "/bin/env", "/usr/bin/env",
            "--ro-bind", "/t/ripgreprc", "/etc/ripgreprc", "--dir", "/log", "--ro-bind", "/logs/c1/log.md", "/log/log.md", "--dev", "/dev", "--size", "67108864", "--tmpfs", "/tmp",
            "--remount-ro", "/dev", "--remount-ro", "/", "--chdir", "/log", "--", "/bin/sh", "-c",
        ];
        let mut want: Vec<String> = inside.iter().map(|a| a.to_string()).collect();
        want.extend([launcher(ToolKind::Shell, false), "sh".into(), text.into()]);
        assert_eq!(strs(&args), want);

        // in a scope: systemd-run in front, the higher limits, and here the python launcher
        sb.scope = Some("/sys/systemd-run".into());
        sb.kind = ToolKind::Python;
        let (program, args) = sb.command_line(Some(Path::new("/logs/c1/log.md")), "print(1)");
        assert_eq!(program, Path::new("/sys/systemd-run"));
        let mut want: Vec<String> = ["--user", "--scope", "--quiet", "--collect", "--expand-environment=no", "--description=uncursed tool call", "-p", "MemoryMax=2147483648", "-p", "MemorySwapMax=0", "-p", "TasksMax=300", "-p", "RuntimeMaxSec=15", "--", "/t/bwrap"]
            .iter()
            .chain(&inside)
            .map(|a| a.to_string())
            .collect();
        want.extend([launcher(ToolKind::Python, true), "sh".into(), "print(1)".into()]);
        assert_eq!(strs(&args), want);

        // the path of the log is made absolute; without a log nothing is bound into /log
        let (_, args) = sb.command_line(Some(Path::new("logs/c1/log.md")), "print(1)");
        let cwd = std::env::current_dir().unwrap();
        let args = strs(&args);
        let at = args.iter().position(|a| a == "/log/log.md").unwrap();
        assert_eq!(args[at - 2..at], ["--ro-bind".to_string(), cwd.join("logs/c1/log.md").to_str().unwrap().to_string()]);
        let (_, args) = sb.command_line(None, "print(1)");
        let args = strs(&args);
        assert_eq!(args.len(), want.len() - 3);
        assert!(!args.contains(&"/log/log.md".to_string()) && args.contains(&"/log".to_string()));
    }

    #[test]
    fn the_mark_parts_the_sandbox_s_stderr_from_the_command_s() {
        let run = |kind: ToolKind, out: &[&[u8]], err: &[&[u8]]| {
            let mut p = Pipes::new(kind, 6_000, 1_000);
            out.iter().for_each(|b| p.stdout(b));
            err.iter().for_each(|b| p.stderr(b));
            p.end()
        };
        // no mark: the command was not started, and what was written is the reason
        let (shape, started, own) = run(ToolKind::Shell, &[], &[b"bwrap: Can't find source path /x/log.md: No such file or directory\n"]);
        assert_eq!((shape.total, started, own.as_str()), (0, false, "bwrap: Can't find source path /x/log.md: No such file or directory"));
        let (_, started, own) = run(ToolKind::Shell, &[], &[]);
        assert_eq!((started, own.as_str()), (false, ""));
        // shell: the mark alone, in one read or byte by byte
        let (shape, started, own) = run(ToolKind::Shell, &[b"out\n"], &[MARK]);
        assert_eq!((shape.shown.as_str(), started, own.as_str()), ("out\n", true, ""));
        let bytes: Vec<&[u8]> = MARK.chunks(1).collect();
        assert!(run(ToolKind::Shell, &[], &bytes).1);
        // shell: what stands around the mark is a warning, and never output
        let (shape, started, own) = run(ToolKind::Shell, &[b"out\n"], &[b"bwrap: a note\n\x01uncur", b"sed: command started\nlate\n"]);
        assert_eq!((shape.shown.as_str(), started, own.as_str()), ("out\n", true, "bwrap: a note\nlate"));
        // python: what comes after the mark is the script's stderr. It follows the stdout, on a line of its own
        let (shape, started, own) = run(ToolKind::Python, &[b"printed"], &[b"\x01uncursed: command started\nTraceback\n", b"ValueError\n"]);
        assert_eq!((shape.shown.as_str(), shape.total, started, own.as_str()), ("printed\nTraceback\nValueError\n", 29, true, ""));
        let (shape, _, own) = run(ToolKind::Python, &[b"printed\n"], &[b"a note\n", MARK, b"Traceback\n"]);
        assert_eq!((shape.shown.as_str(), own.as_str()), ("printed\nTraceback\n", "a note"));
        // a script can write the mark itself: only the first one counts
        let (shape, _, _) = run(ToolKind::Python, &[], &[MARK, MARK]);
        assert_eq!(shape.shown, "\u{1}uncursed: command started\n");
        // more stderr than is held: counted
        let much = vec![b'e'; ERR_KEEP + 500];
        let (shape, _, _) = run(ToolKind::Python, &[], &[MARK, &much]);
        assert_eq!((shape.total, shape.capped, shape.long_lines), (ERR_KEEP as u64 + 500, false, 1));
        assert_eq!(shape.shown, format!("{}[+{} characters]", "e".repeat(1_000), n(ERR_KEEP as u64 - 1_000)));
    }

    #[test]
    fn a_tools_directory_that_lacks_a_file_cannot_be_opened() {
        let tmp = TestDir::new("sandbox-open");
        let tools = tmp.0.join("tools");
        let err = |tools: &Path| Sandbox::open(tools, &ToolCfg::default()).err().expect("it does not open");
        assert!(err(Path::new("")).contains("empty name"));
        assert!(err(&tools).contains("closure.txt cannot be read"), "{}", err(&tools));
        std::fs::create_dir_all(tools.join("bin")).unwrap();
        std::fs::write(tools.join("closure.txt"), "\n").unwrap();
        assert!(err(&tools).contains("closure.txt must name the store paths"), "{}", err(&tools));
        std::fs::write(tools.join("closure.txt"), "relative/path\n").unwrap();
        assert!(err(&tools).contains("closure.txt must name the store paths"), "{}", err(&tools));
        // a closure of one path that exists, and every file but bwrap
        let store_path = std::path::absolute(&tmp.0).unwrap();
        std::fs::write(tools.join("closure.txt"), format!("{}\n", store_path.display())).unwrap();
        for f in ["ripgreprc", "bin/sh", "bin/python3"] {
            std::fs::write(tools.join(f), "").unwrap();
        }
        let e = err(&tools);
        assert!(e.starts_with("programs of the sandbox are missing") && e.ends_with("/tools/bwrap"), "{e}");
        // every file there, and a path of the closure gone
        std::fs::write(tools.join("bwrap"), "").unwrap();
        std::fs::write(tools.join("closure.txt"), format!("{}\n{}/gone\n", store_path.display(), store_path.display())).unwrap();
        let e = err(&tools);
        assert!(e.starts_with("programs of the sandbox are missing") && e.ends_with("/gone"), "{e}");
        for f in ["bwrap", "ripgreprc", "bin/sh", "bin/python3"] {
            std::fs::write(tools.join("closure.txt"), format!("{}\n", store_path.display())).unwrap();
            std::fs::rename(tools.join(f), tools.join("away")).unwrap();
            assert!(err(&tools).ends_with(&format!("/tools/{f}")), "{f}");
            std::fs::rename(tools.join("away"), tools.join(f)).unwrap();
        }
    }

    #[tokio::test]
    async fn the_real_tools_without_bwrap_cannot_be_opened() {
        let Some(real) = std::env::var_os(TOOLS_ENV).map(PathBuf::from) else {
            println!("UNCURSED_TOOLS is not set: this test started no sandbox");
            return;
        };
        let tmp = TestDir::new("sandbox-no-bwrap");
        let tools = tmp.0.join("tools");
        std::fs::create_dir_all(&tools).unwrap();
        std::os::unix::fs::symlink(real.join("bin"), tools.join("bin")).unwrap();
        for f in ["closure.txt", "ripgreprc"] {
            std::fs::copy(real.join(f), tools.join(f)).unwrap();
        }
        let e = Sandbox::open(&tools, &ToolCfg::default()).err().expect("it does not open");
        assert!(e.starts_with("programs of the sandbox are missing") && e.ends_with("/tools/bwrap"), "{e}");
        // with a bwrap that is not one, it opens and the self-check says that no command runs
        std::fs::write(tools.join("bwrap"), format!("#!{}\nexit 1\n", real.join("bin/sh").display())).unwrap();
        std::fs::set_permissions(tools.join("bwrap"), std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        let sb = Sandbox::open(&tools, &ToolCfg::default()).unwrap();
        let e = sb.self_check().await.unwrap_err();
        assert!(e.starts_with("the sandbox cannot run a command (exit 1: the sandbox ended before it started the command (exit 1))"), "{e}");
    }

    #[tokio::test]
    async fn the_self_check_runs_a_call_of_each_kind() {
        // a turn runs in a task of its own, on any thread: a call must be able to move there
        fn can_move_to_a_task<T: Send>(_: &T) {}
        for kind in [ToolKind::Shell, ToolKind::Python] {
            let Some(sb) = sandbox(kind, 10) else { return };
            assert_eq!(sb.kind(), kind);
            let check = sb.self_check();
            can_move_to_a_task(&check);
            assert_eq!(check.await, Ok(()), "{kind:?}");
        }
    }

    #[tokio::test]
    async fn what_is_inside() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-inside");
        let log = log_file(&tmp);
        // the working directory, and the log in it
        let r = sh(&sb, &log, "pwd; ls -A /log; cat log.md").await;
        assert_eq!(r.text, format!("/log\nlog.md\n{LOG}[exit code: 0]"));
        assert_eq!((r.exit, r.out_chars, r.shown_chars, r.long_lines, r.timed_out), (0, 12 + LOG.len() as u64, 12 + LOG.len(), 0, false));
        // the environment: the three variables of the sandbox, and what the shell sets itself
        let r = sh(&sb, &log, "env | sort").await;
        assert_eq!(r.text, "LANG=C.UTF-8\nPATH=/bin\nPWD=/log\nRIPGREP_CONFIG_PATH=/etc/ripgreprc\nSHLVL=1\n_=/bin/env\n[exit code: 0]");
        let r = sh(&sb, &log, "echo \"${HOME:-no HOME} ${USER:-no USER} $(cat /etc/ripgreprc)\"").await;
        assert_eq!(r.text, "no HOME no USER --sort=path\n[exit code: 0]");
        // the programs
        let r = sh(&sb, &log, "for p in sh ls grep sed awk rg jq python3 env; do command -v $p; done; /usr/bin/env true; command -v bwrap curl ssh; echo $?").await;
        assert_eq!(r.text, "/bin/sh\n/bin/ls\n/bin/grep\n/bin/sed\n/bin/awk\n/bin/rg\n/bin/jq\n/bin/python3\n/bin/env\n1\n[exit code: 0]");
        let r = sh(&sb, &log, "grep -c '^## #' log.md; sed -n 2p log.md; awk 'NR==4{print $2}' log.md; rg -n hello; echo '{\"a\":[1,2]}' | jq -c .a; python3 -c 'print(6 * 7)'").await;
        assert_eq!(r.text, "2\nhi\n#1\nlog.md:5:hello\n[1,2]\n42\n[exit code: 0]");
        // programs that need more than their own file: a script with an interpreter line, Python's library
        let r = sh(&sb, &log, "egrep -c 'hello|there' log.md 2>/dev/null; python3 -c 'import json, re, sqlite3, datetime, collections; print(json.dumps([1]))'").await;
        assert_eq!(r.text, "2\n[1]\n[exit code: 0]");
        // nothing of the host: the root holds the sandbox's own seven, and of these directories of a host not one
        // is there (ls prints a line for each that is)
        let r = sh(&sb, &log, "ls /; ls -d /home /containers /proc /run /root /var /sys 2>/dev/null | wc -l; ls /dev | sort | tr '\\n' ' '").await;
        assert!(r.text.starts_with("bin\ndev\netc\nlog\nnix\ntmp\nusr\n0\n"), "{}", r.text);
        // without a log /log is empty
        let r = sb.run("log_shell", None, "pwd; ls -A /log | wc -l").await;
        assert_eq!((r.text.as_str(), &r.failure), ("/log\n0\n[exit code: 0]", &None));
    }

    #[tokio::test]
    async fn the_command_reaches_sh_as_written() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-as-written");
        let log = log_file(&tmp);
        // systemd-run would make "$" of "$$" and the host's home of "${HOME}"
        let r = sh(&sb, &log, "x=abc; echo \"pid=$$ home=${HOME:-not set} x=${x} len=${#x} upper=${x^^}\"").await;
        let pid = r.text.strip_prefix("pid=").and_then(|t| t.split_once(' ')).map(|(pid, _)| pid).unwrap_or("");
        assert!(!pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()), "{}", r.text);
        assert_eq!(r.text, format!("pid={pid} home=not set x=abc len=3 upper=ABC\n[exit code: 0]"));
        // a here-document, quotes of both kinds, a backslash and a line break
        let r = sh(&sb, &log, "cat <<'EOF'\nhere: ${PRICE} $$ $5 `tick` \"double\" 'single' \\n %s\nEOF\necho 'it'\\''s' \"a  b\"").await;
        assert_eq!(r.text, "here: ${PRICE} $$ $5 `tick` \"double\" 'single' \\n %s\nit's a  b\n[exit code: 0]");
        // a text that starts with a dash is a command, not an option of sh, bwrap or systemd-run
        let r = sh(&sb, &log, "-x").await;
        assert_eq!(r.text, "sh: line 1: -x: command not found\n[exit code: 127]");
        let r = sh(&sb, &log, "--help").await;
        assert_eq!(r.text, "sh: line 1: --help: command not found\n[exit code: 127]");
        let r = sh(&sb, &log, "-- echo no").await;
        assert_eq!(r.text, "sh: line 1: --: command not found\n[exit code: 127]");
        // the longest text that is not refused, and an empty one
        let long = format!("echo ok #{}", "x".repeat(TEXT_MAX - 9));
        assert_eq!(call_text("log_shell", ToolKind::Shell, &json!({"cmd": long})), Ok(long.as_str()));
        assert_eq!(sh(&sb, &log, &long).await.text, "ok\n[exit code: 0]");
        // the one with the most bytes: it is still one argument of a program
        let long = format!("echo ok #{}", "ä".repeat(65_531));
        assert_eq!(long.len(), TEXT_MAX_BYTES);
        assert_eq!(call_text("log_shell", ToolKind::Shell, &json!({"cmd": long})), Ok(long.as_str()));
        assert_eq!(sh(&sb, &log, &long).await.text, "ok\n[exit code: 0]");
        assert_eq!(sh(&sb, &log, "").await.text, "[exit code: 0]");
    }

    #[tokio::test]
    async fn the_log_cannot_be_changed() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-read-only");
        let log = log_file(&tmp);
        let cmd = "echo x >> log.md; echo \"append $?\"; sed -i 1d log.md; echo \"sed $?\"; rm log.md; echo \"rm $?\"; chmod u+w log.md; echo \"chmod $?\"; \
                   python3 -c \"open('/log/log.md', 'a').write('x')\" 2>/dev/null; echo \"python $?\"; echo x > /log/new.txt; echo \"new $?\"; \
                   mv log.md /tmp/moved; echo \"mv $?\"; echo x > /x; echo \"root $?\"; echo x > /bin/x; echo \"bin $?\"; ls -A /log";
        let r = sh(&sb, &log, &format!("({cmd}) 2>/dev/null")).await;
        assert_eq!(r.text, "append 1\nsed 4\nrm 1\nchmod 1\npython 1\nnew 1\nmv 1\nroot 1\nbin 1\nlog.md\n[exit code: 0]");
        // the reasons, as the model reads them
        let r = sh(&sb, &log, "echo x >> log.md; rm log.md").await;
        assert_eq!(r.text, "sh: line 1: log.md: Read-only file system\nrm: cannot remove 'log.md': Read-only file system\n[exit code: 1]");
        assert!(std::fs::read(&log).unwrap() == LOG.as_bytes(), "the file outside is what it was, byte for byte");
        assert_eq!(std::fs::read_dir(&tmp.0).unwrap().count(), 1, "and nothing stands beside it");
    }

    #[tokio::test]
    async fn tmp_can_be_written_and_is_empty_in_the_next_call() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-tmp");
        let log = log_file(&tmp);
        let r = sh(&sb, &log, "grep -n hello log.md > /tmp/hits && cat /tmp/hits; ls -A /tmp").await;
        assert_eq!(r.text, "5:hello\nhits\n[exit code: 0]");
        let r = sh(&sb, &log, "ls -A /tmp | wc -l").await;
        assert_eq!(r.text, "0\n[exit code: 0]");
    }

    #[tokio::test]
    async fn the_output_cap_and_a_long_line() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-cap");
        let log = log_file(&tmp);
        let all: String = (1..=200_000).map(|i| format!("{i}\n")).collect();
        assert_eq!(all.len(), 1_288_895);
        let r = sh(&sb, &log, "seq 1 200000").await;
        assert_eq!(r.text, format!("{}\n[output cap: cut here after 6,000 chars; the command printed 1,288,895 chars and ran on]\n[exit code: 0]", &all[..6_000]));
        assert_eq!((r.exit, r.out_chars, r.shown_chars, r.long_lines, r.timed_out), (0, 1_288_895, 6_000, 0, false));
        // the command ran on: what it did after the cap happened
        let r = sh(&sb, &log, "seq 1 200000; echo done > /tmp/after; cat /tmp/after >&2; exit 7").await;
        assert!(r.text.ends_with("\n[output cap: cut here after 6,000 chars; the command printed 1,288,900 chars and ran on]\n[exit code: 7]"), "{}", &r.text[5_990..]);

        let r = sh(&sb, &log, "python3 -c \"print('x' * 5000); print('short line')\"").await;
        assert_eq!(r.text, format!("{}[+4,000 characters]\nshort line\n[exit code: 0]", "x".repeat(1_000)));
        assert_eq!((r.out_chars, r.shown_chars, r.long_lines), (5_012, 1_031, 1));
        // bytes that are not UTF-8, and a character of 4 bytes
        let r = sh(&sb, &log, "printf 'a\\377b \\360\\235\\204\\236\\n'").await;
        assert_eq!((r.text.as_str(), r.out_chars), ("a\u{FFFD}b 𝄞\n[exit code: 0]", 6));
    }

    #[tokio::test]
    async fn the_time_limit_kills_everything_the_command_started() {
        for (kind, scope) in [(ToolKind::Shell, true), (ToolKind::Python, true), (ToolKind::Shell, false), (ToolKind::Python, false)] {
            let Some(sb) = sandbox(kind, 1) else { return };
            let sb = if scope { sb } else { without_scope(sb) };
            let tmp = TestDir::new("sandbox-time-limit");
            let log = log_file(&tmp);
            // sleeps whose length names this test's processes: one in the background, one in a session of its own,
            // one in front
            let marker = format!("3{}.{}", kind as u8 + 2 * scope as u8, std::process::id());
            let own_session = format!("import os\nif os.fork() == 0:\n    os.setsid()\n    os.execvp('sleep', ['sleep', '{marker}'])\n");
            let (name, text) = match kind {
                ToolKind::Shell => ("log_shell", format!("(sleep {marker} &); python3 -c \"{own_session}\"; echo started; sleep {marker}")),
                ToolKind::Python => ("log_python", format!("import subprocess, time\nsubprocess.Popen(['sleep', '{marker}'])\n{own_session}print('started')\ntime.sleep(300)")),
            };
            let t0 = Instant::now();
            let r = sb.run(name, Some(&log), &text).await;
            let took = t0.elapsed();
            assert_eq!(r.text, "started\n[time limit: killed after 1 s]\n[exit code: 124]", "{kind:?}, scope {}", sb.scoped());
            assert_eq!((r.exit, r.timed_out, &r.failure, &r.warning), (124, true, &None, &None));
            // within the limit and 5 s, without the wait for a slot (other tests hold slots too)
            assert!(r.ms >= 1_000 && r.ms < 6_000 && took.as_millis() as u64 >= r.ms, "{} ms, {took:?}", r.ms);
            assert_eq!(gone(&marker).await, 0, "{kind:?}: no process of the call is left");
        }
    }

    #[tokio::test]
    async fn a_call_ends_in_time_whatever_the_command_does() {
        let Some(sb) = sandbox(ToolKind::Shell, 1) else { return };
        let tmp = TestDir::new("sandbox-in-time");
        let log = log_file(&tmp);
        let marker = format!("35.{}", std::process::id());
        let run = async |sb: &Sandbox, name: &str, text: &str| {
            let r = sb.run(name, Some(&log), text).await;
            assert_eq!((r.exit, r.timed_out, &r.failure), (124, true, &None), "{text}");
            assert!(r.text.ends_with("[time limit: killed after 1 s]\n[exit code: 124]"), "{text}");
            assert!(r.ms >= 1_000 && r.ms < 6_000, "{text}: {} ms", r.ms);
            assert_eq!(gone(&marker).await, 0, "{text}: no process of the call is left");
            r
        };
        // output without end: read and counted, never kept
        let r = run(&sb, "log_shell", &format!("yes # {marker}")).await;
        assert!(r.text.starts_with(&"y\n".repeat(3_000)) && r.text.contains("\n[output cap: cut here after 6,000 chars; the command printed "), "{}", &r.text[5_990..]);
        assert!(r.out_chars > 1_000_000 && r.shown_chars == 6_000, "{}", r.out_chars);
        // both pipes closed, and the command goes on
        let r = run(&sb, "log_shell", &format!("exec >&- 2>&-; sleep 300 # {marker}")).await;
        assert_eq!(r.text, "[time limit: killed after 1 s]\n[exit code: 124]");
        // signals that a command can ignore do not end a call: the kill is one it cannot
        run(&sb, "log_shell", &format!("trap '' TERM INT HUP QUIT; while :; do :; done # {marker}")).await;
        // processes without end: the limit on processes holds them, the time limit ends them
        run(&sb, "log_shell", &format!("b() {{ b | b & }}; b; sleep 300 # {marker}")).await;
        // python: a script's stderr without end is counted beyond what is held back
        let Some(sb) = sandbox(ToolKind::Python, 1) else { return };
        let r = run(&sb, "log_python", &format!("import sys\nprint('first')\nwhile True: sys.stderr.write('e' * 99 + '\\n') # {marker}")).await;
        assert!(r.text.starts_with("first\neeeee") && r.out_chars > ERR_KEEP as u64 && r.shown_chars == 6_000, "{}", r.out_chars);
    }

    #[tokio::test]
    async fn a_call_that_is_dropped_kills_its_sandbox() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-dropped");
        let log = log_file(&tmp);
        let marker = format!("34.{}", std::process::id());
        let text = format!("(sleep {marker} &); sleep {marker}");
        // the call is given up once its two sleeps run (bwrap and its child hold the marker too)
        let all_started = async {
            while alive(&format!("sleep\0{marker}\0")) < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            r = sb.run("log_shell", Some(&log), &text) => panic!("the call ended: {r:?}"),
            _ = all_started => {}
        }
        assert_eq!(gone(&marker).await, 0, "no process of the call is left");
    }

    /// The scope units of tool calls that the user's systemd manager lists.
    fn scope_units(systemctl: &Path) -> Vec<String> {
        let out = std::process::Command::new(systemctl).args(["--user", "list-units", "--type=scope", "--all", "--no-legend", "--plain"]).output().expect("systemctl runs");
        String::from_utf8_lossy(&out.stdout).lines().filter(|l| l.contains("uncursed tool call")).filter_map(|l| l.split_whitespace().next()).map(String::from).collect()
    }

    /// Is this unit there, with a control group that holds no process?
    fn without_process(systemctl: &Path, unit: &str) -> bool {
        let out = std::process::Command::new(systemctl).args(["--user", "show", "-p", "ControlGroup", "--value", "--", unit]).output().expect("systemctl runs");
        let group = String::from_utf8_lossy(&out.stdout).trim().to_string();
        !group.is_empty() && std::fs::read_to_string(format!("/sys/fs/cgroup{group}/cgroup.procs")).is_ok_and(|procs| procs.trim().is_empty())
    }

    #[tokio::test]
    async fn a_call_that_is_dropped_while_its_sandbox_starts_leaves_nothing() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-dropped-early");
        let log = log_file(&tmp);
        // The times in which a kill of the one process that was started left something. Without a scope: a bwrap
        // asleep for good, 240 calls dropped 0 to 24 ms after their start. With one: a scope unit without a process,
        // 150 calls dropped 0 to 60 ms after it
        let systemctl = sb.scope.as_ref().map(|systemd_run| systemd_run.with_file_name("systemctl"));
        let mut sweeps = vec![(without_scope(sandbox(ToolKind::Shell, 10).unwrap()), 240u64, 100u64)];
        if sb.scoped() {
            sweeps.push((sb, 150, 400));
        }
        for (sb, calls, step) in &sweeps {
            let marker = format!("3{}.{}", 6 + sb.scoped() as u8, std::process::id());
            let text = format!("sleep {marker}");
            // units that were there before are not of this test
            let before = systemctl.as_deref().map(scope_units).unwrap_or_default();
            for i in 0..*calls {
                let after = Duration::from_micros(i * step);
                // the slot first: the time runs from the start of the call, not from the wait for a slot
                let slot = SLOTS.acquire().await.ok();
                let t0 = Instant::now();
                tokio::select! {
                    biased;
                    r = sb.run_in(slot, "log_shell", Some(&log), &text) => panic!("the call ended: {r:?}"),
                    // a timer of tokio has steps of 1 ms: too coarse here. Each turn lets the call's task run
                    _ = async { while t0.elapsed() < after { tokio::task::yield_now().await } } => {}
                }
            }
            assert_eq!(gone(&marker).await, 0, "scope {}: no process of a dropped call is left", sb.scoped());
            let Some(systemctl) = systemctl.as_deref().filter(|_| sb.scoped()) else { continue };
            // a unit whose last process has just ended is listed for a moment more: one that is left stays
            let mut left = Vec::new();
            for _ in 0..100 {
                left = scope_units(systemctl).into_iter().filter(|unit| !before.contains(unit) && without_process(systemctl, unit)).collect();
                if left.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(left.is_empty(), "scope units without a process are left (`systemctl --user stop <unit>` ends one): {left:?}");
        }
    }

    #[tokio::test]
    async fn a_scope_ends_by_itself() {
        let Some(sb) = sandbox(ToolKind::Shell, 1) else { return };
        if !sb.scoped() {
            println!("no systemd user scope can be made here: this test started no sandbox");
            return;
        }
        let tmp = TestDir::new("sandbox-scope-ends");
        let log = log_file(&tmp);
        let marker = format!("38.{}", std::process::id());
        // The command line of a call with a time limit of 1 s, started without that limit: nothing but the lifetime
        // of its scope (1 s and 5 s) ends it
        let (program, args) = sb.command_line(Some(&log), &format!("sleep {marker}"));
        assert!(args.contains(&OsString::from("RuntimeMaxSec=6")));
        let t0 = Instant::now();
        let mut sandbox = Started(start(&program, &args).expect("the sandbox starts"));
        let status = tokio::time::timeout(Duration::from_secs(30), sandbox.0.wait()).await.expect("the scope ended its sandbox").unwrap();
        let took = t0.elapsed();
        assert!(!status.success(), "{status:?}");
        assert!(took >= Duration::from_secs(5) && took < Duration::from_secs(15), "{took:?}");
        assert_eq!(gone(&marker).await, 0, "no process of the sandbox is left");
    }

    #[tokio::test]
    async fn a_descriptor_this_process_was_started_with_does_not_reach_the_command() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-descriptors");
        let log = log_file(&tmp);
        // A file of the host, open to read and to append, in a descriptor that every process started from here
        // inherits: what `uncursed ... 7<>file` hands to the proxy. Rust opens a file so that it is not inherited
        let outside = tmp.0.join("outside.txt");
        std::fs::write(&outside, "text of the host\n").unwrap();
        let file = std::fs::OpenOptions::new().read(true).append(true).open(&outside).unwrap();
        let fd = std::os::fd::AsRawFd::as_raw_fd(&file);
        // SAFETY: a system call on a descriptor that is open: `file` lives to the end of the test
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFD, 0) }, 0);
        let open = "import os\ndef is_open(fd):\n    try:\n        os.fstat(fd)\n        return True\n    except OSError:\n        return False\nprint([fd for fd in range(1024) if is_open(fd)])\n";
        let cmd = format!("cat <&{fd}; echo written from inside >&{fd}; python3 -c \"{open}\"");
        let scoped = sb.scoped();
        for sb in [Some(sb), scoped.then(|| without_scope(sandbox(ToolKind::Shell, 10).unwrap()))].iter().flatten() {
            let r = sh(sb, &log, &cmd).await;
            assert_eq!(r.text, format!("sh: line 1: {fd}: Bad file descriptor\nsh: line 1: {fd}: Bad file descriptor\n[0, 1, 2]\n[exit code: 0]"), "scope {}", sb.scoped());
            assert_eq!(std::fs::read_to_string(&outside).unwrap(), "text of the host\n", "scope {}", sb.scoped());
        }
        drop(file);
    }

    #[tokio::test]
    async fn the_kernel_s_keyrings_are_closed_to_a_call() {
        let Some(sb) = sandbox(ToolKind::Python, 10) else { return };
        let tmp = TestDir::new("sandbox-keyring");
        let log = log_file(&tmp);
        // The two keyrings of the host that a call could reach: the session keyring of this process and the user
        // keyring of its user
        const RINGS: [libc::c_long; 2] = [libc::KEY_SPEC_SESSION_KEYRING as libc::c_long, libc::KEY_SPEC_USER_KEYRING as libc::c_long];
        let name = format!("uncursed-test-{}", std::process::id());
        let c_name = std::ffi::CString::new(name.as_str()).unwrap();
        // SAFETY: a system call that takes numbers
        let serial = |ring: libc::c_long| unsafe { libc::syscall(libc::SYS_keyctl, libc::KEYCTL_GET_KEYRING_ID, ring, 0) };
        // In how many of the two a key of the test's name is. One that is found is taken out again: this test must
        // leave no key behind, least of all when it fails
        let left = || {
            // SAFETY: system calls with numbers and with two strings that end in a NUL and live through the call
            let in_ring = |ring: &&libc::c_long| unsafe {
                let key = libc::syscall(libc::SYS_keyctl, libc::KEYCTL_SEARCH, **ring, c"user".as_ptr(), c_name.as_ptr(), 0);
                if key != -1 {
                    libc::syscall(libc::SYS_keyctl, libc::KEYCTL_UNLINK, key, **ring);
                }
                key != -1
            };
            RINGS.iter().filter(in_ring).count()
        };
        let (session, user) = (serial(RINGS[0]), serial(RINGS[1]));
        assert!(session > 0 && user > 0, "the keyrings of this process: {session} {user}");
        // The system calls through Python's ctypes. Their numbers differ between architectures: these are the ones
        // of this build. -3 is the session keyring of the process that asks, which is the call's own: a key there is
        // gone with the call, so that is the one to try first. Only when it is refused are the host's two tried, by
        // their numbers, as a command would that had found them. Then the same call by its number in the x32 table
        let code = format!(
            "import ctypes, os\nfrom ctypes import c_long, c_size_t\nlibc = ctypes.CDLL(None, use_errno=True)\nlibc.syscall.restype = c_long\n\
             def call(nr, *args):\n    r = libc.syscall(c_long(nr), *args)\n    return r if r != -1 else os.strerror(ctypes.get_errno())\n\
             ADD_KEY, REQUEST_KEY, KEYCTL, NAME = {}, {}, {}, b'{name}'\n\
             def add(nr, ring):\n    return call(nr, b'user', NAME, b'secret', c_size_t(6), c_long(ring))\n\
             own = add(ADD_KEY, -3)\n\
             print('add_key, own session keyring:', own)\n\
             if isinstance(own, int):\n    raise SystemExit('add_key works: the keyrings of the host were not tried')\n\
             print('add_key, session keyring of the host:', add(ADD_KEY, {session}))\n\
             print('add_key, user keyring of the host:', add(ADD_KEY, {user}))\n\
             print('add_key of the x32 table:', add(0x40000000 + ADD_KEY, -3))\n\
             print('request_key:', call(REQUEST_KEY, b'user', NAME, None, c_long(0)))\n\
             print('keyctl, which keyring:', call(KEYCTL, c_long({}), c_long(-3), c_long(0)))\n\
             print('keyctl, describe the user keyring:', call(KEYCTL, c_long({}), c_long({user}), None, c_size_t(0)))\n",
            libc::SYS_add_key,
            libc::SYS_request_key,
            libc::SYS_keyctl,
            libc::KEYCTL_GET_KEYRING_ID,
            libc::KEYCTL_DESCRIBE,
        );
        let refused = "add_key, own session keyring: Operation not permitted\n\
                       add_key, session keyring of the host: Operation not permitted\n\
                       add_key, user keyring of the host: Operation not permitted\n\
                       add_key of the x32 table: Operation not permitted\n\
                       request_key: Operation not permitted\n\
                       keyctl, which keyring: Operation not permitted\n\
                       keyctl, describe the user keyring: Operation not permitted\n";
        // x86-64 has a second way into the kernel, `int 0x80`, and its calls have the numbers of the 32-bit table:
        // there 20 is getpid and 288 is keyctl (here asked which keyring -3 is, which writes nothing). The filter's
        // rule on the table of a call must end both. The few bytes of machine code put the three arguments where
        // that way wants them. A kernel that was built without these calls ends a process at `int 0x80`, so the
        // script asks in a child, and both answers are right
        #[cfg(target_arch = "x86_64")]
        let (code, ends) = (
            code + "import mmap\n\
                    page = mmap.mmap(-1, 4096, prot=mmap.PROT_READ | mmap.PROT_WRITE | mmap.PROT_EXEC)\n\
                    page.write(bytes.fromhex('53 89f8 89f3 89d1 31d2 cd80 5b c3'))\n\
                    int_80 = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int)(ctypes.addressof(ctypes.c_char.from_buffer(page)))\n\
                    def by_int_80(nr, a, b):\n    r, w = os.pipe()\n    child = os.fork()\n    if child == 0:\n        os.write(w, str(int_80(nr, a, b)).encode())\n        os._exit(0)\n    os.close(w)\n    answer = os.read(r, 32)\n    if os.WIFSIGNALED(os.waitpid(child, 0)[1]):\n        return 'not on this kernel'\n    return int(answer) if int(answer) >= 0 else os.strerror(-int(answer))\n\
                    print('getpid by int 0x80:', by_int_80(20, 0, 0))\n\
                    print('keyctl by int 0x80:', by_int_80(288, 0, -3))\n",
            ["getpid by int 0x80: Operation not permitted\nkeyctl by int 0x80: Operation not permitted\n", "getpid by int 0x80: not on this kernel\nkeyctl by int 0x80: not on this kernel\n"],
        );
        #[cfg(not(target_arch = "x86_64"))]
        let ends = [""; 2];
        let right = ends.map(|end| format!("{refused}{end}[exit code: 0]"));
        let scoped = sb.scoped();
        for sb in [Some(sb), scoped.then(|| without_scope(sandbox(ToolKind::Python, 10).unwrap()))].iter().flatten() {
            let r = sb.run("log_python", Some(&log), &code).await;
            let found = left();
            assert!(right.contains(&r.text), "scope {}: {}", sb.scoped(), r.text);
            assert_eq!((&r.failure, &r.warning), (&None, &None), "scope {}", sb.scoped());
            assert_eq!(found, 0, "scope {}: the call left a key in a keyring of the host", sb.scoped());
        }
    }

    #[tokio::test]
    async fn no_network() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-network");
        let log = log_file(&tmp);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        // from outside the listener can be reached
        drop(std::net::TcpStream::connect(("127.0.0.1", port)).unwrap());
        assert!(listener.accept().is_ok());
        let script = format!(
            "import socket\ntry:\n    socket.create_connection(('127.0.0.1', {port}), 2).close()\n    print('CONNECTED')\nexcept OSError:\n    print('failed')\n"
        );
        let r = sh(&sb, &log, &format!("python3 - <<'EOF'\n{script}EOF\n(echo > /dev/tcp/127.0.0.1/{port}) 2>/dev/null; echo \"sh $?\"")).await;
        assert_eq!(r.text, "failed\nsh 1\n[exit code: 0]");
        assert!(listener.accept().is_err(), "nothing reached the listener");
    }

    #[tokio::test]
    async fn the_limits_on_processes_and_memory() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-limits");
        let log = log_file(&tmp);
        limits_hold(&sb, &log).await;
        if sb.scoped() {
            limits_hold(&without_scope(sb), &log).await;
        }
    }

    async fn limits_hold(sb: &Sandbox, log: &Path) {
        assert_eq!(sb.self_check().await, Ok(()));
        // per process: 256 processes and 4 GiB of address space in a scope, 128 and 2 GiB without one
        let r = sh(sb, log, "ulimit -u; ulimit -v").await;
        assert_eq!(r.text, if sb.scoped() { "256\n4194304\n[exit code: 0]" } else { "128\n2097152\n[exit code: 0]" });
        let forks = "import os, time\nn = 0\ntry:\n    while n < 1000:\n        if os.fork() == 0:\n            time.sleep(2)\n            os._exit(0)\n        n += 1\n    print('NO LIMIT')\nexcept OSError as e:\n    print('fork failed after', n, 'children')\n";
        let r = sh(sb, log, &format!("python3 - <<'EOF'\n{forks}EOF")).await;
        let children: usize = r.text.strip_prefix("fork failed after ").and_then(|t| t.split(' ').next()).and_then(|c| c.parse().ok()).unwrap_or_else(|| panic!("{}", r.text));
        assert!(children > 50 && children < if sb.scoped() { 300 } else { 128 }, "{}", r.text);
        assert_eq!(r.text, format!("fork failed after {children} children\n[exit code: 0]"));

        let r = sh(sb, log, "python3 -c 'b = bytearray(5 * 1024 ** 3); print(len(b))' 2>&1 | tail -n 1; python3 -c 'b = bytearray(64 * 1024 ** 2); print(len(b))'").await;
        assert_eq!(r.text, "MemoryError\n67108864\n[exit code: 0]");
    }

    #[tokio::test]
    async fn exit_codes_and_stderr() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-exit");
        let log = log_file(&tmp);
        assert_eq!(sh(&sb, &log, "exit 3").await.text, "[exit code: 3]");
        let r = sh(&sb, &log, "echo out; echo err >&2; echo more; exit 3").await;
        assert_eq!((r.text.as_str(), r.exit, r.out_chars), ("out\nerr\nmore\n[exit code: 3]", 3, 13));
        assert_eq!(sh(&sb, &log, "grep -c nothing-like-this log.md").await.text, "0\n[exit code: 1]");
        assert_eq!(sh(&sb, &log, "printf 'no line break'").await.text, "no line break\n[exit code: 0]");
        // a command that a signal ends
        let r = sh(&sb, &log, "echo before; kill -9 $$").await;
        assert_eq!((r.text.as_str(), r.exit, r.timed_out), ("before\n[exit code: 137]", 137, false));
    }

    #[tokio::test]
    async fn the_python_kind() {
        let Some(sb) = sandbox(ToolKind::Python, 10) else { return };
        let tmp = TestDir::new("sandbox-python");
        let log = log_file(&tmp);
        let py = async |code: &str| {
            let r = sb.run("log_python", Some(&log), code).await;
            assert_eq!((&r.failure, &r.warning), (&None, &None), "{code}: {}", r.text);
            r
        };
        assert_eq!(py("print(6 * 7)").await.text, "42\n[exit code: 0]");
        // the code is a script, as written: quotes, a dollar, a line break, no line break at its end. The
        // environment is the sandbox's, and what the launcher's shell sets itself
        let r = py("import os, sys\nprint(os.getcwd(), sys.argv, \"$$ ${HOME}\", 'it''s', sorted(os.environ))\nprint(open('log.md').read().count('## #'))").await;
        assert_eq!(r.text, "/log ['/tmp/script.py'] $$ ${HOME} its ['LANG', 'PATH', 'PWD', 'RIPGREP_CONFIG_PATH', 'SHLVL']\n2\n[exit code: 0]");
        // a traceback comes after what was printed, on a line of its own
        let r = py("import sys\nprint('before', end='')\nsys.stdout.flush()\nraise ValueError('boom')").await;
        assert!(r.text.starts_with("before\nTraceback (most recent call last):\n  File \"/tmp/script.py\", line 4, in <module>\n"), "{}", r.text);
        assert!(r.text.ends_with("\nValueError: boom\n[exit code: 1]"), "{}", r.text);
        assert_eq!((r.exit, r.out_chars as usize, r.shown_chars), (1, r.text.chars().count() - "[exit code: 1]".len(), r.text.chars().count() - "[exit code: 1]".len()));
        // also when the script wrote to stderr first
        let r = py("import sys\nprint('to stderr', file=sys.stderr)\nprint('to stdout')").await;
        assert_eq!(r.text, "to stdout\nto stderr\n[exit code: 0]");
        // the log cannot be written
        let r = py("open('/log/log.md', 'a').write('x')").await;
        assert!(r.text.starts_with("Traceback (most recent call last):\n") && r.text.ends_with("\nOSError: [Errno 30] Read-only file system: '/log/log.md'\n[exit code: 1]"), "{}", r.text);
        assert!(std::fs::read(&log).unwrap() == LOG.as_bytes(), "the file outside is what it was, byte for byte");
        // every call starts fresh: no variable and no file of the call before
        let r = py("import os\nx = 5\nopen('/tmp/kept', 'w').write('1')\nprint(sorted(os.listdir('/tmp')))").await;
        assert_eq!(r.text, "['kept', 'script.py']\n[exit code: 0]");
        let r = py("import os\nprint(os.listdir('/tmp'))\nprint(x)").await;
        assert!(r.text.starts_with("['script.py']\nTraceback (most recent call last):\n") && r.text.ends_with("\nNameError: name 'x' is not defined\n[exit code: 1]"), "{}", r.text);
        // the cap says "the script", and stderr is under it too
        let r = py("import sys\nfor i in range(3000): print(i)\nprint('e' * 5000, file=sys.stderr)").await;
        assert!(r.text.ends_with("\n[output cap: cut here after 6,000 chars; the script printed 18,891 chars and ran on]\n[exit code: 0]"), "{}", &r.text[5_900..]);
        assert_eq!((r.out_chars, r.shown_chars), (18_891, 6_000));
        // code that is not Python
        let r = py("grep -n hi log.md").await;
        assert!(r.text.starts_with("  File \"/tmp/script.py\", line 1\n") && r.text.ends_with("\n[exit code: 1]") && r.text.contains("Error: "), "{}", r.text);
    }

    #[tokio::test]
    async fn twelve_calls_at_once() {
        // a limit of 3 s and calls of 2 s: the four that wait for a slot end 4 s after they were made, and none is
        // killed, because the wait is not part of a call's time
        let Some(sb) = sandbox(ToolKind::Shell, 3) else { return };
        let tmp = TestDir::new("sandbox-twelve");
        let log = log_file(&tmp);
        let cmds: Vec<String> = (0..12).map(|i| format!("echo call {i}; sleep 2; grep -c hello log.md; exit {i}")).collect();
        let t0 = Instant::now();
        let all = futures_util::future::join_all(cmds.iter().map(|c| sb.run("log_shell", Some(&log), c))).await;
        let took = t0.elapsed();
        for (i, r) in all.iter().enumerate() {
            assert_eq!((r.text.as_str(), r.exit, r.timed_out, &r.failure), (format!("call {i}\n1\n[exit code: {i}]").as_str(), i as i32, false, &None));
            assert!(r.ms >= 2_000 && r.ms < 3_000, "call {i}: {} ms", r.ms);
        }
        assert!(took >= Duration::from_secs(4), "at most {SANDBOXES} calls ran at once: {took:?}");
    }

    #[tokio::test]
    async fn a_sandbox_that_cannot_start_the_command_is_a_failure() {
        let Some(sb) = sandbox(ToolKind::Shell, 10) else { return };
        let tmp = TestDir::new("sandbox-failure");
        let missing = std::path::absolute(tmp.0.join("no-such-dir/log.md")).unwrap();
        let r = sb.run("log_shell", Some(&missing), "echo never").await;
        assert_eq!(r.text, format!("[the log_shell tool failed]\n[exit code: {}]", r.exit));
        assert!(r.exit != 0 && r.exit != 124, "{}", r.exit);
        assert_eq!((r.out_chars, r.shown_chars, r.timed_out, &r.warning), (0, 0, false, &None));
        // the reason names the path, and the text does not
        let reason = r.failure.expect("a reason");
        assert!(reason.contains("no-such-dir/log.md"), "{reason}");
        assert!(!r.text.contains("no-such-dir") && !r.text.contains("never"));
        // the name is the caller's, and the python kind fails the same way
        let Some(sb) = sandbox(ToolKind::Python, 10) else { return };
        let r = sb.run("log_python", Some(&missing), "print('never')").await;
        assert_eq!(r.text, format!("[the log_python tool failed]\n[exit code: {}]", r.exit));
        assert!(r.failure.is_some_and(|f| f.contains("no-such-dir/log.md")));
    }
}
