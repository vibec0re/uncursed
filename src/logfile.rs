//! log.md: every stored message of a session as plain text, in the order it was stored. Code writes the file as
//! messages are stored, and `rebuild_all` writes the same files again from the store. The model reads it with its
//! one tool (src/sandbox.rs), and nothing else does.
//!
//! A message is a header line that code writes, `## #<idx> <role> <YYYY-MM-DD HH:MM>` (the time the row was stored,
//! UTC), then the message as `canon::render` gives it. A line of the message that starts with `## #` gets one space
//! in front, so only headers start that way. One empty line stands between two messages. The file only grows and
//! holds every branch: after a rewind the positions repeat. Line numbers are the address of its text.
//!
//! In cursed mode (`uncursed --cursed`) the sessions of one API key share one log.md, the key's: `<dir>/<key>/log.md`,
//! with the name of the key (src/app.rs) as its directory. Every header there has a fifth part, the conversation of
//! the message: `## #<idx> <role> <YYYY-MM-DD HH:MM> <conv>`. Positions are counted per session, as in a session's
//! own log. A session without a key has a log of its own, `<dir>/<conv>/log.md`, with four parts a header.

use std::collections::BTreeMap;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::canon::{self, Render};
use crate::store::{Store, StoredMsg};

const FILE: &str = "log.md";

/// How every header line starts, and no other line of a log.
const HEADER: &str = "## #";

/// One message as it stands in a session's own log.md: the header line, then the body, every line ending in "\n".
pub fn entry(msg: &Value, idx: usize, role: &str, created_ms: u64) -> String {
    entry_of(msg, idx, role, created_ms, None)
}

/// `entry` in the log it goes to: `conv` is the conversation of the message, the fifth part of the header in the log
/// of a key, and None in a session's own log.
fn entry_of(msg: &Value, idx: usize, role: &str, created_ms: u64, conv: Option<&str>) -> String {
    // the header is one line of four parts with one space between them, whatever role the client sent; in the log
    // of a key the conversation is a fifth (a name that code made: a hash)
    let role: String = if role.is_empty() { "?".into() } else { role.chars().map(|c| if c.is_whitespace() || c.is_control() { '_' } else { c }).collect() };
    let mut out = format!("{HEADER}{idx} {role} {}", stamp(created_ms));
    if let Some(conv) = conv {
        out.push(' ');
        out.push_str(conv);
    }
    out.push('\n');
    let body = plain_breaks(&canon::render_body(msg, Render::STORED));
    // empty lines at the end go: a message without text is its header alone
    let body = body.trim_end_matches('\n');
    if !body.is_empty() {
        for line in body.split('\n') {
            // no body line starts like a header, so `grep '^## #'` finds the messages and nothing else. The space
            // goes in front of more than a full header line ("## #12 notes" gets it too): the short pattern is the
            // one a reader will type
            if line.starts_with(HEADER) {
                out.push(' ');
            }
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// The entry of a message as the store holds it (canonical JSON), in the log it goes to (`conv`: see `entry_of`). The
/// writer and the rebuild both call it: the writer goes through the stored form too, so that a rebuild from the
/// store gives the same bytes.
pub fn stored_entry(body: &str, idx: usize, role: &str, created_ms: u64, conv: Option<&str>) -> String {
    entry_of(&serde_json::from_str(body).unwrap_or(Value::Null), idx, role, created_ms, conv)
}

/// Every line break becomes "\n" and NUL becomes U+FFFD, as in the logs of the experiment (prep.mjs): "\r\n", a
/// lone "\r", VT, FF, FS, GS, RS, NEL, LS and PS. Every tool then counts the same lines.
fn plain_breaks(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                out.push('\n');
            }
            '\u{b}' | '\u{c}' | '\u{1c}' | '\u{1d}' | '\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}' => out.push('\n'),
            '\0' => out.push('\u{fffd}'),
            c => out.push(c),
        }
    }
    out
}

/// Milliseconds since the Unix epoch as "YYYY-MM-DD HH:MM", UTC.
fn stamp(ms: u64) -> String {
    let minutes = ms / 60_000;
    let (days, minute) = ((minutes / 1440) as i64, minutes % 1440);
    // days since 1970-01-01 to a date: Howard Hinnant's civil_from_days, years counted from March in eras of 400
    let z = days + 719_468;
    let (era, day_of_era) = (z / 146_097, z % 146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let m = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02} {:02}:{:02}", minute / 60, minute % 60)
}

/// `<dir>/<name>`, the directory of one log: `name` is the conv of a session with a log of its own, or the name of
/// a key (cursed mode). Both are hashes; a name that would lead out of `dir` is refused.
fn session_dir(dir: &str, name: &str) -> Result<PathBuf, String> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
        return Err(format!("conversation key {name:?} cannot name a directory"));
    }
    Ok(Path::new(dir).join(name))
}

/// Where a log.md is, whether or not the file is there yet: a session's own (`name` is its conv) or a key's (the
/// key's name). The one place that names it: the writer, the rebuild and the model's tool all go through here. A
/// name that cannot name a directory has no path.
pub fn log_path(dir: &str, name: &str) -> Result<PathBuf, String> {
    Ok(session_dir(dir, name)?.join(FILE))
}

/// Logs hold prompts: mode 0700 for every directory made here.
fn make_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir)
}

/// The end of a log.md: how many lines and bytes it holds.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct End {
    lines: u64,
    bytes: u64,
}

/// Writes one message at the end of a log: after one empty line, unless the log is empty. So the file ends with
/// the "\n" of its last body line and has no empty last line. Returns the line of the message's header, from 1.
fn push(out: &mut impl Write, end: &mut End, entry: &str) -> io::Result<u64> {
    let gap = if end.bytes > 0 { "\n" } else { "" };
    // one write: a gap whose message then failed would leave two empty lines before the next one
    out.write_all([gap, entry].concat().as_bytes())?;
    let header = end.lines + gap.len() as u64 + 1;
    end.lines += (gap.len() + entry.bytes().filter(|&b| b == b'\n').count()) as u64;
    end.bytes += (gap.len() + entry.len()) as u64;
    Ok(header)
}

/// The end of an open log.md. `known` is what our last write left, and it stands while the file still has that
/// size. Otherwise the file is read once: the first time this process opens it, or after someone else wrote it.
fn end_of(file: &mut File, known: Option<End>) -> io::Result<End> {
    let bytes = file.metadata()?.len();
    if let Some(end) = known.filter(|k| k.bytes == bytes) {
        return Ok(end);
    }
    let mut end = End::default();
    let mut last = b'\n';
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        end.lines += buf[..n].iter().filter(|&&b| b == b'\n').count() as u64;
        end.bytes += n as u64;
        last = buf[n - 1];
    }
    // a write that was cut off (the process died in it) left a line without its end: end it, so that the next header
    // starts a line
    if last != b'\n' {
        file.write_all(b"\n")?;
        end.lines += 1;
        end.bytes += 1;
    }
    Ok(end)
}

/// What this process remembers of one log.md between two appends.
#[derive(Default)]
pub struct Tail {
    /// None: not opened yet in this process, or the last write failed.
    end: Option<End>,
}

impl Tail {
    /// Appends messages (each the text of `entry`) to `<dir>/<name>/log.md`, in the order given. `lines` gets the line
    /// of each header that was written. An error stops the append: the messages after it are not written.
    pub fn append(&mut self, dir: &str, name: &str, entries: impl Iterator<Item = String>, lines: &mut Vec<u64>) -> Result<(), String> {
        // forgotten until the append is through: after a write that failed the file is counted again
        let known = self.end.take();
        let (dir, path) = (session_dir(dir, name)?, log_path(dir, name)?);
        let write = || -> io::Result<End> {
            make_dir(&dir)?;
            let mut file = OpenOptions::new().read(true).append(true).create(true).mode(0o600).open(&path)?;
            let mut end = end_of(&mut file, known)?;
            for entry in entries {
                lines.push(push(&mut file, &mut end, &entry)?);
            }
            Ok(end)
        };
        self.end = Some(write().map_err(|e| format!("{}: {e}", path.display()))?);
        Ok(())
    }
}

/// Writes a log.md again from the store: the rows of its messages in the order they were stored, into a temporary
/// file in the same directory that then takes the place of log.md, and the line of every header into the store.
/// `name` is the log's directory: the conv of a session with a log of its own, or with `keyed` the name of a key,
/// whose log holds the rows of all the key's sessions (by row id, so in the order they were appended) under headers
/// with the conversation as a fifth part. Returns (messages, lines).
///
/// The frozen warm blocks of the sessions in the file go: each names a line of the log (view::render_warm), and the
/// lines may move (a message whose append had failed is in the new file). The next use of a state renders its block
/// again, with the lines that hold then. They go before the new file takes the old one's place: a block that is
/// rendered again against the old file names lines that hold, and one that outlived the old file would not.
fn rebuild(store: &Store, dir: &str, name: &str, keyed: bool) -> Result<(usize, u64), String> {
    let (dir, path) = (session_dir(dir, name)?, log_path(dir, name)?);
    let tmp = dir.join(".log.md.tmp");
    let err = |e: io::Error| format!("{}: {e}", tmp.display());
    make_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut out = BufWriter::new(OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp).map_err(err)?);
    let mut end = End::default();
    // the lines of the headers, by session: the log of a key holds several
    let (mut lines, mut messages) = (BTreeMap::<String, Vec<(String, u64)>>::new(), 0);
    let write = |m: StoredMsg| {
        let line = push(&mut out, &mut end, &stored_entry(&m.body, m.idx, &m.role, m.created_ms, keyed.then_some(m.conv.as_str()))).map_err(err)?;
        lines.entry(m.conv).or_default().push((m.hash, line));
        messages += 1;
        Ok(())
    };
    let each = if keyed { store.each_message_of_key(name, write) } else { store.each_message(name, write) };
    let written = each
        .and_then(|()| out.flush().map_err(err))
        .and_then(|()| lines.keys().try_for_each(|conv| store.clear_warm(conv)))
        .and_then(|()| std::fs::rename(&tmp, &path).map_err(|e| format!("{}: {e}", path.display())));
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    for (conv, lines) in &lines {
        store.set_log_lines(conv, lines)?;
    }
    Ok((messages, end.lines))
}

/// `uncursed rebuild-logs`: every log of the store, a session's own and a key's. `report` gets (the log's directory
/// name: the conv or the key, messages, lines) as each one is done.
pub fn rebuild_all(store: &Store, dir: &str, mut report: impl FnMut(&str, usize, u64)) -> Result<(), String> {
    for (name, keyed) in store.message_logs()? {
        let (messages, lines) = rebuild(store, dir, &name, keyed)?;
        report(&name, messages, lines);
    }
    Ok(())
}

/// A directory for one test under target/tmp, removed again when the test ends.
#[cfg(test)]
pub(crate) struct TestDir(pub PathBuf);

#[cfg(test)]
impl TestDir {
    pub fn new(name: &str) -> TestDir {
        // a relative path: cargo runs tests in the package directory
        let dir = Path::new("target/tmp").join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a test directory under target/tmp");
        TestDir(dir)
    }

    /// The log directory of the test: not made yet.
    pub fn logs(&self) -> String {
        self.0.join("logs").to_str().expect("utf-8 path").to_string()
    }
}

#[cfg(test)]
impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    /// 2026-12-12 09:05:59 UTC
    const T: u64 = 1_797_066_359_000;
    const H: &str = "2026-12-12 09:05";

    fn text(s: &str) -> Value {
        json!({"role": "user", "content": s})
    }

    #[test]
    fn header_and_time() {
        assert_eq!(entry(&text("hello\nworld"), 7, "user", T), format!("## #7 user {H}\nhello\nworld\n"));
        // UTC, cut to the minute
        assert_eq!(stamp(0), "1970-01-01 00:00");
        assert_eq!(stamp(59_999), "1970-01-01 00:00");
        assert_eq!(stamp(946_684_799_000), "1999-12-31 23:59");
        assert_eq!(stamp(951_868_740_000), "2000-02-29 23:59");
        assert_eq!(stamp(1_709_164_800_000), "2024-02-29 00:00");
        assert_eq!(stamp(1_735_689_600_000), "2025-01-01 00:00");
        assert_eq!(stamp(4_107_542_400_000), "2100-03-01 00:00", "2100 has no 29 February");
        // the header stays one line of four parts, whatever the role is
        assert_eq!(entry(&text("x"), 0, "", T), format!("## #0 ? {H}\nx\n"));
        assert_eq!(entry(&text("x"), 0, "a b\nc", T), format!("## #0 a_b_c {H}\nx\n"));
    }

    /// In the log of a key a header has the message's conversation as its fifth part. A session's own log keeps four.
    #[test]
    fn the_header_in_the_log_of_a_key() {
        assert_eq!(entry_of(&text("hello"), 3, "user", T, Some("h0123456789abcdef")), format!("## #3 user {H} h0123456789abcdef\nhello\n"));
        let stored = r#"{"role":"user","content":[{"type":"text","text":"hello"}]}"#;
        assert_eq!(stored_entry(stored, 3, "user", T, Some("hc")), format!("## #3 user {H} hc\nhello\n"));
        assert_eq!(stored_entry(stored, 3, "user", T, None), entry(&text("hello"), 3, "user", T));
        // the role stays one part, and a line of the body that starts like a header still gets its space
        assert_eq!(entry_of(&text("## #4 user"), 3, "a b", T, Some("hc")), format!("## #3 a_b {H} hc\n ## #4 user\n"));
    }

    #[test]
    fn one_empty_line_between_messages_and_none_at_the_end() {
        let entries = [entry(&text("one\ntwo"), 0, "user", T), entry(&json!({"role": "assistant", "content": []}), 1, "assistant", T), entry(&text("three"), 2, "user", T)];
        let (mut out, mut end) = (Vec::new(), End::default());
        let lines: Vec<u64> = entries.iter().map(|e| push(&mut out, &mut end, e).unwrap()).collect();
        let log = String::from_utf8(out).unwrap();
        assert_eq!(log, format!("## #0 user {H}\none\ntwo\n\n## #1 assistant {H}\n\n## #2 user {H}\nthree\n"));
        assert_eq!(lines, vec![1, 5, 7]);
        assert_eq!(end, End { lines: 8, bytes: log.len() as u64 });
    }

    #[test]
    fn line_breaks_and_nul_are_rewritten() {
        // the breaks of the experiment (prep.mjs:41), as escapes: this file holds no such character
        let m = text("a\r\nb\rc\u{b}d\u{c}e\u{1c}f\u{1d}g\u{1e}h\u{85}i\u{2028}j\u{2029}k\0l\r\n\r");
        assert_eq!(entry(&m, 3, "user", T), format!("## #3 user {H}\na\nb\nc\nd\ne\nf\ng\nh\ni\nj\nk\u{fffd}l\n"));
        // empty lines inside a body stay, the ones at its end go
        assert_eq!(entry(&text("\na\n\n\nb\n\n\n"), 3, "user", T), format!("## #3 user {H}\n\na\n\n\nb\n"));
    }

    #[test]
    fn a_body_line_that_starts_like_a_header_gets_a_space() {
        let like = format!("## #4 user {H}");
        // no full header lines, but they start like one
        let starts = [format!("## #4 user {H} "), format!("## #x user {H}"), "## #4 user 2026-12-12".to_string(), "## #12 notes".to_string(), "## #".to_string()];
        let spaced = format!(" {like}");
        let other = ["## Heading", "##  #4 user", "### #4 user", "# #4 user", "x ## #4 user", "##", spaced.as_str()];
        let log = entry(&text(&format!("{like}\n{}\n{}\n{like}", starts.join("\n"), other.join("\n"))), 4, "user", T);
        assert_eq!(log, format!("{like}\n {like}\n {}\n{}\n {like}\n", starts.join("\n "), other.join("\n")));
        assert_eq!(log.lines().filter(|l| l.starts_with("## #")).count(), 1, "the header and no other line");
        // a tool result is text too
        let m = json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t", "content": format!("cat log.md\n{like}")}]});
        assert_eq!(entry(&m, 5, "user", T), format!("## #5 user {H}\n← result: cat log.md\n {like}\n"));
    }

    #[test]
    fn tool_call_tool_result_thinking_image() {
        let m = json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "hmm\nlet me look", "signature": "s"},
            {"type": "text", "text": "Looking."},
            {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls -la", "timeout": 5}}]});
        assert_eq!(entry(&m, 1, "assistant", T), format!("## #1 assistant {H}\n[thinking] hmm\nlet me look\nLooking.\n→ Bash: {{\"command\":\"ls -la\",\"timeout\":5}}\n"));
        let m = json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t1", "content": "a.txt\nb.txt\n"},
            {"type": "tool_result", "tool_use_id": "t2", "is_error": true, "content": [{"type": "text", "text": "no such file"}, {"type": "image", "source": {}}]},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}},
            {"type": "text", "text": "and now?"}]});
        assert_eq!(entry(&m, 2, "user", T), format!("## #2 user {H}\n← result: a.txt\nb.txt\n\n← result (error): no such file\n[image]\n[image]\nand now?\n"));
    }

    #[test]
    fn a_message_without_text_is_its_header_alone() {
        for m in [json!({"role": "assistant", "content": []}), json!({"role": "assistant", "content": " \n"}), json!({"role": "assistant"}), Value::Null] {
            assert_eq!(entry(&m, 9, "assistant", T), format!("## #9 assistant {H}\n"));
        }
        assert_eq!(stored_entry("not json", 9, "assistant", T, None), format!("## #9 assistant {H}\n"));
    }

    #[test]
    fn the_writer_counts_the_file_when_it_does_not_know_its_end() {
        let tmp = TestDir::new("logfile-tail");
        let dir = tmp.logs();
        let path = Path::new(&dir).join("c1").join(FILE);
        let e = |i: usize| entry(&text(&format!("message {i}\nits second line")), i, "user", T);
        let (mut tail, mut lines) = (Tail::default(), Vec::new());
        tail.append(&dir, "c1", [e(0), e(1)].into_iter(), &mut lines).unwrap();
        tail.append(&dir, "c1", [e(2)].into_iter(), &mut lines).unwrap();
        // another process (after a restart): the count comes from the file
        Tail::default().append(&dir, "c1", [e(3)].into_iter(), &mut lines).unwrap();
        assert_eq!(lines, vec![1, 5, 9, 13]);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), [e(0), e(1), e(2), e(3)].join("\n"));
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(Path::new(&dir)), mode(path.parent().unwrap()), mode(&path)), (0o700, 0o700, 0o600));

        // someone else wrote the file since our last write (it has another size): counted again
        tail.append(&dir, "c1", [e(4)].into_iter(), &mut lines).unwrap();
        assert_eq!(lines[4], 17);

        // a write that was cut off: the open line is ended before the next message
        std::fs::write(&path, format!("## #0 user {H}\nhalf a li")).unwrap();
        tail.append(&dir, "c1", [e(1)].into_iter(), &mut lines).unwrap();
        assert_eq!(lines[5], 4);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), format!("## #0 user {H}\nhalf a li\n\n{}", e(1)));

        // the path that the tool gets is the file the writer wrote
        assert_eq!(log_path(&dir, "c1").unwrap(), path);
        assert_eq!(log_path(&dir, "not-seen-yet").unwrap(), Path::new(&dir).join("not-seen-yet").join(FILE), "a path, whether or not the file is there");

        // a key that is no directory name is refused, and nothing is made
        for conv in ["", "..", "a/b"] {
            assert!(Tail::default().append(&dir, conv, [e(0)].into_iter(), &mut lines).is_err());
            assert_eq!(log_path(&dir, conv).unwrap_err(), format!("conversation key {conv:?} cannot name a directory"));
        }
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        assert_eq!(lines.len(), 6);
    }
}
