//! SQLite: every message the client ever sent (content-addressed by prefix hash, so rewinds and branches simply
//! coexist), every compacted state, the hidden rounds of the model's tool, and one row per conversation.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};

use crate::log;
use crate::plan::{Kind, StateInfo};
use crate::view::Expansion;

pub struct Store {
    conn: Mutex<Connection>,
}

const SCHEMA: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    conv TEXT NOT NULL,
    hash TEXT NOT NULL,          -- prefix hash including this message
    idx INTEGER NOT NULL,
    role TEXT NOT NULL,
    tokens INTEGER NOT NULL,
    body TEXT NOT NULL,          -- canonical JSON
    created_ms INTEGER NOT NULL,
    log_line INTEGER,            -- line of the message's header in its log.md (the session's, or its key's), from 1; NULL: not appended
    UNIQUE (conv, hash)
);
CREATE TABLE IF NOT EXISTS states (
    id INTEGER PRIMARY KEY,
    conv TEXT NOT NULL,
    kind TEXT NOT NULL,          -- P (update) | I (rebuild)
    base INTEGER,
    cut INTEGER NOT NULL,        -- covers messages[0..cut]
    cut_hash TEXT NOT NULL,
    p_since_rebuild INTEGER NOT NULL,
    state TEXT NOT NULL,         -- JSON
    tokens INTEGER NOT NULL,
    backend TEXT,
    job_ms INTEGER NOT NULL,
    created_ms INTEGER NOT NULL,
    warm TEXT,                   -- rendered warm block, frozen at first use (keeps the backend prefix stable)
    warm_tokens INTEGER
);
CREATE INDEX IF NOT EXISTS states_conv ON states (conv, cut);
CREATE TABLE IF NOT EXISTS expansions (
    conv TEXT NOT NULL,
    at TEXT NOT NULL,            -- the turn's place: the prefix hash of the messages before the reply (messages.hash of the last one)
    fp TEXT NOT NULL,            -- fingerprint of the assistant message as the client sends it back
    thor TEXT NOT NULL,          -- what the backend saw in the reply's place: the hidden rounds, then the last reply
    extras TEXT NOT NULL,        -- results of our tool that ride with the client's next message
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (conv, at, fp)
);
CREATE TABLE IF NOT EXISTS convs (
    conv TEXT PRIMARY KEY,
    in_use INTEGER,
    last_backend TEXT,
    requests INTEGER NOT NULL DEFAULT 0,
    tool_calls INTEGER NOT NULL DEFAULT 0,   -- calls of the model's tool
    swaps INTEGER NOT NULL DEFAULT 0,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    key TEXT                     -- cursed mode: the name of the session's API key, whose log.md it shares; NULL: a log of its own. Set once
);
"#;

pub struct MsgRow {
    pub hash: String,
    pub idx: usize,
    pub role: String,
    pub tokens: usize,
    pub body: String,
}

/// A message as it is stored, for writing log.md again.
pub struct StoredMsg {
    /// The session of the message: the log of a key holds several.
    pub conv: String,
    pub hash: String,
    pub idx: usize,
    pub role: String,
    /// canonical JSON
    pub body: String,
    pub created_ms: u64,
}

#[derive(Debug, Clone)]
pub struct StateRow {
    pub id: i64,
    pub conv: String,
    pub kind: Kind,
    pub base: Option<i64>,
    pub cut: usize,
    pub cut_hash: String,
    pub p_since_rebuild: u32,
    pub state: String,
    pub tokens: usize,
    pub backend: Option<String>,
    pub job_ms: u64,
    pub created_ms: u64,
    pub warm: Option<String>,
    pub warm_tokens: Option<usize>,
}

impl StateRow {
    pub fn info(&self) -> StateInfo {
        StateInfo {
            id: self.id,
            kind: self.kind,
            cut: self.cut,
            cut_hash: self.cut_hash.clone(),
            p_since_rebuild: self.p_since_rebuild,
            tokens: self.tokens,
            warm_tokens: self.warm_tokens,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ConvRow {
    pub conv: String,
    pub in_use: Option<i64>,
    pub last_backend: Option<String>,
    pub requests: u64,
    /// Calls of the model's tool.
    pub tool_calls: u64,
    pub swaps: u64,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    /// Cursed mode: the name of the session's API key. Its messages are in that key's log.md, which every session of
    /// the key shares. None: the session has a log of its own. Stored with the row's first write and never changed.
    pub key: Option<String>,
}

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

fn json_vec<T: serde::de::DeserializeOwned>(s: &str) -> Vec<T> {
    serde_json::from_str(s).unwrap_or_default()
}

const STATE_COLS: &str = "id, conv, kind, base, cut, cut_hash, p_since_rebuild, state, tokens, backend, job_ms, created_ms, warm, warm_tokens";

fn state_row(r: &rusqlite::Row) -> rusqlite::Result<StateRow> {
    Ok(StateRow {
        id: r.get(0)?,
        conv: r.get(1)?,
        kind: Kind::parse(&r.get::<_, String>(2)?),
        base: r.get(3)?,
        cut: r.get::<_, i64>(4)? as usize,
        cut_hash: r.get(5)?,
        p_since_rebuild: r.get::<_, i64>(6)? as u32,
        state: r.get(7)?,
        tokens: r.get::<_, i64>(8)? as usize,
        backend: r.get(9)?,
        job_ms: r.get::<_, i64>(10)? as u64,
        created_ms: r.get::<_, i64>(11)? as u64,
        warm: r.get(12)?,
        warm_tokens: r.get::<_, Option<i64>>(13)?.map(|t| t as usize),
    })
}

/// The `file:` URI that opens a store file as SQLite's `immutable`: the one file is read, and nothing is locked or
/// made next to it. Every byte of the path but letters and digits is written as %HH, so that nothing in a path is
/// read as a part of the URI.
fn immutable_uri(path: &Path) -> String {
    use std::os::unix::ffi::OsStrExt;
    let mut uri = String::from("file:");
    for &b in path.as_os_str().as_bytes() {
        if b.is_ascii_alphanumeric() {
            uri.push(b as char);
        } else {
            uri.push_str(&format!("%{b:02X}"));
        }
    }
    uri.push_str("?immutable=1");
    uri
}

impl Store {
    /// Opens the store file, or makes it. `path` is a file name, also when it starts with "file:". A file that is
    /// there is looked at first: one that holds a table of the removed design is refused, and neither it nor its
    /// -wal file is written (the -shm file can be: see the look). A file with a second name is refused before that.
    /// A store whose expansions table is the one of an earlier build loses the rows of that table, and the journal
    /// says how many (`drop_unplaced_expansions`). A store whose convs table has no column `key` gets it
    /// (`add_key_column`).
    pub fn open(path: &Path) -> Result<Store, String> {
        let there = path.exists();
        if !there {
            if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir).map_err(|err| format!("{}: {err}", dir.display()))?;
            }
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).open(path).map_err(|err| format!("{}: {err}", path.display()))?;
        }
        // One name for the look and for the open, so that both go to the same file: the file itself, not a link to
        // it, and from the root. SQLite keeps the -wal file beside the file, under the file's name. And SQLite reads
        // a name that starts with "file:" as a URI, which can name another file: a name from the root never does.
        let file = std::fs::canonicalize(path).map_err(|err| format!("{}: {err}", path.display()))?;
        // A file with a second name (a hard link) is opened by neither. Its -wal is beside one name only, and nothing
        // leads from one name to the other: the look would miss the tables of a young store, and the open would
        // start a second -wal for the one file.
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(&file).map_err(|err| format!("{}: {err}", file.display()))?;
        let names = meta.nlink();
        // of a file only: a directory has more than one name on most file systems. It is no store, and SQLite says so
        if meta.is_file() && names > 1 {
            return Err(format!("it has {names} names (hard links): SQLite keeps the -wal file beside one name only, so the store cannot be read whole by this one, and it is not opened"));
        }
        if there {
            Store::refuse_removed_design(&file)?;
        }
        let conn = Connection::open(&file).map_err(e)?;
        Store::init(conn)
    }

    /// The archive entries, the facts archive, the digest and the full-text index are not in this build. The
    /// store of localmaxxing has their tables, and so has the store of every build of uncursed before their
    /// removal. Opening writes this build's schema, and that must not get into such a store: it is another
    /// proxy's, or it holds what this build would neither read nor keep up. `file` is the name that `open` resolved.
    fn refuse_removed_design(file: &Path) -> Result<(), String> {
        // First the one file, as `immutable`: nothing is locked, and nothing is written or made next to it. A store
        // that was checkpointed once has its tables in this file, and so has every store that ran for a while
        // (localmaxxing's live one). Such a store is refused here with no file touched, also while it is open
        // elsewhere.
        Store::no_removed_table(Connection::open_with_flags(immutable_uri(file), OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI))?;
        // With a -wal file the store is open elsewhere or was not closed, and its newest pages are in the -wal: a
        // young store can have its tables there only. A plain read-only open reads them. It writes neither the store
        // file nor the -wal, but for that moment it is one more reader of the store: SQLite writes the reader's
        // place into the -shm file beside the store, and makes that file when it is missing. Without a -wal file
        // there is no second look: the one file is all of the store, and a plain open would make a -wal and a -shm.
        let mut wal = file.as_os_str().to_os_string();
        wal.push("-wal");
        if Path::new(&wal).exists() {
            Store::no_removed_table(Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_ONLY))?;
        }
        Ok(())
    }

    /// Err when the store behind a look holds a table of the removed design, or cannot be read.
    fn no_removed_table(look: rusqlite::Result<Connection>) -> Result<(), String> {
        let conn = look.map_err(e)?;
        let removed = "SELECT name FROM sqlite_master WHERE type = 'table' AND lower(name) IN ('episodes', 'facts', 'digest', 'messages_fts') LIMIT 1";
        match conn.query_row(removed, [], |r| r.get::<_, String>(0)).optional().map_err(e)? {
            Some(table) => Err(format!("it has the table {table}: this store was written by localmaxxing or by an older build of uncursed, and it is not opened")),
            None => Ok(()),
        }
    }

    pub fn memory() -> Result<Store, String> {
        Store::init(Connection::open_in_memory().map_err(e)?)
    }

    fn init(mut conn: Connection) -> Result<Store, String> {
        conn.busy_timeout(std::time::Duration::from_secs(10)).map_err(e)?;
        if let Some(rows) = Store::drop_unplaced_expansions(&mut conn)? {
            log(json!({"event": "expansions_dropped", "rows": rows}));
        }
        conn.execute_batch(SCHEMA).map_err(e)?;
        Store::add_key_column(&conn)?;
        Ok(Store { conn: Mutex::new(conn) })
    }

    /// A convs table without the column `key` was written by a build before cursed mode. Its sessions have logs of
    /// their own, and keep them: the column is added, NULL in every row. Nothing else of the store changes.
    fn add_key_column(conn: &Connection) -> Result<(), String> {
        let has = conn.query_row("SELECT EXISTS (SELECT 1 FROM pragma_table_info('convs') WHERE name = 'key')", [], |r| r.get::<_, bool>(0)).map_err(e)?;
        if !has {
            conn.execute_batch("ALTER TABLE convs ADD COLUMN key TEXT").map_err(e)?;
        }
        Ok(())
    }

    /// An expansions table without the column `at` was written by a build that kept a turn's hidden rounds under
    /// what the client saw of the turn alone. Its rows do not say where in the conversation their turns were, so
    /// they cannot be placed: the table is dropped, and the schema makes it anew. The turns of those rows are sent
    /// as the client has them, like any turn without a record. Nothing else of the store is touched. Returns the
    /// number of rows that were dropped; None for a store that has no such table.
    fn drop_unplaced_expansions(conn: &mut Connection) -> Result<Option<u64>, String> {
        // the count and the drop are one step. The look before them takes no write lock: a store of this build is
        // only read here
        let tx = conn.transaction().map_err(e)?;
        let columns: Vec<String> = {
            let mut st = tx.prepare("SELECT name FROM pragma_table_info('expansions')").map_err(e)?;
            let rows = st.query_map([], |r| r.get::<_, String>(0)).map_err(e)?;
            rows.collect::<Result<_, _>>().map_err(e)?
        };
        // no column at all: the table is not there (a new store)
        if columns.is_empty() || columns.iter().any(|c| c == "at") {
            return Ok(None);
        }
        let rows = tx.query_row("SELECT count(*) FROM expansions", [], |r| r.get::<_, i64>(0)).map_err(e)? as u64;
        tx.execute_batch("DROP TABLE expansions").map_err(e)?;
        tx.commit().map_err(e)?;
        Ok(Some(rows))
    }

    fn c(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn known_hashes(&self, conv: &str) -> Result<HashSet<String>, String> {
        let c = self.c();
        let mut st = c.prepare_cached("SELECT hash FROM messages WHERE conv = ?1").map_err(e)?;
        let rows = st.query_map(params![conv], |r| r.get::<_, String>(0)).map_err(e)?;
        rows.collect::<Result<_, _>>().map_err(e)
    }

    /// Stores the rows that are not there yet (by conv and hash). Returns the positions in `rows` of the ones it
    /// stored, in order: only those go into log.md.
    pub fn insert_messages(&self, conv: &str, rows: &[MsgRow], now: u64) -> Result<Vec<usize>, String> {
        let mut c = self.c();
        let tx = c.transaction().map_err(e)?;
        let mut inserted = Vec::new();
        {
            let mut st = tx
                .prepare_cached("INSERT OR IGNORE INTO messages (conv, hash, idx, role, tokens, body, created_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)")
                .map_err(e)?;
            for (i, r) in rows.iter().enumerate() {
                if st.execute(params![conv, r.hash, r.idx as i64, r.role, r.tokens as i64, r.body, now as i64]).map_err(e)? > 0 {
                    inserted.push(i);
                }
            }
        }
        tx.commit().map_err(e)?;
        Ok(inserted)
    }

    /// Where messages stand in the session's log.md: (hash, line of the header, from 1).
    pub fn set_log_lines(&self, conv: &str, lines: &[(String, u64)]) -> Result<(), String> {
        let mut c = self.c();
        let tx = c.transaction().map_err(e)?;
        {
            let mut st = tx.prepare_cached("UPDATE messages SET log_line = ?3 WHERE conv = ?1 AND hash = ?2").map_err(e)?;
            for (hash, line) in lines {
                st.execute(params![conv, hash, *line as i64]).map_err(e)?;
            }
        }
        tx.commit().map_err(e)
    }

    /// The line of a message's header in the session's log.md. None: no such message, or it was not appended.
    pub fn log_line(&self, conv: &str, hash: &str) -> Result<Option<u64>, String> {
        let c = self.c();
        let line = c.query_row("SELECT log_line FROM messages WHERE conv = ?1 AND hash = ?2", params![conv, hash], |r| r.get::<_, Option<i64>>(0)).optional().map_err(e)?;
        Ok(line.flatten().map(|l| l as u64))
    }

    /// The line of the first header that was appended to the session's log.md after a message: where the entry
    /// that follows it starts. `hash` names the message. Rows are appended in the order they were stored, so this
    /// is the smallest line among the rows stored after it. None: nothing was appended after it, or there is no such
    /// message.
    pub fn log_line_after(&self, conv: &str, hash: &str) -> Result<Option<u64>, String> {
        let c = self.c();
        let line = c
            .query_row("SELECT MIN(log_line) FROM messages WHERE conv = ?1 AND id > (SELECT id FROM messages WHERE conv = ?1 AND hash = ?2)", params![conv, hash], |r| r.get::<_, Option<i64>>(0))
            .map_err(e)?;
        Ok(line.map(|l| l as u64))
    }

    /// Every log.md that holds messages, the one whose first message was stored first comes first: the name of its
    /// directory, and whether it is the log of a key. The log of a key (cursed mode) holds every session whose row
    /// names that key; a session without one has a log of its own, named by its conv. A session with messages and
    /// no row yet has a log of its own too.
    pub fn message_logs(&self) -> Result<Vec<(String, bool)>, String> {
        let c = self.c();
        let mut st = c
            .prepare("SELECT coalesce(s.key, m.conv), s.key IS NOT NULL FROM messages m LEFT JOIN convs s ON s.conv = m.conv GROUP BY 1, 2 ORDER BY min(m.id)")
            .map_err(e)?;
        let rows = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))).map_err(e)?;
        rows.collect::<Result<_, _>>().map_err(e)
    }

    /// A session's messages in the order they were stored (by rowid, every branch), handed to `f` one at a time: a
    /// session can be bigger than memory should hold. `f` must not call the store (its lock is held).
    pub fn each_message(&self, conv: &str, f: impl FnMut(StoredMsg) -> Result<(), String>) -> Result<(), String> {
        self.each_message_where("SELECT id FROM messages WHERE conv = ?1 ORDER BY id", conv, f)
    }

    /// The messages of every session of a key (cursed mode), in the order they were stored: the order of the key's
    /// log.md. As `each_message`.
    pub fn each_message_of_key(&self, key: &str, f: impl FnMut(StoredMsg) -> Result<(), String>) -> Result<(), String> {
        self.each_message_where("SELECT m.id FROM messages m JOIN convs s ON s.conv = m.conv WHERE s.key = ?1 ORDER BY m.id", key, f)
    }

    /// The messages whose ids the query `select_ids` gives (with one parameter), in its order.
    fn each_message_where(&self, select_ids: &str, param: &str, mut f: impl FnMut(StoredMsg) -> Result<(), String>) -> Result<(), String> {
        let c = self.c();
        // the ids first: sorting them is cheap, sorting the rows would copy every body
        let ids: Vec<i64> = {
            let mut st = c.prepare_cached(select_ids).map_err(e)?;
            let rows = st.query_map(params![param], |r| r.get::<_, i64>(0)).map_err(e)?;
            rows.collect::<Result<_, _>>().map_err(e)?
        };
        let mut st = c.prepare_cached("SELECT conv, hash, idx, role, body, created_ms FROM messages WHERE id = ?1").map_err(e)?;
        for id in ids {
            let row = st
                .query_row(params![id], |r| {
                    Ok(StoredMsg { conv: r.get(0)?, hash: r.get(1)?, idx: r.get::<_, i64>(2)? as usize, role: r.get(3)?, body: r.get(4)?, created_ms: r.get::<_, i64>(5)? as u64 })
                })
                .map_err(e)?;
            f(row)?;
        }
        Ok(())
    }

    pub fn states(&self, conv: &str) -> Result<Vec<StateRow>, String> {
        let c = self.c();
        let mut st = c.prepare_cached(&format!("SELECT {STATE_COLS} FROM states WHERE conv = ?1 ORDER BY id")).map_err(e)?;
        let rows = st.query_map(params![conv], state_row).map_err(e)?;
        rows.collect::<Result<_, _>>().map_err(e)
    }

    /// What decisions need, without the state text and warm block (cheap on every request).
    pub fn state_infos(&self, conv: &str) -> Result<Vec<StateInfo>, String> {
        let c = self.c();
        let mut st = c.prepare_cached("SELECT id, kind, cut, cut_hash, p_since_rebuild, tokens, warm_tokens FROM states WHERE conv = ?1 ORDER BY id").map_err(e)?;
        let rows = st
            .query_map(params![conv], |r| {
                Ok(StateInfo {
                    id: r.get(0)?,
                    kind: Kind::parse(&r.get::<_, String>(1)?),
                    cut: r.get::<_, i64>(2)? as usize,
                    cut_hash: r.get(3)?,
                    p_since_rebuild: r.get::<_, i64>(4)? as u32,
                    tokens: r.get::<_, i64>(5)? as usize,
                    warm_tokens: r.get::<_, Option<i64>>(6)?.map(|t| t as usize),
                })
            })
            .map_err(e)?;
        rows.collect::<Result<_, _>>().map_err(e)
    }

    pub fn state(&self, id: i64) -> Result<Option<StateRow>, String> {
        let c = self.c();
        c.query_row(&format!("SELECT {STATE_COLS} FROM states WHERE id = ?1"), params![id], state_row).optional().map_err(e)
    }

    pub fn insert_state(&self, s: &StateRow) -> Result<i64, String> {
        let c = self.c();
        c.execute(
            "INSERT INTO states (conv, kind, base, cut, cut_hash, p_since_rebuild, state, tokens, backend, job_ms, created_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                s.conv,
                s.kind.as_str(),
                s.base,
                s.cut as i64,
                s.cut_hash,
                s.p_since_rebuild as i64,
                s.state,
                s.tokens as i64,
                s.backend,
                s.job_ms as i64,
                s.created_ms as i64
            ],
        )
        .map_err(e)?;
        Ok(c.last_insert_rowid())
    }

    pub fn set_warm(&self, id: i64, warm: &str, tokens: usize) -> Result<(), String> {
        self.c().execute("UPDATE states SET warm = ?2, warm_tokens = ?3 WHERE id = ?1", params![id, warm, tokens as i64]).map_err(e)?;
        Ok(())
    }

    /// Forgets the frozen warm blocks of a session: each state's block is rendered again at its next use. For
    /// `uncursed rebuild-logs`: a block names a line of log.md, and a rebuild can move the lines.
    pub fn clear_warm(&self, conv: &str) -> Result<(), String> {
        self.c().execute("UPDATE states SET warm = NULL, warm_tokens = NULL WHERE conv = ?1", params![conv]).map_err(e)?;
        Ok(())
    }

    /// Keeps what the backend saw for one turn, under the turn's place and what the client saw of it: `at` is the
    /// hash of the messages before the reply, `fp` the fingerprint of the reply as the client sends it back. A
    /// record that is there under the same key is replaced.
    pub fn put_expansion(&self, conv: &str, at: &str, fp: &str, x: &Expansion, now: u64) -> Result<(), String> {
        self.c()
            .execute(
                "INSERT OR REPLACE INTO expansions (conv, at, fp, thor, extras, created_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![conv, at, fp, Value::Array(x.thor.clone()).to_string(), Value::Array(x.extras.clone()).to_string(), now as i64],
            )
            .map_err(e)?;
        Ok(())
    }

    /// The record of the reply that follows the messages `at` names and looks like `fp` to the client, if there is one.
    pub fn get_expansion(&self, conv: &str, at: &str, fp: &str) -> Result<Option<Expansion>, String> {
        let c = self.c();
        let row = c
            .query_row("SELECT thor, extras FROM expansions WHERE conv = ?1 AND at = ?2 AND fp = ?3", params![conv, at, fp], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .optional()
            .map_err(e)?;
        Ok(row.map(|(t, x)| Expansion { thor: json_vec(&t), extras: json_vec(&x) }))
    }

    pub fn has_expansions(&self, conv: &str) -> Result<bool, String> {
        let c = self.c();
        c.query_row("SELECT EXISTS (SELECT 1 FROM expansions WHERE conv = ?1)", params![conv], |r| r.get::<_, bool>(0)).map_err(e)
    }

    pub fn conv(&self, conv: &str) -> Result<Option<ConvRow>, String> {
        let c = self.c();
        c.query_row(
            "SELECT conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms, key FROM convs WHERE conv = ?1",
            params![conv],
            conv_row,
        )
        .optional()
        .map_err(e)
    }

    pub fn convs(&self, limit: usize) -> Result<Vec<ConvRow>, String> {
        let c = self.c();
        let mut st = c
            .prepare_cached("SELECT conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms, key FROM convs ORDER BY last_seen_ms DESC LIMIT ?1")
            .map_err(e)?;
        let rows = st.query_map(params![limit as i64], conv_row).map_err(e)?;
        rows.collect::<Result<_, _>>().map_err(e)
    }

    /// Writes a conversation's row. The key is written with the row's first write and never changed: the messages
    /// of the session are in the log it names.
    pub fn put_conv(&self, r: &ConvRow) -> Result<(), String> {
        self.c()
            .execute(
                "INSERT INTO convs (conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms, key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) \
                 ON CONFLICT (conv) DO UPDATE SET in_use = ?2, last_backend = ?3, requests = ?4, tool_calls = ?5, swaps = ?6, last_seen_ms = ?8",
                params![r.conv, r.in_use, r.last_backend, r.requests as i64, r.tool_calls as i64, r.swaps as i64, r.first_seen_ms as i64, r.last_seen_ms as i64, r.key],
            )
            .map_err(e)?;
        Ok(())
    }

    /// (messages, states, expansions)
    pub fn counts(&self) -> Result<(u64, u64, u64), String> {
        let c = self.c();
        let q = |t: &str| c.query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get::<_, i64>(0)).map(|n| n as u64).map_err(e);
        Ok((q("messages")?, q("states")?, q("expansions")?))
    }
}

fn conv_row(r: &rusqlite::Row) -> rusqlite::Result<ConvRow> {
    Ok(ConvRow {
        conv: r.get(0)?,
        in_use: r.get(1)?,
        last_backend: r.get(2)?,
        requests: r.get::<_, i64>(3)? as u64,
        tool_calls: r.get::<_, i64>(4)? as u64,
        swaps: r.get::<_, i64>(5)? as u64,
        first_seen_ms: r.get::<_, i64>(6)? as u64,
        last_seen_ms: r.get::<_, i64>(7)? as u64,
        key: r.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logfile::TestDir;

    fn row(conv_hash: &str, idx: usize, text: &str) -> MsgRow {
        MsgRow { hash: conv_hash.into(), idx, role: "user".into(), tokens: 10, body: json!({"role": "user", "content": text}).to_string() }
    }

    #[test]
    fn messages_dedupe() {
        let s = Store::memory().unwrap();
        s.insert_messages("c", &[row("h1", 0, "edit crates/pool/src/lib.rs to fix rebalance"), row("h2", 1, "cargo test passed")], 1).unwrap();
        // same message again (next turn): ignored
        assert!(s.insert_messages("c", &[row("h1", 0, "edit crates/pool/src/lib.rs to fix rebalance")], 2).unwrap().is_empty());
        assert_eq!(s.known_hashes("c").unwrap().len(), 2);
        assert!(s.known_hashes("other").unwrap().is_empty());
    }

    #[test]
    fn inserted_rows_log_lines_and_insert_order() {
        let s = Store::memory().unwrap();
        assert_eq!(s.insert_messages("c", &[row("h1", 0, "one"), row("h2", 1, "two")], 5).unwrap(), vec![0, 1]);
        s.insert_messages("d", &[row("h1", 0, "another session")], 6).unwrap();
        // h2 is there already: only the positions of the rows that were stored come back
        assert_eq!(s.insert_messages("c", &[row("h2", 1, "two"), row("h3", 1, "two, said again"), row("h2", 1, "two")], 7).unwrap(), vec![1]);

        assert_eq!(s.log_line("c", "h1").unwrap(), None, "not appended yet");
        s.set_log_lines("c", &[("h1".into(), 1), ("h3".into(), 7)]).unwrap();
        assert_eq!((s.log_line("c", "h1").unwrap(), s.log_line("c", "h2").unwrap(), s.log_line("c", "h3").unwrap()), (Some(1), None, Some(7)));
        assert_eq!(s.log_line("d", "h1").unwrap(), None, "a line belongs to its session");
        assert_eq!(s.log_line("c", "nope").unwrap(), None);
        // the first header after a message: the line of the next row that was appended, whatever its branch
        assert_eq!((s.log_line_after("c", "h1").unwrap(), s.log_line_after("c", "h2").unwrap(), s.log_line_after("c", "h3").unwrap()), (Some(7), Some(7), None));
        assert_eq!((s.log_line_after("d", "h1").unwrap(), s.log_line_after("c", "nope").unwrap()), (None, None));

        // the order they were stored in, every branch, each with the time of its row
        let mut got = Vec::new();
        s.each_message("c", |m| {
            got.push((m.hash, m.idx, m.role, m.body, m.created_ms));
            Ok(())
        })
        .unwrap();
        let want = |hash: &str, idx: usize, text: &str, ms: u64| (hash.to_string(), idx, "user".to_string(), json!({"role": "user", "content": text}).to_string(), ms);
        assert_eq!(got, vec![want("h1", 0, "one", 5), want("h2", 1, "two", 5), want("h3", 1, "two, said again", 7)]);
        assert_eq!(s.message_logs().unwrap(), vec![("c".to_string(), false), ("d".to_string(), false)]);
        assert_eq!(s.each_message("c", |_| Err("stop".into())), Err("stop".to_string()));
    }

    /// The names in a directory, sorted.
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().file_name().to_string_lossy().into_owned()).collect();
        names.sort();
        names
    }

    /// The tables and columns of a store file, as "table(column, column)", sorted.
    fn layout(path: &Path) -> Vec<String> {
        let conn = Connection::open(path).unwrap();
        let mut st = conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").unwrap();
        let tables: Vec<String> = st.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        let columns = |table: &str| {
            let mut st = conn.prepare("SELECT name FROM pragma_table_info(?1)").unwrap();
            st.query_map(params![table], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>().join(", ")
        };
        tables.iter().map(|t| format!("{t}({})", columns(t))).collect()
    }

    #[test]
    fn a_new_store_has_four_tables() {
        let tmp = TestDir::new("store-new");
        // a name with what a URI would read as its own: the look takes the path as it is
        let db = tmp.0.join("a store #1?x=y %41.db");
        drop(Store::open(&db).unwrap());
        assert_eq!(
            layout(&db),
            [
                "convs(conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms, key)",
                "expansions(conv, at, fp, thor, extras, created_ms)",
                "messages(id, conv, hash, idx, role, tokens, body, created_ms, log_line)",
                "states(id, conv, kind, base, cut, cut_hash, p_since_rebuild, state, tokens, backend, job_ms, created_ms, warm, warm_tokens)",
            ]
        );
        // a store of this build is opened again, and keeps what it holds
        let s = Store::open(&db).unwrap();
        s.insert_messages("c", &[row("h1", 0, "one")], 1).unwrap();
        // also while its -wal file is there: both looks let a store of this build through
        assert_eq!(Store::open(&db).unwrap().counts().unwrap(), (1, 0, 0));
        drop(s);
        assert_eq!(Store::open(&db).unwrap().counts().unwrap(), (1, 0, 0));
        assert_eq!(names(&tmp.0), ["a store #1?x=y %41.db"], "one file, under its own name");
        // with a second name (a hard link) a store of this build is not opened either: it is the file that has two
        // names, whatever it holds. Without that name it is opened again
        let second = tmp.0.join("second.db");
        std::fs::hard_link(&db, &second).unwrap();
        refused_for_its_two_names(&second);
        refused_for_its_two_names(&db);
        std::fs::remove_file(&second).unwrap();
        assert_eq!(Store::open(&db).unwrap().counts().unwrap(), (1, 0, 0));
    }

    /// A store as localmaxxing writes it, and as every build of uncursed before the removal wrote it: in WAL
    /// mode, with a message, with a table of the removed design, and with localmaxxing's `expansions` table and a
    /// row in it. That table has no column `at`, so an open that got past the look would drop the row: the asserts
    /// that the file is unchanged cover that too. (A full-text index is listed in sqlite_master as a table of its
    /// name, which is all the look goes by, so a plain table stands for it here: this test then needs no FTS5 in the
    /// SQLite it is built with.)
    fn old_store(path: &Path, removed_table: &str) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE messages (id INTEGER PRIMARY KEY, conv TEXT NOT NULL, hash TEXT NOT NULL, idx INTEGER NOT NULL, role TEXT NOT NULL,
                 tokens INTEGER NOT NULL, body TEXT NOT NULL, text TEXT NOT NULL, created_ms INTEGER NOT NULL, UNIQUE (conv, hash));
             INSERT INTO messages (conv, hash, idx, role, tokens, body, text, created_ms) VALUES ('c', 'h1', 0, 'user', 1, '{{}}', 'old', 1);
             CREATE TABLE expansions (conv TEXT NOT NULL, fp TEXT NOT NULL, thor TEXT NOT NULL, extras TEXT NOT NULL,
                 created_ms INTEGER NOT NULL, PRIMARY KEY (conv, fp));
             INSERT INTO expansions (conv, fp, thor, extras, created_ms) VALUES ('c', 'f1', '[]', '[]', 1);
             CREATE TABLE {removed_table} (id INTEGER PRIMARY KEY, conv TEXT NOT NULL);"
        ))
        .unwrap();
        conn
    }

    fn refused(path: &Path, table: &str) {
        let err = Store::open(path).err().unwrap_or_else(|| panic!("a store with the table {table} was opened"));
        assert_eq!(err, format!("it has the table {table}: this store was written by localmaxxing or by an older build of uncursed, and it is not opened"));
    }

    /// A store file that has a second name (a hard link) is not opened, by either name.
    fn refused_for_its_two_names(path: &Path) {
        let err = Store::open(path).err().unwrap_or_else(|| panic!("{}: a store file with two names was opened", path.display()));
        assert_eq!(err, "it has 2 names (hard links): SQLite keeps the -wal file beside one name only, so the store cannot be read whole by this one, and it is not opened");
    }

    #[test]
    fn a_store_of_the_removed_design_is_refused_and_left_as_it_is() {
        let tmp = TestDir::new("store-old");
        for table in ["episodes", "facts", "digest", "messages_fts"] {
            let db = tmp.0.join(format!("{table}.db"));
            // closed: the store is the one file
            drop(old_store(&db, table));
            let (before, beside) = (std::fs::read(&db).unwrap(), names(&tmp.0));
            assert!(beside.contains(&format!("{table}.db")) && !beside.iter().any(|n| n.ends_with("-wal") || n.ends_with("-shm")), "{beside:?}");
            refused(&db, table);
            assert!(std::fs::read(&db).unwrap() == before, "{table}: the file is what it was, byte for byte");
            assert_eq!(names(&tmp.0), beside, "{table}: and nothing was made next to it");
            assert!(layout(&db).iter().all(|t| !t.starts_with("states(") && !t.starts_with("convs(")), "{table}: none of this build's tables got into it");
        }

        let dir = |name: &str| {
            let dir = tmp.0.join(name);
            std::fs::create_dir(&dir).unwrap();
            dir
        };
        let read = |path: &Path| std::fs::read(path).unwrap();
        let three = ["store.db", "store.db-shm", "store.db-wal"];

        // A store that is open elsewhere (the holder here is a second connection of this process) and ran for a
        // while, as localmaxxing's live store has: its tables are in the store file, a newer row is in the -wal.
        // The look at the one file refuses it, and touches none of the three files
        let running = dir("running");
        let db = running.join("store.db");
        let held = old_store(&db, "messages_fts");
        held.execute_batch("PRAGMA wal_checkpoint(FULL); INSERT INTO messages (conv, hash, idx, role, tokens, body, text, created_ms) VALUES ('c', 'h2', 1, 'user', 1, '{}', 'newer', 2);").unwrap();
        assert_eq!(names(&running), three);
        let before = three.map(|f| read(&running.join(f)));
        assert!(!before[2].is_empty(), "the newer row is in the -wal");
        refused(&db, "messages_fts");
        assert!(three.map(|f| read(&running.join(f))) == before, "the store, its -shm and its -wal are what they were, byte for byte");
        assert_eq!(names(&running), three, "and nothing was made next to them");
        // the holder still has its store, and its hidden rounds: the refusal comes before the drop of records that
        // cannot be placed
        assert_eq!(held.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0)).unwrap(), 2);
        assert_eq!(held.query_row("SELECT count(*) FROM expansions", [], |r| r.get::<_, i64>(0)).unwrap(), 1);

        // A young store that is open elsewhere: nothing was checkpointed, so its tables are in the -wal file only and
        // the store file shows none. The second look reads them there
        let young = dir("young");
        let (db, wal) = (young.join("store.db"), young.join("store.db-wal"));
        let held = old_store(&db, "episodes");
        let (before, before_wal) = (read(&db), read(&wal));
        assert!(!before_wal.is_empty(), "nothing was checkpointed yet");
        // The -shm file is not compared: the second look is a reader of the store for a moment, and SQLite writes a
        // reader's place into it
        let left_alone = |how: &str| {
            assert!(read(&db) == before && read(&wal) == before_wal, "{how}: neither the store nor its -wal was written");
            assert_eq!(names(&young), three, "{how}: nothing was made next to the store");
        };
        refused(&db, "episodes");
        left_alone("by its path");
        // by a link in another directory: the -wal is beside the file, not beside the link
        let links = dir("links");
        std::os::unix::fs::symlink("../young/store.db", links.join("store.db")).unwrap();
        refused(&links.join("store.db"), "episodes");
        left_alone("by a link");
        assert_eq!(names(&links), ["store.db"], "nothing was made next to the link");
        // by a second name in another directory (a hard link): no -wal is beside that name, so a look there would
        // see no table, and an open would write this build's schema. The file is refused for its two names, by both
        let second = links.join("second.db");
        std::fs::hard_link(&db, &second).unwrap();
        refused_for_its_two_names(&second);
        refused_for_its_two_names(&db);
        left_alone("by a second name");
        assert_eq!(names(&links), ["second.db", "store.db"], "nothing was made next to the second name");
        // with one name again it is judged by its tables
        std::fs::remove_file(&second).unwrap();
        refused(&db, "episodes");
        left_alone("by its path, after the second name is gone");
        // the holder still has its store, as it was
        assert_eq!(held.query_row("SELECT text FROM messages", [], |r| r.get::<_, String>(0)).unwrap(), "old");

        // The young store as a killed process leaves it: the store file and the -wal, no -shm (a copy of the two)
        let killed = dir("killed");
        let (db, wal) = (killed.join("store.db"), killed.join("store.db-wal"));
        std::fs::write(&db, &before).unwrap();
        std::fs::write(&wal, &before_wal).unwrap();
        // by a second name first: that is refused before any look, so not even a -shm file is made
        let second = links.join("killed.db");
        std::fs::hard_link(&db, &second).unwrap();
        refused_for_its_two_names(&second);
        assert!(read(&db) == before && read(&wal) == before_wal, "by a second name: neither the store nor its -wal was written");
        assert_eq!((names(&killed), names(&links)), (vec!["store.db".to_string(), "store.db-wal".to_string()], vec!["killed.db".to_string(), "store.db".to_string()]));
        std::fs::remove_file(&second).unwrap();
        refused(&db, "episodes");
        assert!(read(&db) == before && read(&wal) == before_wal, "neither the store nor its -wal was written");
        // the one thing the look can leave behind: SQLite makes the -shm file that the second look needs
        let beside: Vec<String> = names(&killed).into_iter().filter(|n| !n.ends_with("-shm")).collect();
        assert_eq!(beside, ["store.db", "store.db-wal"]);

        // a file that is no SQLite store is not opened either, and not written over
        let other = tmp.0.join("notes.txt");
        std::fs::write(&other, "not a store, and longer than the header of one: ".repeat(8)).unwrap();
        let before = std::fs::read(&other).unwrap();
        assert!(Store::open(&other).is_err());
        assert!(std::fs::read(&other).unwrap() == before);
    }

    #[test]
    fn states_expansions_roundtrip() {
        let s = Store::memory().unwrap();
        let st = StateRow {
            id: 0,
            conv: "c".into(),
            kind: Kind::I,
            base: None,
            cut: 10,
            cut_hash: "h".into(),
            p_since_rebuild: 0,
            state: "{}".into(),
            tokens: 3,
            backend: Some("thor01".into()),
            job_ms: 5,
            created_ms: 1,
            warm: None,
            warm_tokens: None,
        };
        let id = s.insert_state(&st).unwrap();
        s.set_warm(id, "W", 7).unwrap();
        let back = s.state(id).unwrap().unwrap();
        assert_eq!((back.kind, back.cut, back.backend.as_deref(), back.warm_tokens), (Kind::I, 10, Some("thor01"), Some(7)));
        // the frozen block of a session can be forgotten: of that session only, and the state stays
        let other = s.insert_state(&StateRow { conv: "d".into(), ..st.clone() }).unwrap();
        s.set_warm(other, "W2", 9).unwrap();
        s.clear_warm("c").unwrap();
        let back = s.state(id).unwrap().unwrap();
        assert_eq!((back.warm, back.warm_tokens, back.cut), (None, None, 10));
        assert_eq!(s.state_infos("c").unwrap()[0].warm_tokens, None);
        let kept = s.state(other).unwrap().unwrap();
        assert_eq!((kept.warm.as_deref(), kept.warm_tokens), (Some("W2"), Some(9)));
        // the count of the tool's calls
        s.put_conv(&ConvRow { conv: "c".into(), requests: 3, tool_calls: 5, ..ConvRow::default() }).unwrap();
        let row = s.conv("c").unwrap().unwrap();
        assert_eq!((row.requests, row.tool_calls), (3, 5));
        let x = Expansion { thor: vec![json!({"role": "assistant", "content": "x"})], extras: vec![] };
        assert!(!s.has_expansions("c").unwrap());
        s.put_expansion("c", "at", "fp", &x, 1).unwrap();
        assert_eq!(s.get_expansion("c", "at", "fp").unwrap(), Some(x));
        assert!(s.has_expansions("c").unwrap() && !s.has_expansions("d").unwrap());
        assert_eq!(s.counts().unwrap(), (0, 2, 1), "messages, states, expansions");
    }

    /// A turn's record is kept under the turn's place and what the client saw of it.
    #[test]
    fn an_expansion_is_found_by_its_place_and_its_fingerprint() {
        let s = Store::memory().unwrap();
        let record = |text: &str| Expansion { thor: vec![json!({"role": "assistant", "content": text})], extras: vec![json!({"type": "tool_result", "tool_use_id": text, "content": "ok"})] };
        // two turns that look the same to the client ("Yes." twice), at two places: two rows, each found by its own key
        s.put_expansion("c", "at1", "yes", &record("first"), 1).unwrap();
        s.put_expansion("c", "at2", "yes", &record("second"), 2).unwrap();
        assert_eq!(s.counts().unwrap().2, 2);
        assert_eq!(s.get_expansion("c", "at1", "yes").unwrap(), Some(record("first")));
        assert_eq!(s.get_expansion("c", "at2", "yes").unwrap(), Some(record("second")));
        // not under another place, another fingerprint or another session
        assert_eq!(s.get_expansion("c", "at3", "yes").unwrap(), None);
        assert_eq!(s.get_expansion("c", "at1", "no").unwrap(), None);
        assert_eq!(s.get_expansion("d", "at1", "yes").unwrap(), None);
        // the two parts of a key do not run into each other
        assert_eq!(s.get_expansion("c", "at", "1yes").unwrap(), None);
        // the same place and the same visible reply once more (the reply was made again, with another lookup): the
        // newer record replaces the older one, and the other row stays
        s.put_expansion("c", "at1", "yes", &record("first, made again"), 3).unwrap();
        assert_eq!(s.counts().unwrap().2, 2);
        assert_eq!(s.get_expansion("c", "at1", "yes").unwrap(), Some(record("first, made again")));
        assert_eq!(s.get_expansion("c", "at2", "yes").unwrap(), Some(record("second")));
    }

    /// A store of the build before `at`: where its records belong cannot be told. The open drops them and makes
    /// the table anew, and nothing else of the store changes.
    #[test]
    fn expansions_without_a_place_are_dropped_at_the_open() {
        let tmp = TestDir::new("store-unplaced");
        let db = tmp.0.join("store.db");
        // a store with messages, a state and a conversation
        let s = Store::open(&db).unwrap();
        s.insert_messages("c", &[row("h1", 0, "one"), row("h2", 1, "two")], 5).unwrap();
        s.set_log_lines("c", &[("h1".into(), 1)]).unwrap();
        let state = StateRow { id: 0, conv: "c".into(), kind: Kind::I, base: None, cut: 1, cut_hash: "h1".into(), p_since_rebuild: 0, state: "{}".into(), tokens: 3, backend: None, job_ms: 5, created_ms: 1, warm: None, warm_tokens: None };
        let id = s.insert_state(&state).unwrap();
        s.set_warm(id, "W", 7).unwrap();
        s.put_conv(&ConvRow { conv: "c".into(), in_use: Some(id), requests: 3, ..ConvRow::default() }).unwrap();
        drop(s);
        // and with the expansions table as the build before this one made it, with two rows
        let old_table = "DROP TABLE IF EXISTS expansions;
             CREATE TABLE expansions (conv TEXT NOT NULL, fp TEXT NOT NULL, thor TEXT NOT NULL, extras TEXT NOT NULL, created_ms INTEGER NOT NULL, PRIMARY KEY (conv, fp));
             INSERT INTO expansions VALUES ('c', 'fp1', '[]', '[]', 1), ('c', 'fp2', '[]', '[]', 2);";
        Connection::open(&db).unwrap().execute_batch(old_table).unwrap();

        // every row of a table, as text
        let rows_of = |table: &str| {
            let conn = Connection::open(&db).unwrap();
            let columns: Vec<String> = conn.prepare("SELECT name FROM pragma_table_info(?1)").unwrap().query_map(params![table], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            let quoted = columns.iter().map(|c| format!("quote({c})")).collect::<Vec<_>>().join(" || ',' || ");
            let rows: Vec<String> = conn.prepare(&format!("SELECT {quoted} FROM {table} ORDER BY rowid")).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            rows
        };
        let others = |layout: Vec<String>| layout.into_iter().filter(|t| !t.starts_with("expansions(")).collect::<Vec<_>>();
        let (layout_before, before) = (layout(&db), ["messages", "states", "convs"].map(rows_of));
        assert!(layout_before.contains(&"expansions(conv, fp, thor, extras, created_ms)".to_string()), "{layout_before:?}");
        assert_eq!((before[0].len(), before[1].len(), before[2].len(), rows_of("expansions").len()), (2, 1, 1, 2));

        // after the open the table has the column and no row
        let s = Store::open(&db).unwrap();
        assert_eq!(s.counts().unwrap(), (2, 1, 0), "messages, states, expansions");
        assert!(!s.has_expansions("c").unwrap());
        let after = layout(&db);
        assert!(after.contains(&"expansions(conv, at, fp, thor, extras, created_ms)".to_string()), "{after:?}");
        // messages, states and conversations are what they were
        assert_eq!(others(after), others(layout_before));
        assert!(["messages", "states", "convs"].map(rows_of) == before, "a row of another table changed");
        assert_eq!(s.state(id).unwrap().unwrap().warm.as_deref(), Some("W"));
        // the table takes records under the new key, and the next open keeps them
        let x = Expansion { thor: vec![json!({"role": "assistant", "content": "x"})], extras: vec![] };
        s.put_expansion("c", "at", "fp1", &x, 9).unwrap();
        drop(s);
        let s = Store::open(&db).unwrap();
        assert_eq!((s.counts().unwrap(), s.get_expansion("c", "at", "fp1").unwrap()), ((2, 1, 1), Some(x)));
        drop(s);

        // what the journal's line is made from: the number of rows that were dropped. None: nothing was dropped
        let mut conn = Connection::open(&db).unwrap();
        assert_eq!(Store::drop_unplaced_expansions(&mut conn).unwrap(), None, "the table of this build");
        assert_eq!(rows_of("expansions").len(), 1);
        conn.execute_batch(old_table).unwrap();
        assert_eq!(Store::drop_unplaced_expansions(&mut conn).unwrap(), Some(2));
        assert_eq!(Store::drop_unplaced_expansions(&mut conn).unwrap(), None, "no table: the schema makes it");
        assert_eq!(Store::drop_unplaced_expansions(&mut Connection::open_in_memory().unwrap()).unwrap(), None, "a new store");
    }

    /// A conversation's key (cursed mode) is written with its row's first write and never changed after.
    #[test]
    fn the_key_of_a_conversation() {
        let s = Store::memory().unwrap();
        s.put_conv(&ConvRow { conv: "ha".into(), key: Some("k1".into()), requests: 1, ..ConvRow::default() }).unwrap();
        s.put_conv(&ConvRow { conv: "hn".into(), requests: 1, ..ConvRow::default() }).unwrap();
        assert_eq!((s.conv("ha").unwrap().unwrap().key, s.conv("hn").unwrap().unwrap().key), (Some("k1".to_string()), None));
        // a later write with another key, or none, changes the counters and not the key
        s.put_conv(&ConvRow { conv: "ha".into(), key: Some("k2".into()), requests: 2, ..ConvRow::default() }).unwrap();
        s.put_conv(&ConvRow { conv: "hn".into(), key: Some("k2".into()), requests: 2, ..ConvRow::default() }).unwrap();
        let (a, n) = (s.conv("ha").unwrap().unwrap(), s.conv("hn").unwrap().unwrap());
        assert_eq!((a.key.as_deref(), a.requests, n.key.as_deref(), n.requests), (Some("k1"), 2, None, 2));
        s.put_conv(&ConvRow { conv: "ha".into(), key: None, requests: 3, ..ConvRow::default() }).unwrap();
        assert_eq!(s.conv("ha").unwrap().unwrap().key.as_deref(), Some("k1"));
        let mut all: Vec<(String, Option<String>)> = s.convs(10).unwrap().into_iter().map(|r| (r.conv, r.key)).collect();
        all.sort();
        assert_eq!(all, [("ha".to_string(), Some("k1".to_string())), ("hn".to_string(), None)]);
    }

    /// The logs a rebuild writes: the sessions of a key share one, a session without a key has its own (also one that
    /// has no row yet). The messages of a key's log come in the order they were stored, whatever their session.
    #[test]
    fn the_logs_of_the_stored_messages() {
        let s = Store::memory().unwrap();
        s.put_conv(&ConvRow { conv: "ha".into(), key: Some("k1".into()), ..ConvRow::default() }).unwrap();
        s.put_conv(&ConvRow { conv: "hb".into(), key: Some("k1".into()), ..ConvRow::default() }).unwrap();
        s.put_conv(&ConvRow { conv: "hc".into(), key: Some("k2".into()), ..ConvRow::default() }).unwrap();
        s.put_conv(&ConvRow { conv: "hn".into(), ..ConvRow::default() }).unwrap();
        s.insert_messages("hn", &[row("n0", 0, "own log")], 1).unwrap();
        s.insert_messages("ha", &[row("a0", 0, "a")], 2).unwrap();
        s.insert_messages("hb", &[row("b0", 0, "b"), row("b1", 1, "b again")], 3).unwrap();
        s.insert_messages("hc", &[row("c0", 0, "other key")], 4).unwrap();
        s.insert_messages("ha", &[row("a1", 1, "a again")], 5).unwrap();
        // no row in convs: a log of its own
        s.insert_messages("hx", &[row("x0", 0, "no row")], 6).unwrap();
        let logs = s.message_logs().unwrap();
        assert_eq!(logs, [("hn", false), ("k1", true), ("k2", true), ("hx", false)].map(|(n, k)| (n.to_string(), k)));
        let mut got = Vec::new();
        s.each_message_of_key("k1", |m| {
            got.push((m.conv, m.hash, m.idx, m.created_ms));
            Ok(())
        })
        .unwrap();
        let want = |conv: &str, hash: &str, idx: usize, ms: u64| (conv.to_string(), hash.to_string(), idx, ms);
        assert_eq!(got, [want("ha", "a0", 0, 2), want("hb", "b0", 0, 3), want("hb", "b1", 1, 3), want("ha", "a1", 1, 5)]);
        // a session's own messages, with their conv
        let mut own = Vec::new();
        s.each_message("hb", |m| {
            own.push((m.conv, m.hash));
            Ok(())
        })
        .unwrap();
        assert_eq!(own, [("hb".to_string(), "b0".to_string()), ("hb".to_string(), "b1".to_string())]);
        assert_eq!(s.each_message_of_key("nobody", |_| Err("called".into())), Ok(()));
    }

    /// A store of the build before cursed mode: its convs table has no column `key`. The open adds it, NULL in every
    /// row (those sessions keep their own logs), and nothing else of the store changes.
    #[test]
    fn a_store_before_cursed_mode_gets_the_key_column() {
        let tmp = TestDir::new("store-before-cursed");
        let db = tmp.0.join("store.db");
        let s = Store::open(&db).unwrap();
        s.insert_messages("c", &[row("h1", 0, "one"), row("h2", 1, "two")], 5).unwrap();
        s.set_log_lines("c", &[("h1".into(), 1), ("h2".into(), 4)]).unwrap();
        drop(s);
        // the convs table as the build before this step made it, with two rows
        Connection::open(&db)
            .unwrap()
            .execute_batch(
                "DROP TABLE convs;
                 CREATE TABLE convs (conv TEXT PRIMARY KEY, in_use INTEGER, last_backend TEXT, requests INTEGER NOT NULL DEFAULT 0,
                     tool_calls INTEGER NOT NULL DEFAULT 0, swaps INTEGER NOT NULL DEFAULT 0, first_seen_ms INTEGER NOT NULL, last_seen_ms INTEGER NOT NULL);
                 INSERT INTO convs VALUES ('c', NULL, 'thor01', 3, 1, 0, 10, 20), ('d', NULL, NULL, 1, 0, 0, 30, 40);",
            )
            .unwrap();
        // every row of a table, as text
        let rows_of = |table: &str| {
            let conn = Connection::open(&db).unwrap();
            let columns: Vec<String> = conn.prepare("SELECT name FROM pragma_table_info(?1)").unwrap().query_map(params![table], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            let quoted = columns.iter().map(|c| format!("quote({c})")).collect::<Vec<_>>().join(" || ',' || ");
            let rows: Vec<String> = conn.prepare(&format!("SELECT {quoted} FROM {table} ORDER BY rowid")).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            rows
        };
        let (layout_before, messages_before, convs_before) = (layout(&db), rows_of("messages"), rows_of("convs"));
        assert!(layout_before.contains(&"convs(conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms)".to_string()), "{layout_before:?}");

        let s = Store::open(&db).unwrap();
        let after = layout(&db);
        assert!(after.contains(&"convs(conv, in_use, last_backend, requests, tool_calls, swaps, first_seen_ms, last_seen_ms, key)".to_string()), "{after:?}");
        assert_eq!(after.iter().filter(|t| !t.starts_with("convs(")).collect::<Vec<_>>(), layout_before.iter().filter(|t| !t.starts_with("convs(")).collect::<Vec<_>>());
        // the rows are what they were, each with a key of NULL
        assert_eq!(rows_of("messages"), messages_before);
        let convs_after = rows_of("convs");
        assert_eq!(convs_after.len(), 2);
        assert_eq!(convs_after, convs_before.iter().map(|r| format!("{r},NULL")).collect::<Vec<_>>());
        let c = s.conv("c").unwrap().unwrap();
        assert_eq!((c.key, c.requests, c.last_backend.as_deref(), c.first_seen_ms), (None, 3, Some("thor01"), 10));
        assert_eq!(s.message_logs().unwrap(), [("c".to_string(), false)]);
        assert_eq!((s.log_line("c", "h1").unwrap(), s.log_line("c", "h2").unwrap()), (Some(1), Some(4)));
        drop(s);
        // the next open finds the column, and changes nothing
        drop(Store::open(&db).unwrap());
        assert_eq!(rows_of("convs"), convs_after);
        assert_eq!(layout(&db), after);
    }
}
