//! SQLite 3 driver for Docklet, backed by bundled `rusqlite`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use docklet_driver_api::{
    ColumnInfo, ConnectionConfig, ConnectionId, ConnectionSummary, ConstraintInfo, ConstraintKind,
    DatabaseDriver, DatabaseError, DatabaseKind, ExportedDdl, ForeignKeyTarget, IndexColumn,
    IndexInfo, ObjectKind, QueryColumn, QueryId, QueryRequest, QueryResult, QueryRow,
    ReferencingKey, SchemaInfo, SchemaObject, Secret, TableDescription, TableDetails, TableInfo,
    TableStats, TriggerInfo, Value,
};
use rusqlite::{types::ValueRef, Connection, InterruptHandle, OpenFlags, Params, Row};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> { m.lock().unwrap_or_else(|e| e.into_inner()) }

struct Session {
    conn: Mutex<Connection>,
    interrupt: InterruptHandle,
    read_only: bool,
    auto_commit: AtomicBool,
    /// Active executing query + queued queries marked cancelled while waiting on `conn`.
    active: Mutex<(Option<QueryId>, HashSet<QueryId>)>,
}

impl Session {
    fn open(path: &Path, read_only: bool) -> Result<Self, DatabaseError> {
        let p = path.to_string_lossy();
        if p.trim().is_empty() {
            return Err(DatabaseError::InvalidConfig { message: "database path is required".into() });
        }
        let conn = if p == ":memory:" {
            Connection::open_in_memory()
        } else if read_only {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        } else {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE)
        }
        .map_err(|e| DatabaseError::ConnectionFailed { message: e.to_string() })?;
        let _ = conn.busy_timeout(Duration::from_secs(5));
        let _ = conn.execute_batch("PRAGMA foreign_keys = ON;");
        if read_only {
            conn.execute_batch("PRAGMA query_only = ON;")
                .map_err(|e| DatabaseError::ConnectionFailed { message: e.to_string() })?;
        }
        let interrupt = conn.get_interrupt_handle();
        Ok(Self { conn: Mutex::new(conn), interrupt, read_only, auto_commit: AtomicBool::new(true), active: Mutex::new((None, HashSet::new())) })
    }

    fn server_version(&self) -> Option<String> {
        let ver: String = self.conn.lock().ok()?.query_row("SELECT sqlite_version()", [], |r| r.get(0)).ok()?;
        Some(format!("SQLite {ver}"))
    }

    fn end_tx(conn: &Connection, commit: bool) -> Result<(), DatabaseError> {
        if conn.is_autocommit() { return Ok(()); }
        match conn.execute_batch(if commit { "COMMIT" } else { "ROLLBACK" }) {
            Ok(()) => Ok(()),
            Err(e) if e.to_string().contains("no transaction is active") => Ok(()),
            Err(e) => Err(query_error(e)),
        }
    }
}

pub struct SqliteDriver {
    sessions: Mutex<HashMap<ConnectionId, Arc<Session>>>,
    running: Mutex<HashMap<(ConnectionId, QueryId), Arc<Session>>>,
    next: AtomicU64,
}

impl Default for SqliteDriver { fn default() -> Self { Self::new() } }

impl SqliteDriver {
    pub fn new() -> Self {
        Self { sessions: Mutex::default(), running: Mutex::default(), next: AtomicU64::new(1) }
    }

    fn session(&self, id: &ConnectionId) -> Result<Arc<Session>, DatabaseError> {
        lock(&self.sessions).get(id).cloned().ok_or_else(|| DatabaseError::UnknownConnection { connection: id.clone() })
    }

    fn with_conn<T>(&self, id: &ConnectionId, f: impl FnOnce(&Connection) -> Result<T, DatabaseError>) -> Result<T, DatabaseError> {
        let session = self.session(id)?;
        let conn = lock(&session.conn);
        f(&conn)
    }
}

fn open_sqlite(config: ConnectionConfig) -> Result<Session, DatabaseError> {
    match config {
        ConnectionConfig::Sqlite { path, read_only } => Session::open(&path, read_only),
        other => Err(DatabaseError::InvalidConfig { message: format!("expected a Sqlite config, got {:?}", other.kind()) }),
    }
}

fn quote_ident(name: &str) -> String { format!("\"{}\"", name.replace('"', "\"\"")) }

fn query_error(err: rusqlite::Error) -> DatabaseError {
    let sql_state = match &err {
        rusqlite::Error::SqliteFailure(c, _) => Some(format!("SQLITE_{:?}", c.code)),
        _ => None,
    };
    DatabaseError::Query { message: err.to_string(), sql_state }
}

fn map_cancel_or_query(err: rusqlite::Error, qid: &QueryId) -> DatabaseError {
    if matches!(&err, rusqlite::Error::SqliteFailure(c, _) if c.code == rusqlite::ErrorCode::OperationInterrupted) {
        DatabaseError::Cancelled { query: qid.clone() }
    } else {
        query_error(err)
    }
}

fn query_vec<T, P: Params>(conn: &Connection, sql: &str, params: P, f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>) -> Result<Vec<T>, DatabaseError> {
    let mut stmt = conn.prepare(sql).map_err(query_error)?;
    stmt.query_map(params, f).map_err(query_error)?.collect::<Result<_, _>>().map_err(query_error)
}

fn strip_terminator(sql: &str) -> &str {
    sql.strip_prefix('\u{FEFF}').unwrap_or(sql).trim().trim_end_matches(';').trim()
}

/// Scans SQLite SQL outside comments/strings; returns `(words, has_eq, has_paren, is_multi_stmt)`.
fn scan_words(sql: &str) -> (Vec<String>, bool, bool, bool) {
    let s = sql.strip_prefix('\u{FEFF}').unwrap_or(sql);
    let (b, len) = (s.as_bytes(), s.len());
    let (mut i, mut words, mut has_eq, mut has_paren, mut saw_semi, mut multi) = (0, Vec::new(), false, false, false, false);
    while i < len {
        let c = b[i];
        if c.is_ascii_whitespace() { i += 1; }
        else if c == b'-' && i + 1 < len && b[i + 1] == b'-' { while i < len && b[i] != b'\n' { i += 1; } }
        else if c == b'/' && i + 1 < len && b[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(b[i] == b'*' && b[i + 1] == b'/') { i += 1; }
            i = (i + 2).min(len);
        } else if matches!(c, b'\'' | b'"' | b'`') {
            if saw_semi { multi = true; }
            i += 1;
            while i < len {
                if b[i] == c { if i + 1 < len && b[i + 1] == c { i += 2; } else { i += 1; break; } } else { i += 1; }
            }
        } else if c == b';' { saw_semi = true; i += 1; }
        else {
            if saw_semi { multi = true; }
            if c == b'=' { has_eq = true; i += 1; }
            else if c == b'(' { has_paren = true; i += 1; }
            else if c.is_ascii_alphabetic() || c == b'_' {
                let start = i;
                i += 1;
                while i < len && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
                words.push(s[start..i].to_ascii_uppercase());
            } else { i += 1; }
        }
    }
    (words, has_eq, has_paren, multi)
}

const READ_PRAGMAS: &[&str] = &[
    "TABLE_INFO", "TABLE_XINFO", "TABLE_LIST", "INDEX_LIST", "INDEX_INFO", "INDEX_XINFO",
    "FOREIGN_KEY_LIST", "FOREIGN_KEY_CHECK", "DATABASE_LIST", "COLLATION_LIST", "FUNCTION_LIST",
    "MODULE_LIST", "PRAGMA_LIST", "COMPILE_OPTIONS", "INTEGRITY_CHECK", "QUICK_CHECK", "STATS",
    "PAGE_COUNT", "PAGE_SIZE", "FREELIST_COUNT", "SCHEMA_VERSION", "USER_VERSION", "APPLICATION_ID",
    "DATA_VERSION", "ENCODING", "JOURNAL_MODE", "SYNCHRONOUS", "FOREIGN_KEYS", "BUSY_TIMEOUT",
    "CACHE_SIZE", "TEMP_STORE", "QUERY_ONLY",
];

const INSPECT_PRAGMAS: &[&str] = &[
    "TABLE_INFO", "TABLE_XINFO", "TABLE_LIST", "INDEX_LIST", "INDEX_INFO",
    "INDEX_XINFO", "FOREIGN_KEY_LIST", "FOREIGN_KEY_CHECK", "INTEGRITY_CHECK", "QUICK_CHECK",
];

/// Blocks writable CTEs, `PRAGMA x = v` / `PRAGMA x(v)` writes, `VACUUM`, `EXPLAIN <write>`, and multi-stmt `;`.
pub fn is_read_sql(sql: &str) -> bool {
    let (words, has_eq, has_paren, multi) = scan_words(sql);
    if multi || words.is_empty() { return false; }
    let has_write = |ws: &[String]| ws.iter().any(|w| matches!(w.as_str(), "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE" | "ALTER" | "DROP" | "VACUUM" | "ATTACH" | "DETACH" | "PRAGMA"));
    match words[0].as_str() {
        "SELECT" | "VALUES" => true,
        "WITH" => !has_write(&words[1..]),
        "EXPLAIN" => {
            let rest = if words.get(1).map(String::as_str) == Some("QUERY") && words.get(2).map(String::as_str) == Some("PLAN") { &words[3..] } else { &words[1..] };
            matches!(rest.first().map(String::as_str), Some("SELECT" | "VALUES" | "WITH")) && !has_write(rest)
        }
        "PRAGMA" if !has_eq => {
            // Optional `schema.pragma` or bare `pragma`; parenthesized arg only allowed on inspection pragmas.
            let name = match words.as_slice() {
                [_, n] => Some(n.as_str()),
                [_, _, n] if !has_paren => Some(n.as_str()),
                [_, n, ..] if has_paren && INSPECT_PRAGMAS.contains(&n.as_str()) => Some(n.as_str()),
                [_, _, n, ..] if has_paren && INSPECT_PRAGMAS.contains(&n.as_str()) => Some(n.as_str()),
                _ => None,
            };
            name.is_some_and(|n| if has_paren { INSPECT_PRAGMAS.contains(&n) } else { READ_PRAGMAS.contains(&n) })
        }
        _ => false,
    }
}

pub fn transaction_control(sql: &str) -> Option<&'static str> {
    let (words, _, _, multi) = scan_words(sql);
    if multi { return None; }
    match words.as_slice() {
        [w] | [w, _] if matches!(w.as_str(), "COMMIT" | "END") && words.get(1).is_none_or(|x| x == "TRANSACTION") => Some("commit"),
        [w] | [w, _] if w == "ROLLBACK" && words.get(1).is_none_or(|x| x == "TRANSACTION") => Some("rollback"),
        _ => None,
    }
}

fn cannot_wrap_in_tx(sql: &str) -> bool {
    matches!(scan_words(sql).0.first().map(String::as_str), Some("VACUUM" | "PRAGMA" | "ATTACH" | "DETACH" | "BEGIN"))
}

fn value_from_ref(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) if f.is_finite() => Value::Float(f),
        ValueRef::Real(f) => Value::Text(if f.is_nan() { "NaN" } else if f.is_sign_positive() { "Infinity" } else { "-Infinity" }.into()),
        ValueRef::Text(b) => Value::Text(String::from_utf8_lossy(b).into_owned()),
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    }
}

fn master_table(schema: &str) -> String {
    if schema.is_empty() || schema.eq_ignore_ascii_case("main") { "sqlite_master".into() }
    else if schema.eq_ignore_ascii_case("temp") { "sqlite_temp_master".into() }
    else { format!("{}.sqlite_master", quote_ident(schema)) }
}

fn schema_prefix(schema: &str) -> String {
    if schema.is_empty() { String::new() } else { format!("{}.", quote_ident(schema)) }
}

/// Appends `;`, placing it on a new line if the last line contains an unquoted `--` comment.
pub fn format_ddl_stmt(raw: &str) -> String {
    let s = raw.trim().trim_end_matches(';').trim_end();
    let last = s.rsplit('\n').next().unwrap_or(s).as_bytes();
    let (mut i, mut quote, mut has_comment) = (0, 0u8, false);
    while i < last.len() {
        let c = last[i];
        if quote != 0 {
            if c == quote { if i + 1 < last.len() && last[i + 1] == quote { i += 1; } else { quote = 0; } }
        } else if matches!(c, b'\'' | b'"' | b'`') {
            quote = c;
        } else if c == b'-' && i + 1 < last.len() && last[i + 1] == b'-' {
            has_comment = true;
            break;
        }
        i += 1;
    }
    if has_comment { format!("{s}\n;") } else { format!("{s};") }
}

fn read_table_columns_with_pk(conn: &Connection, schema: &str, table: &str) -> Result<(Vec<ColumnInfo>, Vec<String>), DatabaseError> {
    let sql = format!("PRAGMA {}table_info({})", schema_prefix(schema), quote_ident(table));
    let rows = query_vec(conn, &sql, [], |r| {
        Ok((r.get::<_, String>(1)?, r.get::<_, String>(2).unwrap_or_default(), r.get::<_, i64>(3).unwrap_or(0), r.get::<_, Option<String>>(4).unwrap_or(None), r.get::<_, i64>(5).unwrap_or(0)))
    })?;
    let (mut cols, mut pks) = (Vec::with_capacity(rows.len()), Vec::new());
    for (name, data_type, notnull, default_value, pk) in rows {
        if pk > 0 { pks.push((pk, name.clone())); }
        let is_int_pk = pk > 0 && data_type.eq_ignore_ascii_case("INTEGER");
        cols.push(ColumnInfo {
            name,
            data_type: if data_type.is_empty() { "ANY".into() } else { data_type },
            nullable: notnull == 0 && !is_int_pk,
            primary_key: pk > 0,
            default_value,
            comment: None,
        });
    }
    pks.sort_by_key(|(ord, _)| *ord);
    Ok((cols, pks.into_iter().map(|(_, n)| n).collect()))
}

fn list_foreign_keys(conn: &Connection, schema: &str, table: &str) -> Result<Vec<(i64, String, Vec<String>, Vec<String>, String)>, DatabaseError> {
    let sql = format!("PRAGMA {}foreign_key_list({})", schema_prefix(schema), quote_ident(table));
    let rows = query_vec(conn, &sql, [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, String>(6).unwrap_or_else(|_| "NO ACTION".into())))
    })?;
    let mut grouped: BTreeMap<i64, (String, Vec<(i64, String, Option<String>)>, String)> = BTreeMap::new();
    for (id, seq, target, from, to, on_del) in rows {
        grouped.entry(id).or_insert_with(|| (target, Vec::new(), on_del)).1.push((seq, from, to));
    }
    let mut out = Vec::with_capacity(grouped.len());
    for (id, (target, mut pairs, on_del)) in grouped {
        pairs.sort_by_key(|(s, _, _)| *s);
        let from: Vec<String> = pairs.iter().map(|(_, f, _)| f.clone()).collect();
        let mut to: Vec<String> = pairs.iter().filter_map(|(_, _, t)| t.clone()).collect();
        if to.is_empty() {
            if let Ok((_, pk_cols)) = read_table_columns_with_pk(conn, schema, &target) { to = pk_cols; }
        }
        out.push((id, target, from, to, on_del));
    }
    Ok(out)
}

fn list_by_kind(conn: &Connection, schema: &str, sql_type: &str, kind: ObjectKind) -> Result<Vec<TableInfo>, DatabaseError> {
    let extra = if sql_type == "table" { " AND name NOT LIKE 'sqlite_%'" } else { "" };
    let sql = format!("SELECT name FROM {} WHERE type = '{sql_type}'{extra} ORDER BY name", master_table(schema));
    query_vec(conn, &sql, [], |r| Ok(TableInfo { schema: schema.to_owned(), name: r.get(0)?, kind }))
}

fn dependent_ddl(conn: &Connection, schema: &str, table: &str, types: &str) -> Result<Vec<String>, DatabaseError> {
    let sql = format!("SELECT sql FROM {} WHERE tbl_name = ?1 COLLATE NOCASE AND type IN ({types}) AND sql IS NOT NULL ORDER BY type, name", master_table(schema));
    Ok(query_vec(conn, &sql, [table], |r| r.get::<_, String>(0))?.into_iter().filter(|s| !s.trim().is_empty()).map(|s| format_ddl_stmt(&s)).collect())
}

pub fn parse_trigger_header(source: &str) -> (String, String) {
    let upper = source.to_ascii_uppercase();
    let h = upper.find("BEGIN").map_or(upper.as_str(), |pos| &upper[..pos]);
    let timing = if h.contains("INSTEAD OF") { "INSTEAD OF" } else if h.contains("AFTER") { "AFTER" } else { "BEFORE" }.into();
    let event = ["INSERT", "UPDATE", "DELETE"].into_iter().filter(|kw| h.contains(kw)).collect::<Vec<_>>().join(" OR ");
    (timing, event)
}

fn empty_result(query_id: QueryId, rows_affected: Option<u64>, started: Instant, in_transaction: bool) -> QueryResult {
    QueryResult { query_id, columns: Vec::new(), rows: Vec::new(), rows_affected, truncated: false, elapsed_ms: started.elapsed().as_millis() as u64, in_transaction }
}

#[async_trait]
impl DatabaseDriver for SqliteDriver {
    fn kind(&self) -> DatabaseKind { DatabaseKind::Sqlite }
    async fn check(&self) -> Result<String, DatabaseError> { Ok(format!("内置 SQLite {}，无需额外安装客户端", rusqlite::version())) }

    async fn connect(&self, config: ConnectionConfig, _s: Option<Secret>) -> Result<ConnectionSummary, DatabaseError> {
        let session = Arc::new(open_sqlite(config)?);
        let server_version = session.server_version();
        let id = ConnectionId(format!("sqlite-{}", self.next.fetch_add(1, Ordering::SeqCst)));
        lock(&self.sessions).insert(id.clone(), session);
        Ok(ConnectionSummary { id, kind: DatabaseKind::Sqlite, server_version })
    }

    async fn test_connection(&self, config: ConnectionConfig, _s: Option<Secret>) -> Result<ConnectionSummary, DatabaseError> {
        let session = open_sqlite(config)?;
        Ok(ConnectionSummary { id: ConnectionId("test".into()), kind: DatabaseKind::Sqlite, server_version: session.server_version() })
    }

    async fn disconnect(&self, id: &ConnectionId) -> Result<(), DatabaseError> {
        let session = lock(&self.sessions).remove(id).ok_or_else(|| DatabaseError::UnknownConnection { connection: id.clone() })?;
        session.interrupt.interrupt();
        if let Ok(conn) = session.conn.lock() { let _ = Session::end_tx(&conn, false); }
        Ok(())
    }

    async fn list_schemas(&self, id: &ConnectionId) -> Result<Vec<SchemaInfo>, DatabaseError> {
        self.with_conn(id, |conn| query_vec(conn, "PRAGMA database_list", [], |r| Ok(SchemaInfo { name: r.get(1)? })))
    }

    async fn list_tables(&self, id: &ConnectionId, schema: &str) -> Result<Vec<TableInfo>, DatabaseError> {
        self.with_conn(id, |conn| list_by_kind(conn, schema, "table", ObjectKind::Table))
    }

    async fn list_views(&self, id: &ConnectionId, schema: &str) -> Result<Vec<TableInfo>, DatabaseError> {
        self.with_conn(id, |conn| list_by_kind(conn, schema, "view", ObjectKind::View))
    }

    async fn describe_table(&self, id: &ConnectionId, schema: &str, table: &str) -> Result<TableDescription, DatabaseError> {
        self.with_conn(id, |conn| {
            let (columns, _) = read_table_columns_with_pk(conn, schema, table)?;
            if columns.is_empty() {
                return Err(DatabaseError::Query { message: format!("table or view {schema}.{table} not found"), sql_state: None });
            }
            let sql = format!("SELECT type FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1", master_table(schema));
            let kind = if conn.query_row(&sql, [table], |r| r.get::<_, String>(0)).ok().as_deref() == Some("view") { ObjectKind::View } else { ObjectKind::Table };
            Ok(TableDescription { table: TableInfo { schema: schema.into(), name: table.into(), kind }, columns })
        })
    }

    async fn describe_details(&self, id: &ConnectionId, schema: &str, table: &str) -> Result<TableDetails, DatabaseError> {
        self.with_conn(id, |conn| {
            let mut details = TableDetails { stats: TableStats { temporary: schema.eq_ignore_ascii_case("temp"), ..TableStats::default() }, ..TableDetails::default() };
            let view_sql = format!("SELECT sql FROM {} WHERE type = 'view' AND name = ?1 COLLATE NOCASE LIMIT 1", master_table(schema));
            if let Ok(Some(sql)) = conn.query_row(&view_sql, [table], |r| r.get::<_, Option<String>>(0)) {
                details.view_query = Some(sql);
                return Ok(details);
            }
            let (_, pk_cols) = read_table_columns_with_pk(conn, schema, table)?;
            if !pk_cols.is_empty() {
                details.constraints.push(ConstraintInfo {
                    name: format!("PK_{table}"), kind: ConstraintKind::PrimaryKey, columns: pk_cols,
                    enabled: true, validated: true, generated_name: true, condition: None, references: None,
                });
            }
            let idx_sql = format!("PRAGMA {}index_list({})", schema_prefix(schema), quote_ident(table));
            for (idx_name, unique, origin) in query_vec(conn, &idx_sql, [], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(2)? != 0, r.get::<_, String>(3).unwrap_or_default())))? {
                let xsql = format!("PRAGMA {}index_xinfo({})", schema_prefix(schema), quote_ident(&idx_name));
                let idx_cols: Vec<IndexColumn> = query_vec(conn, &xsql, [], |r| Ok((r.get::<_, i64>(5).unwrap_or(1), r.get::<_, Option<String>>(2).unwrap_or(None), r.get::<_, i64>(3).unwrap_or(0) != 0)))?
                    .into_iter().filter(|(k, _, _)| *k != 0)
                    .map(|(_, col, descending)| IndexColumn { expression: col.is_none(), name: col.unwrap_or_else(|| "<expr>".into()), descending })
                    .collect();
                let constraint = match origin.as_str() {
                    "pk" => Some(format!("PK_{table}")),
                    "u" => {
                        details.constraints.push(ConstraintInfo {
                            name: idx_name.clone(), kind: ConstraintKind::Unique, columns: idx_cols.iter().map(|c| c.name.clone()).collect(),
                            enabled: true, validated: true, generated_name: idx_name.starts_with("sqlite_autoindex_"), condition: None, references: None,
                        });
                        Some(idx_name.clone())
                    }
                    _ => None,
                };
                details.indexes.push(IndexInfo { name: idx_name, columns: idx_cols, unique, index_type: "BTREE".into(), status: "VALID".into(), constraint });
            }
            for (fid, target, from, to, on_delete) in list_foreign_keys(conn, schema, table)? {
                details.constraints.push(ConstraintInfo {
                    name: format!("FK_{table}_{fid}"), kind: ConstraintKind::ForeignKey, columns: from, enabled: true, validated: true, generated_name: true, condition: None,
                    references: Some(ForeignKeyTarget { schema: schema.into(), table: target, columns: to, on_delete }),
                });
            }
            let cand_sql = format!("SELECT name FROM {} WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND sql LIKE '%REFERENCES%' COLLATE NOCASE ORDER BY name", master_table(schema));
            for other in query_vec(conn, &cand_sql, [], |r| r.get::<_, String>(0))? {
                for (fid, target, from, to, on_delete) in list_foreign_keys(conn, schema, &other)? {
                    if target.eq_ignore_ascii_case(table) {
                        details.referenced_by.push(ReferencingKey {
                            name: format!("FK_{other}_{fid}"), schema: schema.into(), table: other.clone(),
                            columns: from, referenced_columns: to, on_delete, enabled: true,
                        });
                    }
                }
            }
            let trig_sql = format!("SELECT name, COALESCE(sql, '') FROM {} WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE ORDER BY name", master_table(schema));
            for (name, source) in query_vec(conn, &trig_sql, [table], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1).unwrap_or_default())))? {
                let (timing, event) = parse_trigger_header(&source);
                details.triggers.push(TriggerInfo { name, timing, event, enabled: true, source });
            }
            Ok(details)
        })
    }

    async fn object_ddl(&self, id: &ConnectionId, schema: &str, name: &str) -> Result<String, DatabaseError> {
        self.with_conn(id, |conn| {
            let sql = format!("SELECT sql FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1", master_table(schema));
            let ddl = conn.query_row(&sql, [name], |r| r.get::<_, Option<String>>(0)).map_err(query_error)?
                .ok_or_else(|| DatabaseError::Query { message: format!("{schema}.{name} 不存在"), sql_state: None })?;
            let mut parts = vec![format_ddl_stmt(&ddl)];
            parts.extend(dependent_ddl(conn, schema, name, "'index', 'trigger'")?);
            Ok(parts.join("\n\n"))
        })
    }

    async fn list_objects(&self, id: &ConnectionId, schema: &str) -> Result<Vec<SchemaObject>, DatabaseError> {
        self.with_conn(id, |conn| {
            let sql = format!("SELECT type, name, COALESCE(sql, '') FROM {} WHERE type IN ('table', 'view', 'trigger') AND name NOT LIKE 'sqlite_%' ORDER BY type, name", master_table(schema));
            let raw = query_vec(conn, &sql, [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?;
            let mut out = Vec::with_capacity(raw.len());
            for (kind, name, ddl) in raw {
                let references = if kind == "table" && ddl.to_ascii_uppercase().contains("REFERENCES") {
                    let mut refs: Vec<String> = list_foreign_keys(conn, schema, &name)?.into_iter().map(|(_, t, _, _, _)| t).collect();
                    refs.sort();
                    refs.dedup();
                    refs
                } else { Vec::new() };
                out.push(SchemaObject { kind: kind.to_ascii_uppercase(), name, references });
            }
            Ok(out)
        })
    }

    async fn export_ddl(&self, id: &ConnectionId, schema: &str, kind: &str, name: &str) -> Result<ExportedDdl, DatabaseError> {
        self.with_conn(id, |conn| {
            let lc = kind.to_ascii_lowercase();
            let sql = format!("SELECT sql FROM {} WHERE type = ?1 AND name = ?2 COLLATE NOCASE LIMIT 1", master_table(schema));
            let ddl = conn.query_row(&sql, [&lc, name], |r| r.get::<_, Option<String>>(0)).map_err(query_error)?.unwrap_or_default();
            let mut parts = Vec::new();
            if !ddl.trim().is_empty() { parts.push(format_ddl_stmt(&ddl)); }
            if lc == "table" { parts.extend(dependent_ddl(conn, schema, name, "'index'")?); }
            Ok(ExportedDdl { ddl: parts.join("\n\n"), foreign_keys: String::new() })
        })
    }

    async fn execute_query(&self, id: &ConnectionId, request: QueryRequest) -> Result<QueryResult, DatabaseError> {
        let sql = strip_terminator(&request.sql);
        let (is_read, tx_cmd) = (is_read_sql(sql), transaction_control(sql));
        if !is_read && !request.allow_mutation && tx_cmd.is_none() {
            return Err(DatabaseError::MutationNotConfirmed);
        }
        let session = self.session(id)?;
        if session.read_only && !is_read && tx_cmd.is_none() {
            return Err(DatabaseError::Query { message: "attempt to write a readonly database".into(), sql_state: Some("SQLITE_ReadOnly".into()) });
        }
        let key = (id.clone(), request.query_id.clone());
        lock(&self.running).insert(key.clone(), session.clone());
        struct RunGuard<'a>(&'a SqliteDriver, (ConnectionId, QueryId), Arc<Session>);
        impl Drop for RunGuard<'_> {
            fn drop(&mut self) {
                lock(&self.0.running).remove(&self.1);
                let mut st = lock(&self.2.active);
                if st.0.as_ref() == Some(&self.1.1) { st.0 = None; }
                st.1.remove(&self.1.1);
            }
        }
        let _guard = RunGuard(self, key, session.clone());
        let started = Instant::now();
        let conn = lock(&session.conn);
        {
            let mut st = lock(&session.active);
            if st.1.remove(&request.query_id) { return Err(DatabaseError::Cancelled { query: request.query_id }); }
            st.0 = Some(request.query_id.clone());
        }
        if let Some(cmd) = tx_cmd {
            Session::end_tx(&conn, cmd == "commit")?;
            return Ok(empty_result(request.query_id, None, started, !conn.is_autocommit()));
        }
        let mut stmt = conn.prepare(sql).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
        if !is_read && !session.auto_commit.load(Ordering::SeqCst) && conn.is_autocommit() && !cannot_wrap_in_tx(sql) {
            conn.execute_batch("BEGIN").map_err(query_error)?;
        }
        let col_count = stmt.column_count();
        if col_count == 0 {
            let affected = stmt.execute([]).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
            return Ok(empty_result(request.query_id, Some(affected as u64), started, !conn.is_autocommit()));
        }
        let columns: Vec<QueryColumn> = stmt.columns().iter().map(|c| QueryColumn { name: c.name().into(), data_type: c.decl_type().unwrap_or("ANY").into() }).collect();
        let mut out_rows = Vec::with_capacity((request.max_rows as usize).min(1024));
        let mut truncated = false;
        let mut rows = stmt.query([]).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
        while let Some(row) = rows.next().map_err(|e| map_cancel_or_query(e, &request.query_id))? {
            if out_rows.len() as u32 >= request.max_rows { truncated = true; break; }
            let mut vals = Vec::with_capacity(col_count);
            for i in 0..col_count {
                vals.push(value_from_ref(row.get_ref(i).map_err(|e| map_cancel_or_query(e, &request.query_id))?));
            }
            out_rows.push(QueryRow(vals));
        }
        drop(rows);
        drop(stmt);
        Ok(QueryResult {
            query_id: request.query_id, columns, rows: out_rows,
            rows_affected: (!is_read).then(|| conn.changes()),
            truncated, elapsed_ms: started.elapsed().as_millis() as u64, in_transaction: !conn.is_autocommit(),
        })
    }

    async fn cancel_query(&self, id: &ConnectionId, query: &QueryId) -> Result<(), DatabaseError> {
        let session = lock(&self.running).get(&(id.clone(), query.clone())).cloned().ok_or_else(|| DatabaseError::UnknownQuery { query: query.clone() })?;
        let mut st = lock(&session.active);
        if st.0.as_ref() == Some(query) { session.interrupt.interrupt(); } else { st.1.insert(query.clone()); }
        Ok(())
    }

    async fn set_auto_commit(&self, id: &ConnectionId, on: bool) -> Result<(), DatabaseError> {
        let session = self.session(id)?;
        let conn = lock(&session.conn);
        if on { Session::end_tx(&conn, true)?; }
        session.auto_commit.store(on, Ordering::SeqCst);
        Ok(())
    }

    async fn commit(&self, id: &ConnectionId) -> Result<(), DatabaseError> { self.with_conn(id, |c| Session::end_tx(c, true)) }
    async fn rollback(&self, id: &ConnectionId) -> Result<(), DatabaseError> { self.with_conn(id, |c| Session::end_tx(c, false)) }
}
