//! SQLite driver for Docklet, backed by bundled `rusqlite`.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use docklet_driver_api::{
    statement::{classify, StatementKind},
    ColumnInfo, ConnectionConfig, ConnectionId, ConnectionSummary, ConstraintInfo, ConstraintKind,
    DatabaseDriver, DatabaseError, DatabaseKind, ExportedDdl, ForeignKeyTarget, IndexColumn,
    IndexInfo, ObjectKind, QueryColumn, QueryId, QueryRequest, QueryResult, QueryRow,
    ReferencingKey, SchemaInfo, SchemaObject, Secret, TableDescription, TableDetails, TableInfo,
    TableStats, TriggerInfo, Value,
};
use rusqlite::{types::ValueRef, Connection, InterruptHandle, OpenFlags};

struct Session {
    conn: Mutex<Connection>,
    interrupt: InterruptHandle,
    auto_commit: AtomicBool,
    in_tx: AtomicBool,
}

impl Session {
    fn open(path: &Path, read_only: bool) -> Result<Self, DatabaseError> {
        let path_str = path.to_string_lossy();
        if path_str.trim().is_empty() {
            return Err(DatabaseError::InvalidConfig {
                message: "database path is required".into(),
            });
        }
        let conn = if path_str == ":memory:" {
            Connection::open_in_memory()
        } else if read_only {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        } else {
            Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
            )
        }
        .map_err(|e| DatabaseError::ConnectionFailed {
            message: e.to_string(),
        })?;
        let _ = conn.busy_timeout(Duration::from_secs(5));
        let _ = conn.execute_batch("PRAGMA foreign_keys = ON;");
        let interrupt = conn.get_interrupt_handle();
        Ok(Self {
            conn: Mutex::new(conn),
            interrupt,
            auto_commit: AtomicBool::new(true),
            in_tx: AtomicBool::new(false),
        })
    }

    fn server_version(&self) -> Option<String> {
        let conn = self.conn.lock().ok()?;
        let ver: String = conn
            .query_row("SELECT sqlite_version()", [], |r| r.get(0))
            .ok()?;
        Some(format!("SQLite {ver}"))
    }

    fn begin_if_needed(&self, conn: &Connection) -> Result<(), DatabaseError> {
        if !self.auto_commit.load(Ordering::SeqCst) && !self.in_tx.load(Ordering::SeqCst) {
            conn.execute_batch("BEGIN").map_err(query_error)?;
            self.in_tx.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    fn end_tx(&self, conn: &Connection, commit: bool) -> Result<(), DatabaseError> {
        if !self.in_tx.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        let sql = if commit { "COMMIT" } else { "ROLLBACK" };
        if let Err(err) = conn.execute_batch(sql) {
            // If SQLite already closed the transaction (e.g. conflict rollback), ignore "no transaction is active".
            let msg = err.to_string();
            if !msg.contains("no transaction is active") {
                return Err(query_error(err));
            }
        }
        Ok(())
    }
}

pub struct SqliteDriver {
    sessions: Mutex<HashMap<ConnectionId, Arc<Session>>>,
    running: Mutex<HashMap<QueryId, ConnectionId>>,
    next: AtomicU64,
}

impl Default for SqliteDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl SqliteDriver {
    pub fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            running: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
        }
    }

    fn session(&self, id: &ConnectionId) -> Result<Arc<Session>, DatabaseError> {
        self.sessions
            .lock()
            .expect("sqlite sessions lock")
            .get(id)
            .cloned()
            .ok_or_else(|| DatabaseError::UnknownConnection {
                connection: id.clone(),
            })
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn query_error(err: rusqlite::Error) -> DatabaseError {
    let sql_state = match &err {
        rusqlite::Error::SqliteFailure(code, _) => Some(format!("SQLITE_{:?}", code.code)),
        _ => None,
    };
    DatabaseError::Query {
        message: err.to_string(),
        sql_state,
    }
}

fn strip_terminator(sql: &str) -> &str {
    sql.trim().trim_end_matches(';').trim()
}

fn is_pragma_read(sql: &str) -> bool {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    upper.starts_with("PRAGMA ") && !trimmed.contains('=')
}

fn transaction_control(sql: &str) -> Option<&'static str> {
    let first = sql
        .trim()
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    match first.as_str() {
        "COMMIT" | "END" => Some("commit"),
        "ROLLBACK" if !sql.to_ascii_uppercase().contains(" TO ") => Some("rollback"),
        _ => None,
    }
}

fn value_from_ref(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) => Value::Float(f),
        ValueRef::Text(bytes) => Value::Text(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => Value::Bytes(bytes.to_vec()),
    }
}

fn master_table(schema: &str) -> String {
    if schema.is_empty() || schema.eq_ignore_ascii_case("main") {
        "sqlite_master".to_owned()
    } else if schema.eq_ignore_ascii_case("temp") {
        "sqlite_temp_master".to_owned()
    } else {
        format!("{}.sqlite_master", quote_ident(schema))
    }
}

fn schema_prefix(schema: &str) -> String {
    if schema.is_empty() {
        String::new()
    } else {
        format!("{}.", quote_ident(schema))
    }
}

fn list_foreign_keys(
    conn: &Connection,
    schema: &str,
    table: &str,
) -> Result<Vec<(i64, String, Vec<String>, Vec<String>, String)>, DatabaseError> {
    let sql = format!("PRAGMA {}foreign_key_list({})", schema_prefix(schema), quote_ident(table));
    let mut stmt = conn.prepare(&sql).map_err(query_error)?;
    let mut rows = stmt.query([]).map_err(query_error)?;
    // id -> (target_table, from_cols, to_cols, on_delete)
    let mut grouped: BTreeMap<i64, (String, Vec<(i64, String)>, Vec<(i64, String)>, String)> =
        BTreeMap::new();
    while let Some(row) = rows.next().map_err(query_error)? {
        let id: i64 = row.get(0).map_err(query_error)?;
        let seq: i64 = row.get(1).map_err(query_error)?;
        let target: String = row.get(2).map_err(query_error)?;
        let from: String = row.get(3).map_err(query_error)?;
        let to: Option<String> = row.get(4).map_err(query_error)?;
        let on_delete: String = row.get(6).unwrap_or_else(|_| "NO ACTION".into());
        let entry = grouped
            .entry(id)
            .or_insert_with(|| (target, Vec::new(), Vec::new(), on_delete));
        entry.1.push((seq, from));
        if let Some(to_col) = to {
            entry.2.push((seq, to_col));
        }
    }
    Ok(grouped
        .into_iter()
        .map(|(id, (target, mut from, mut to, on_delete))| {
            from.sort_by_key(|(s, _)| *s);
            to.sort_by_key(|(s, _)| *s);
            (
                id,
                target,
                from.into_iter().map(|(_, c)| c).collect(),
                to.into_iter().map(|(_, c)| c).collect(),
                on_delete,
            )
        })
        .collect())
}

fn read_table_columns(
    conn: &Connection,
    schema: &str,
    table: &str,
) -> Result<Vec<ColumnInfo>, DatabaseError> {
    let sql = format!("PRAGMA {}table_info({})", schema_prefix(schema), quote_ident(table));
    let mut stmt = conn.prepare(&sql).map_err(query_error)?;
    let mut rows = stmt.query([]).map_err(query_error)?;
    let mut cols = Vec::new();
    while let Some(row) = rows.next().map_err(query_error)? {
        let name: String = row.get(1).map_err(query_error)?;
        let data_type: String = row.get(2).unwrap_or_default();
        let notnull: i64 = row.get(3).unwrap_or(0);
        let dflt_value: Option<String> = row.get(4).unwrap_or(None);
        let pk: i64 = row.get(5).unwrap_or(0);
        cols.push(ColumnInfo {
            name,
            data_type: if data_type.is_empty() { "ANY".into() } else { data_type },
            nullable: notnull == 0 && pk == 0,
            primary_key: pk > 0,
            default_value: dflt_value,
            comment: None,
        });
    }
    Ok(cols)
}

#[async_trait]
impl DatabaseDriver for SqliteDriver {
    fn kind(&self) -> DatabaseKind {
        DatabaseKind::Sqlite
    }

    async fn check(&self) -> Result<String, DatabaseError> {
        let ver = rusqlite::version();
        Ok(format!("内置 SQLite {ver}，无需额外安装客户端"))
    }

    async fn connect(
        &self,
        config: ConnectionConfig,
        _secret: Option<Secret>,
    ) -> Result<ConnectionSummary, DatabaseError> {
        let (path, read_only) = match config {
            ConnectionConfig::Sqlite { path, read_only } => (path, read_only),
            other => {
                return Err(DatabaseError::InvalidConfig {
                    message: format!("expected a Sqlite config, got {:?}", other.kind()),
                });
            }
        };
        let session = Arc::new(Session::open(&path, read_only)?);
        let server_version = session.server_version();
        let id = ConnectionId(format!("sqlite-{}", self.next.fetch_add(1, Ordering::SeqCst)));
        self.sessions
            .lock()
            .expect("sqlite sessions lock")
            .insert(id.clone(), session);
        Ok(ConnectionSummary {
            id,
            kind: DatabaseKind::Sqlite,
            server_version,
        })
    }

    async fn test_connection(
        &self,
        config: ConnectionConfig,
        _secret: Option<Secret>,
    ) -> Result<ConnectionSummary, DatabaseError> {
        let (path, read_only) = match config {
            ConnectionConfig::Sqlite { path, read_only } => (path, read_only),
            other => {
                return Err(DatabaseError::InvalidConfig {
                    message: format!("expected a Sqlite config, got {:?}", other.kind()),
                });
            }
        };
        let session = Session::open(&path, read_only)?;
        Ok(ConnectionSummary {
            id: ConnectionId("test".into()),
            kind: DatabaseKind::Sqlite,
            server_version: session.server_version(),
        })
    }

    async fn disconnect(&self, connection: &ConnectionId) -> Result<(), DatabaseError> {
        let session = self
            .sessions
            .lock()
            .expect("sqlite sessions lock")
            .remove(connection)
            .ok_or_else(|| DatabaseError::UnknownConnection {
                connection: connection.clone(),
            })?;
        if let Ok(conn) = session.conn.lock() {
            let _ = session.end_tx(&conn, false);
        }
        Ok(())
    }

    async fn list_schemas(
        &self,
        connection: &ConnectionId,
    ) -> Result<Vec<SchemaInfo>, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let mut stmt = conn.prepare("PRAGMA database_list").map_err(query_error)?;
        let mut rows = stmt.query([]).map_err(query_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(query_error)? {
            let name: String = row.get(1).map_err(query_error)?;
            out.push(SchemaInfo { name });
        }
        Ok(out)
    }

    async fn list_tables(
        &self,
        connection: &ConnectionId,
        schema: &str,
    ) -> Result<Vec<TableInfo>, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let sql = format!(
            "SELECT name FROM {} WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            master_table(schema)
        );
        let mut stmt = conn.prepare(&sql).map_err(query_error)?;
        let mut rows = stmt.query([]).map_err(query_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(query_error)? {
            let name: String = row.get(0).map_err(query_error)?;
            out.push(TableInfo {
                schema: schema.to_owned(),
                name,
                kind: ObjectKind::Table,
            });
        }
        Ok(out)
    }

    async fn list_views(
        &self,
        connection: &ConnectionId,
        schema: &str,
    ) -> Result<Vec<TableInfo>, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let sql = format!(
            "SELECT name FROM {} WHERE type = 'view' ORDER BY name",
            master_table(schema)
        );
        let mut stmt = conn.prepare(&sql).map_err(query_error)?;
        let mut rows = stmt.query([]).map_err(query_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(query_error)? {
            let name: String = row.get(0).map_err(query_error)?;
            out.push(TableInfo {
                schema: schema.to_owned(),
                name,
                kind: ObjectKind::View,
            });
        }
        Ok(out)
    }

    async fn describe_table(
        &self,
        connection: &ConnectionId,
        schema: &str,
        table: &str,
    ) -> Result<TableDescription, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let columns = read_table_columns(&conn, schema, table)?;
        if columns.is_empty() {
            return Err(DatabaseError::Query {
                message: format!("table or view {schema}.{table} not found"),
                sql_state: None,
            });
        }
        let kind_sql = format!(
            "SELECT type FROM {} WHERE name = ?1 AND type IN ('table', 'view') LIMIT 1",
            master_table(schema)
        );
        let obj_type: Option<String> = conn
            .query_row(&kind_sql, [table], |r| r.get(0))
            .ok();
        let kind = if obj_type.as_deref() == Some("view") {
            ObjectKind::View
        } else {
            ObjectKind::Table
        };
        Ok(TableDescription {
            table: TableInfo {
                schema: schema.to_owned(),
                name: table.to_owned(),
                kind,
            },
            columns,
        })
    }

    async fn describe_details(
        &self,
        connection: &ConnectionId,
        schema: &str,
        table: &str,
    ) -> Result<TableDetails, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let mut details = TableDetails::default();

        // View query if view
        let view_sql = format!(
            "SELECT sql FROM {} WHERE type = 'view' AND name = ?1 LIMIT 1",
            master_table(schema)
        );
        if let Ok(Some(sql)) = conn.query_row(&view_sql, [table], |r| r.get::<_, Option<String>>(0))
        {
            details.view_query = Some(sql);
        }

        // Primary key constraint from table_info
        let cols = read_table_columns(&conn, schema, table)?;
        let pk_cols: Vec<String> = cols
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if !pk_cols.is_empty() {
            details.constraints.push(ConstraintInfo {
                name: format!("PK_{table}"),
                kind: ConstraintKind::PrimaryKey,
                columns: pk_cols,
                enabled: true,
                validated: true,
                generated_name: true,
                condition: None,
                references: None,
            });
        }

        // Indexes + unique constraints
        let idx_list_sql = format!("PRAGMA {}index_list({})", schema_prefix(schema), quote_ident(table));
        let mut stmt = conn.prepare(&idx_list_sql).map_err(query_error)?;
        let idx_entries: Vec<(String, bool, String)> = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? != 0,
                    r.get::<_, String>(3).unwrap_or_default(),
                ))
            })
            .map_err(query_error)?
            .collect::<Result<_, _>>()
            .map_err(query_error)?;
        drop(stmt);

        for (idx_name, unique, origin) in idx_entries {
            let xinfo_sql = format!(
                "PRAGMA {}index_xinfo({})",
                schema_prefix(schema),
                quote_ident(&idx_name)
            );
            let mut xstmt = conn.prepare(&xinfo_sql).map_err(query_error)?;
            let mut xrows = xstmt.query([]).map_err(query_error)?;
            let mut idx_cols = Vec::new();
            while let Some(r) = xrows.next().map_err(query_error)? {
                let key_col: i64 = r.get(5).unwrap_or(1);
                if key_col == 0 {
                    continue;
                }
                let col_name: Option<String> = r.get(2).unwrap_or(None);
                let desc: i64 = r.get(3).unwrap_or(0);
                idx_cols.push(IndexColumn {
                    name: col_name.clone().unwrap_or_else(|| "<expr>".into()),
                    descending: desc != 0,
                    expression: col_name.is_none(),
                });
            }
            let constraint = match origin.as_str() {
                "pk" => Some(format!("PK_{table}")),
                "u" => {
                    details.constraints.push(ConstraintInfo {
                        name: idx_name.clone(),
                        kind: ConstraintKind::Unique,
                        columns: idx_cols.iter().map(|c| c.name.clone()).collect(),
                        enabled: true,
                        validated: true,
                        generated_name: idx_name.starts_with("sqlite_autoindex_"),
                        condition: None,
                        references: None,
                    });
                    Some(idx_name.clone())
                }
                _ => None,
            };
            details.indexes.push(IndexInfo {
                name: idx_name,
                columns: idx_cols,
                unique,
                index_type: "BTREE".into(),
                status: "VALID".into(),
                constraint,
            });
        }

        // Foreign keys
        for (id, target_table, from_cols, to_cols, on_delete) in
            list_foreign_keys(&conn, schema, table)?
        {
            details.constraints.push(ConstraintInfo {
                name: format!("FK_{table}_{id}"),
                kind: ConstraintKind::ForeignKey,
                columns: from_cols,
                enabled: true,
                validated: true,
                generated_name: true,
                condition: None,
                references: Some(ForeignKeyTarget {
                    schema: schema.to_owned(),
                    table: target_table,
                    columns: to_cols,
                    on_delete,
                }),
            });
        }

        // Referenced by (scan other tables in same schema)
        let other_sql = format!(
            "SELECT name FROM {} WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            master_table(schema)
        );
        let mut ostmt = conn.prepare(&other_sql).map_err(query_error)?;
        let other_tables: Vec<String> = ostmt
            .query_map([], |r| r.get(0))
            .map_err(query_error)?
            .collect::<Result<_, _>>()
            .map_err(query_error)?;
        drop(ostmt);

        for other in other_tables {
            for (id, target, from_cols, to_cols, on_delete) in
                list_foreign_keys(&conn, schema, &other)?
            {
                if target.eq_ignore_ascii_case(table) {
                    details.referenced_by.push(ReferencingKey {
                        name: format!("FK_{other}_{id}"),
                        schema: schema.to_owned(),
                        table: other.clone(),
                        columns: from_cols,
                        referenced_columns: to_cols,
                        on_delete,
                        enabled: true,
                    });
                }
            }
        }

        // Triggers
        let trig_sql = format!(
            "SELECT name, COALESCE(sql, '') FROM {} WHERE type = 'trigger' AND tbl_name = ?1 ORDER BY name",
            master_table(schema)
        );
        let mut tstmt = conn.prepare(&trig_sql).map_err(query_error)?;
        let mut trows = tstmt.query([table]).map_err(query_error)?;
        while let Some(r) = trows.next().map_err(query_error)? {
            let name: String = r.get(0).map_err(query_error)?;
            let source: String = r.get(1).unwrap_or_default();
            let upper = source.to_ascii_uppercase();
            let timing = if upper.contains("INSTEAD OF") {
                "INSTEAD OF"
            } else if upper.contains("AFTER") {
                "AFTER"
            } else {
                "BEFORE"
            }
            .to_owned();
            let event = ["INSERT", "UPDATE", "DELETE"]
                .into_iter()
                .filter(|kw| upper.contains(kw))
                .collect::<Vec<_>>()
                .join(" OR ");
            details.triggers.push(TriggerInfo {
                name,
                timing,
                event,
                enabled: true,
                source,
            });
        }

        details.stats = TableStats {
            temporary: schema.eq_ignore_ascii_case("temp"),
            ..TableStats::default()
        };
        Ok(details)
    }

    async fn object_ddl(
        &self,
        connection: &ConnectionId,
        schema: &str,
        name: &str,
    ) -> Result<String, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let main_sql = format!(
            "SELECT sql FROM {} WHERE name = ?1 AND type IN ('table', 'view') LIMIT 1",
            master_table(schema)
        );
        let ddl: String = conn
            .query_row(&main_sql, [name], |r| r.get::<_, Option<String>>(0))
            .map_err(query_error)?
            .ok_or_else(|| DatabaseError::Query {
                message: format!("{schema}.{name} 不存在"),
                sql_state: None,
            })?;
        let mut parts = vec![format!("{};", ddl.trim().trim_end_matches(';'))];
        let dep_sql = format!(
            "SELECT sql FROM {} WHERE tbl_name = ?1 AND type IN ('index', 'trigger') AND sql IS NOT NULL ORDER BY type, name",
            master_table(schema)
        );
        let mut stmt = conn.prepare(&dep_sql).map_err(query_error)?;
        let mut rows = stmt.query([name]).map_err(query_error)?;
        while let Some(r) = rows.next().map_err(query_error)? {
            if let Ok(s) = r.get::<_, String>(0) {
                let s = s.trim();
                if !s.is_empty() {
                    parts.push(format!("{};", s.trim_end_matches(';')));
                }
            }
        }
        Ok(parts.join("\n\n"))
    }

    async fn list_objects(
        &self,
        connection: &ConnectionId,
        schema: &str,
    ) -> Result<Vec<SchemaObject>, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let sql = format!(
            "SELECT type, name FROM {} WHERE type IN ('table', 'view', 'trigger') AND name NOT LIKE 'sqlite_%' ORDER BY type, name",
            master_table(schema)
        );
        let mut stmt = conn.prepare(&sql).map_err(query_error)?;
        let raw: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(query_error)?
            .collect::<Result<_, _>>()
            .map_err(query_error)?;
        drop(stmt);

        let mut out = Vec::with_capacity(raw.len());
        for (kind, name) in raw {
            let references = if kind == "table" {
                let mut refs: Vec<String> = list_foreign_keys(&conn, schema, &name)?
                    .into_iter()
                    .map(|(_, target, _, _, _)| target)
                    .collect();
                refs.sort();
                refs.dedup();
                refs
            } else {
                Vec::new()
            };
            out.push(SchemaObject {
                kind: kind.to_ascii_uppercase(),
                name,
                references,
            });
        }
        Ok(out)
    }

    async fn export_ddl(
        &self,
        connection: &ConnectionId,
        schema: &str,
        kind: &str,
        name: &str,
    ) -> Result<ExportedDdl, DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        let lc = kind.to_ascii_lowercase();
        let sql = format!(
            "SELECT sql FROM {} WHERE type = ?1 AND name = ?2 LIMIT 1",
            master_table(schema)
        );
        let ddl: String = conn
            .query_row(&sql, [&lc, name], |r| r.get::<_, Option<String>>(0))
            .map_err(query_error)?
            .unwrap_or_default();
        let mut parts = Vec::new();
        if !ddl.trim().is_empty() {
            parts.push(format!("{};", ddl.trim().trim_end_matches(';')));
        }
        if lc == "table" {
            let idx_sql = format!(
                "SELECT sql FROM {} WHERE tbl_name = ?1 AND type = 'index' AND sql IS NOT NULL ORDER BY name",
                master_table(schema)
            );
            let mut stmt = conn.prepare(&idx_sql).map_err(query_error)?;
            let mut rows = stmt.query([name]).map_err(query_error)?;
            while let Some(r) = rows.next().map_err(query_error)? {
                if let Ok(s) = r.get::<_, String>(0) {
                    let s = s.trim();
                    if !s.is_empty() {
                        parts.push(format!("{};", s.trim_end_matches(';')));
                    }
                }
            }
        }
        Ok(ExportedDdl {
            ddl: parts.join("\n\n"),
            foreign_keys: String::new(),
        })
    }

    async fn execute_query(
        &self,
        connection: &ConnectionId,
        request: QueryRequest,
    ) -> Result<QueryResult, DatabaseError> {
        let sql = strip_terminator(&request.sql);
        let is_read = classify(sql) == StatementKind::Read || is_pragma_read(sql);
        if !is_read && !request.allow_mutation && transaction_control(sql).is_none() {
            return Err(DatabaseError::MutationNotConfirmed);
        }
        let session = self.session(connection)?;
        self.running
            .lock()
            .expect("sqlite running lock")
            .insert(request.query_id.clone(), connection.clone());

        struct Guard<'a>(&'a SqliteDriver, QueryId);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0
                    .running
                    .lock()
                    .expect("sqlite running lock")
                    .remove(&self.1);
            }
        }
        let _guard = Guard(self, request.query_id.clone());

        let started = Instant::now();
        let conn = session.conn.lock().expect("sqlite conn lock");

        if let Some(tx_cmd) = transaction_control(sql) {
            session.end_tx(&conn, tx_cmd == "commit")?;
            return Ok(QueryResult {
                query_id: request.query_id,
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: None,
                truncated: false,
                elapsed_ms: started.elapsed().as_millis() as u64,
                in_transaction: session.in_tx.load(Ordering::SeqCst),
            });
        }

        if !is_read {
            session.begin_if_needed(&conn)?;
        }

        let mut stmt = conn.prepare(sql).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
        let col_count = stmt.column_count();
        if col_count == 0 {
            let affected = stmt
                .execute([])
                .map_err(|e| map_cancel_or_query(e, &request.query_id))?;
            return Ok(QueryResult {
                query_id: request.query_id,
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: Some(affected as u64),
                truncated: false,
                elapsed_ms: started.elapsed().as_millis() as u64,
                in_transaction: session.in_tx.load(Ordering::SeqCst),
            });
        }

        let columns: Vec<QueryColumn> = (0..col_count)
            .map(|i| QueryColumn {
                name: stmt.column_name(i).unwrap_or("").to_owned(),
                data_type: stmt
                    .columns()
                    .get(i)
                    .and_then(|c| c.decl_type())
                    .unwrap_or("ANY")
                    .to_owned(),
            })
            .collect();

        let cap = (request.max_rows as usize).min(1024);
        let mut out_rows = Vec::with_capacity(cap);
        let mut truncated = false;
        let mut rows = stmt
            .query([])
            .map_err(|e| map_cancel_or_query(e, &request.query_id))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| map_cancel_or_query(e, &request.query_id))?
        {
            if out_rows.len() as u32 >= request.max_rows {
                truncated = true;
                break;
            }
            let mut vals = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let v = row
                    .get_ref(i)
                    .map_err(|e| map_cancel_or_query(e, &request.query_id))?;
                vals.push(value_from_ref(v));
            }
            out_rows.push(QueryRow(vals));
        }

        Ok(QueryResult {
            query_id: request.query_id,
            columns,
            rows: out_rows,
            rows_affected: None,
            truncated,
            elapsed_ms: started.elapsed().as_millis() as u64,
            in_transaction: session.in_tx.load(Ordering::SeqCst),
        })
    }

    async fn cancel_query(
        &self,
        connection: &ConnectionId,
        query: &QueryId,
    ) -> Result<(), DatabaseError> {
        let matches = self
            .running
            .lock()
            .expect("sqlite running lock")
            .get(query)
            .is_some_and(|c| c == connection);
        if !matches {
            return Err(DatabaseError::UnknownQuery {
                query: query.clone(),
            });
        }
        let session = self.session(connection)?;
        session.interrupt.interrupt();
        Ok(())
    }

    async fn set_auto_commit(
        &self,
        connection: &ConnectionId,
        on: bool,
    ) -> Result<(), DatabaseError> {
        let session = self.session(connection)?;
        if on {
            let conn = session.conn.lock().expect("sqlite conn lock");
            session.end_tx(&conn, true)?;
        }
        session.auto_commit.store(on, Ordering::SeqCst);
        Ok(())
    }

    async fn commit(&self, connection: &ConnectionId) -> Result<(), DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        session.end_tx(&conn, true)
    }

    async fn rollback(&self, connection: &ConnectionId) -> Result<(), DatabaseError> {
        let session = self.session(connection)?;
        let conn = session.conn.lock().expect("sqlite conn lock");
        session.end_tx(&conn, false)
    }
}

fn map_cancel_or_query(err: rusqlite::Error, query_id: &QueryId) -> DatabaseError {
    if let rusqlite::Error::SqliteFailure(code, _) = &err {
        if code.code == rusqlite::ErrorCode::OperationInterrupted {
            return DatabaseError::Cancelled {
                query: query_id.clone(),
            };
        }
    }
    query_error(err)
}
