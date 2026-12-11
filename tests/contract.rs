use std::path::PathBuf;

use docklet_driver_api::{
    ConnectionConfig, ConnectionId, DatabaseDriver, DatabaseError, DatabaseKind, ObjectKind,
    QueryId, QueryRequest, Value,
};
use docklet_ext_sqlite::SqliteDriver;
use futures_executor::block_on;

fn req(sql: &str, allow_mutation: bool) -> QueryRequest {
    QueryRequest {
        query_id: QueryId("q1".into()),
        sql: sql.into(),
        max_rows: 100,
        allow_mutation,
    }
}

#[test]
fn rejects_non_sqlite_config_and_unknown_connection() {
    let driver = SqliteDriver::new();
    let bad = ConnectionConfig::Postgres {
        host: "localhost".into(),
        port: 5432,
        database: "app".into(),
        user: "u".into(),
        ssl_mode: None,
    };
    assert!(matches!(
        block_on(driver.connect(bad, None)),
        Err(DatabaseError::InvalidConfig { .. })
    ));
    assert!(matches!(
        block_on(driver.disconnect(&ConnectionId("nope".into()))),
        Err(DatabaseError::UnknownConnection { .. })
    ));
}

#[test]
fn end_to_end_metadata_query_transactions_and_export() {
    let driver = SqliteDriver::new();
    let cfg = ConnectionConfig::Sqlite {
        path: PathBuf::from(":memory:"),
        read_only: false,
    };
    let summary = block_on(driver.connect(cfg, None)).expect("connect");
    assert_eq!(summary.kind, DatabaseKind::Sqlite);
    assert!(summary.server_version.as_deref().unwrap_or("").starts_with("SQLite "));
    let cid = summary.id;

    // Mutation without confirmation is refused.
    assert!(matches!(
        block_on(driver.execute_query(&cid, req("CREATE TABLE t (id INTEGER PRIMARY KEY)", false))),
        Err(DatabaseError::MutationNotConfirmed)
    ));

    // Create schema objects with FK, index, view, trigger.
    for ddl in [
        "CREATE TABLE departments (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT NOT NULL, dept_id INTEGER REFERENCES departments(id) ON DELETE SET NULL, salary REAL)",
        "CREATE INDEX idx_emp_dept ON employees(dept_id)",
        "CREATE VIEW emp_names AS SELECT id, name FROM employees",
        "CREATE TRIGGER trg_emp_ins AFTER INSERT ON employees BEGIN SELECT 1; END",
    ] {
        block_on(driver.execute_query(&cid, req(ddl, true))).expect(ddl);
    }

    let schemas = block_on(driver.list_schemas(&cid)).expect("schemas");
    assert!(schemas.iter().any(|s| s.name == "main"));

    let tables = block_on(driver.list_tables(&cid, "main")).expect("tables");
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["departments", "employees"]
    );
    let views = block_on(driver.list_views(&cid, "main")).expect("views");
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].name, "emp_names");
    assert_eq!(views[0].kind, ObjectKind::View);

    let desc = block_on(driver.describe_table(&cid, "main", "employees")).expect("describe");
    assert_eq!(desc.columns.len(), 4);
    assert!(desc.columns[0].primary_key);
    assert_eq!(desc.columns[0].name, "id");

    let details = block_on(driver.describe_details(&cid, "main", "employees")).expect("details");
    assert!(details.indexes.iter().any(|i| i.name == "idx_emp_dept"));
    assert!(details.constraints.iter().any(|c| c.references.as_ref().is_some_and(|r| r.table == "departments")));
    assert_eq!(details.triggers.len(), 1);

    let dept_details = block_on(driver.describe_details(&cid, "main", "departments")).expect("dept details");
    assert_eq!(dept_details.referenced_by.len(), 1);
    assert_eq!(dept_details.referenced_by[0].table, "employees");

    let ddl = block_on(driver.object_ddl(&cid, "main", "employees")).expect("ddl");
    assert!(ddl.contains("CREATE TABLE employees"));
    assert!(ddl.contains("idx_emp_dept"));

    let objs = block_on(driver.list_objects(&cid, "main")).expect("list_objects");
    let emp_obj = objs.iter().find(|o| o.name == "employees").expect("emp obj");
    assert_eq!(emp_obj.references, vec!["departments"]);
    let exp = block_on(driver.export_ddl(&cid, "main", "TABLE", "employees")).expect("export_ddl");
    assert!(exp.ddl.contains("CREATE TABLE employees"));

    // Manual commit: insert, read inside tx, rollback, verify gone; then insert + commit.
    block_on(driver.set_auto_commit(&cid, false)).expect("manual commit");
    let ins = block_on(driver.execute_query(&cid, req("INSERT INTO departments (id, name) VALUES (1, 'Eng')", true))).expect("insert");
    assert!(ins.in_transaction);
    assert_eq!(ins.rows_affected, Some(1));

    let sel = block_on(driver.execute_query(&cid, req("SELECT id, name FROM departments", false))).expect("select");
    assert_eq!(sel.rows.len(), 1);
    assert_eq!(sel.rows[0].0[0], Value::Int(1));
    assert_eq!(sel.rows[0].0[1], Value::Text("Eng".into()));

    block_on(driver.rollback(&cid)).expect("rollback");
    let after_rb = block_on(driver.execute_query(&cid, req("SELECT COUNT(*) FROM departments", false))).expect("count");
    assert_eq!(after_rb.rows[0].0[0], Value::Int(0));

    block_on(driver.execute_query(&cid, req("INSERT INTO departments (id, name) VALUES (1, 'Eng')", true))).expect("insert2");
    block_on(driver.commit(&cid)).expect("commit");
    let after_cm = block_on(driver.execute_query(&cid, req("SELECT COUNT(*) FROM departments", false))).expect("count2");
    assert_eq!(after_cm.rows[0].0[0], Value::Int(1));

    block_on(driver.disconnect(&cid)).expect("disconnect");
}
