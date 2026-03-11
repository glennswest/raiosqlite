use raiosqlite::{Connection, TransactionBehavior, Value, params};

#[tokio::test]
async fn test_open_in_memory() {
    let db = Connection::open_in_memory().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_open_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let db = Connection::open(&path).await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER)").await.unwrap();
    db.close().await.unwrap();

    // Reopen and verify persistence.
    let db = Connection::open(&path).await.unwrap();
    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 0);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_and_rowcount() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER, name TEXT)")
        .await
        .unwrap();

    let changed = db
        .execute("INSERT INTO t VALUES (?1, ?2)", params![1, "alice"])
        .await
        .unwrap();
    assert_eq!(changed, 1);

    let changed = db
        .execute("INSERT INTO t VALUES (?1, ?2)", params![2, "bob"])
        .await
        .unwrap();
    assert_eq!(changed, 1);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_insert() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();

    let rowid = db
        .execute_insert("INSERT INTO t (name) VALUES (?1)", params!["alice"])
        .await
        .unwrap();
    assert_eq!(rowid, 1);

    let rowid = db
        .execute_insert("INSERT INTO t (name) VALUES (?1)", params!["bob"])
        .await
        .unwrap();
    assert_eq!(rowid, 2);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_fetchall() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (1, 'alice');
         INSERT INTO t VALUES (2, 'bob');
         INSERT INTO t VALUES (3, 'charlie');",
    )
    .await
    .unwrap();

    let rows = db
        .execute_fetchall("SELECT id, name FROM t ORDER BY id", ())
        .await
        .unwrap();

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "alice");
    assert_eq!(rows[2].get::<String>(1).unwrap(), "charlie");

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_query_row() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (42, 'answer');",
    )
    .await
    .unwrap();

    let row = db
        .query_row("SELECT id, name FROM t WHERE id = ?1", params![42])
        .await
        .unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 42);
    assert_eq!(row.get::<String>(1).unwrap(), "answer");

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_fetchone() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (1, 'alice');
         INSERT INTO t VALUES (2, 'bob');",
    )
    .await
    .unwrap();

    let row = db
        .execute_fetchone("SELECT name FROM t WHERE id = ?1", params![1])
        .await
        .unwrap();
    assert!(row.is_some());
    assert_eq!(row.unwrap().get::<String>(0).unwrap(), "alice");

    // No match returns None.
    let row = db
        .execute_fetchone("SELECT name FROM t WHERE id = ?1", params![999])
        .await
        .unwrap();
    assert!(row.is_none());

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_query_row_not_found() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER)").await.unwrap();

    let result = db.query_row("SELECT * FROM t WHERE id = 999", ()).await;
    assert!(result.is_err());

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_many() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER, name TEXT)")
        .await
        .unwrap();

    let params = vec![
        vec![Value::Integer(1), Value::Text("alice".into())],
        vec![Value::Integer(2), Value::Text("bob".into())],
        vec![Value::Integer(3), Value::Text("charlie".into())],
    ];
    let total = db
        .execute_many("INSERT INTO t VALUES (?1, ?2)", params)
        .await
        .unwrap();
    assert_eq!(total, 3);

    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 3);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_execute_script() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE a (x INTEGER);
         CREATE TABLE b (y TEXT);
         INSERT INTO a VALUES (1);
         INSERT INTO b VALUES ('hello');",
    )
    .await
    .unwrap();

    let rows_a = db.execute_fetchall("SELECT * FROM a", ()).await.unwrap();
    let rows_b = db.execute_fetchall("SELECT * FROM b", ()).await.unwrap();
    assert_eq!(rows_a.len(), 1);
    assert_eq!(rows_b.len(), 1);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_row_data_column_access() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT, score REAL);
         INSERT INTO t VALUES (1, 'alice', 95.5);",
    )
    .await
    .unwrap();

    let row = db
        .query_row("SELECT id, name, score FROM t", ())
        .await
        .unwrap();

    // By index
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "alice");
    assert_eq!(row.get::<f64>(2).unwrap(), 95.5);

    // By name
    assert_eq!(row.get_by_name::<String>("name").unwrap(), "alice");
    assert_eq!(row.get_by_name::<f64>("score").unwrap(), 95.5);

    // Column names
    assert_eq!(row.column_names(), &["id", "name", "score"]);

    // Len
    assert_eq!(row.len(), 3);
    assert!(!row.is_empty());

    // Index operator
    assert_eq!(row[0], Value::Integer(1));
    assert_eq!(row["name"], Value::Text("alice".into()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_query_stream() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (i INTEGER);
         INSERT INTO t VALUES (1);
         INSERT INTO t VALUES (2);
         INSERT INTO t VALUES (3);
         INSERT INTO t VALUES (4);
         INSERT INTO t VALUES (5);",
    )
    .await
    .unwrap();

    let mut stream = db
        .query_stream("SELECT i FROM t ORDER BY i", (), 2)
        .await
        .unwrap();

    let mut values = Vec::new();
    while let Some(row) = stream.next().await.unwrap() {
        values.push(row.get::<i64>(0).unwrap());
    }
    assert_eq!(values, vec![1, 2, 3, 4, 5]);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_query_stream_collect_all() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (i INTEGER);
         INSERT INTO t VALUES (10);
         INSERT INTO t VALUES (20);
         INSERT INTO t VALUES (30);",
    )
    .await
    .unwrap();

    let mut stream = db
        .query_stream("SELECT i FROM t ORDER BY i", (), 64)
        .await
        .unwrap();
    let rows = stream.collect_all().await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 10);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_transaction_commit() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();

    db.begin(TransactionBehavior::Immediate).await.unwrap();
    db.execute("INSERT INTO t VALUES (?1)", params![42]).await.unwrap();
    db.commit().await.unwrap();

    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 42);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_transaction_rollback() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();

    db.begin(TransactionBehavior::Immediate).await.unwrap();
    db.execute("INSERT INTO t VALUES (?1)", params![42]).await.unwrap();
    db.rollback().await.unwrap();

    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 0);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_with_transaction_success() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();

    db.with_transaction(TransactionBehavior::Immediate, || async {
        db.execute("INSERT INTO t VALUES (?1)", params![1]).await?;
        db.execute("INSERT INTO t VALUES (?1)", params![2]).await?;
        Ok(())
    })
    .await
    .unwrap();

    let rows = db.execute_fetchall("SELECT * FROM t ORDER BY v", ()).await.unwrap();
    assert_eq!(rows.len(), 2);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_with_transaction_failure() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER UNIQUE)").await.unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();

    let result = db
        .with_transaction(TransactionBehavior::Immediate, || async {
            db.execute("INSERT INTO t VALUES (?1)", params![2]).await?;
            // This should fail — duplicate value.
            db.execute("INSERT INTO t VALUES (?1)", params![1]).await?;
            Ok(())
        })
        .await;

    assert!(result.is_err());

    // Should only have the original row (transaction rolled back).
    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_is_autocommit() {
    let db = Connection::open_in_memory().await.unwrap();
    assert!(db.is_autocommit().await.unwrap());

    db.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();
    db.begin(TransactionBehavior::Deferred).await.unwrap();
    // After BEGIN, autocommit should be false.
    db.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();
    assert!(!db.is_autocommit().await.unwrap());

    db.commit().await.unwrap();
    assert!(db.is_autocommit().await.unwrap());

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_pragma() {
    let db = Connection::open_in_memory().await.unwrap();

    let journal = db.pragma_query_value("journal_mode").await.unwrap();
    assert!(journal.is_some());

    db.pragma_update("cache_size", "-5000").await.unwrap();
    let cache_size = db.pragma_query_value("cache_size").await.unwrap();
    assert_eq!(cache_size, Some("-5000".to_string()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_enable_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal.db");
    let db = Connection::open(&path).await.unwrap();

    db.enable_wal().await.unwrap();
    let mode = db.pragma_query_value("journal_mode").await.unwrap();
    assert_eq!(mode, Some("wal".to_string()));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_busy_timeout() {
    let db = Connection::open_in_memory().await.unwrap();
    db.busy_timeout(5000).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_create_scalar_function() {
    let db = Connection::open_in_memory().await.unwrap();

    db.create_scalar_function("double".to_string(), 1, true, |ctx| {
        let val = ctx.get::<i64>(0)?;
        Ok(Value::Integer(val * 2))
    })
    .await
    .unwrap();

    let row = db
        .query_row("SELECT double(21)", ())
        .await
        .unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 42);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_backup() {
    let dir = tempfile::tempdir().unwrap();
    let src = Connection::open_in_memory().await.unwrap();
    src.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (1, 'alice');",
    )
    .await
    .unwrap();

    let backup_path = dir.path().join("backup.db");
    src.backup(&backup_path).await.unwrap();
    src.close().await.unwrap();

    // Verify backup.
    let dst = Connection::open(&backup_path).await.unwrap();
    let rows = dst.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "alice");
    dst.close().await.unwrap();
}

#[tokio::test]
async fn test_dump() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (1, 'alice');
         INSERT INTO t VALUES (2, 'bob');",
    )
    .await
    .unwrap();

    let dump = db.dump().await.unwrap();
    assert!(dump.contains("CREATE TABLE"));
    assert!(dump.contains("INSERT INTO"));
    assert!(dump.contains("alice"));
    assert!(dump.contains("bob"));
    assert!(dump.starts_with("BEGIN TRANSACTION;"));
    assert!(dump.ends_with("COMMIT;\n"));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_call_raw() {
    let db = Connection::open_in_memory().await.unwrap();

    let version: String = db
        .call_raw(|conn| {
            conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))
        })
        .await
        .unwrap();

    assert!(!version.is_empty());
    assert!(version.contains('.'));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_null_and_blob_values() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (a BLOB, b INTEGER)").await.unwrap();

    db.execute(
        "INSERT INTO t VALUES (?1, ?2)",
        vec![
            Value::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            Value::Null,
        ],
    )
    .await
    .unwrap();

    let row = db.query_row("SELECT a, b FROM t", ()).await.unwrap();
    let blob: Vec<u8> = row.get(0).unwrap();
    assert_eq!(blob, vec![0xDE, 0xAD, 0xBE, 0xEF]);
    assert_eq!(row.get_raw(1), Some(&Value::Null));

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_concurrent_reads() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script(
        "CREATE TABLE t (i INTEGER);
         INSERT INTO t VALUES (1);
         INSERT INTO t VALUES (2);
         INSERT INTO t VALUES (3);",
    )
    .await
    .unwrap();

    // Fire off multiple queries concurrently — they queue on the worker thread.
    let (r1, r2, r3) = tokio::join!(
        db.execute_fetchall("SELECT * FROM t WHERE i = 1", ()),
        db.execute_fetchall("SELECT * FROM t WHERE i = 2", ()),
        db.execute_fetchall("SELECT * FROM t WHERE i = 3", ()),
    );

    assert_eq!(r1.unwrap().len(), 1);
    assert_eq!(r2.unwrap().len(), 1);
    assert_eq!(r3.unwrap().len(), 1);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_error_propagation() {
    let db = Connection::open_in_memory().await.unwrap();

    // Table doesn't exist.
    let result = db.execute("INSERT INTO nonexistent VALUES (1)", ()).await;
    assert!(result.is_err());

    match result.unwrap_err() {
        raiosqlite::Error::Sqlite(_) => {}
        other => panic!("expected Sqlite error, got: {other}"),
    }

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_integrity_error() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();

    db.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();
    let result = db.execute("INSERT INTO t VALUES (1)", ()).await;
    assert!(result.is_err());

    let err = result.unwrap_err();
    assert!(err.sqlite_error_code().is_some());

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_drop_closes_connection() {
    // Just verify drop doesn't panic.
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();
    drop(db);
    // Worker thread should be signaled to stop.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
}

#[tokio::test]
async fn test_path() {
    let db = Connection::open_in_memory().await.unwrap();
    assert_eq!(db.path().to_str().unwrap(), ":memory:");
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_large_insert_and_stream() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (i INTEGER)").await.unwrap();

    // Insert 1000 rows.
    let param_sets: Vec<Vec<Value>> = (0..1000)
        .map(|i| vec![Value::Integer(i)])
        .collect();
    let total = db
        .execute_many("INSERT INTO t VALUES (?1)", param_sets)
        .await
        .unwrap();
    assert_eq!(total, 1000);

    // Stream them back.
    let mut stream = db.query_stream("SELECT i FROM t ORDER BY i", (), 64).await.unwrap();
    let rows = stream.collect_all().await.unwrap();
    assert_eq!(rows.len(), 1000);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 0);
    assert_eq!(rows[999].get::<i64>(0).unwrap(), 999);

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_params_macro_empty() {
    let db = Connection::open_in_memory().await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER DEFAULT 1)").await.unwrap();
    db.execute("INSERT INTO t DEFAULT VALUES", params![]).await.unwrap();
    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_open_with_flags() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("readonly.db");

    // Create database first.
    let db = Connection::open(&path).await.unwrap();
    db.execute_script("CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (1);")
        .await
        .unwrap();
    db.close().await.unwrap();

    // Reopen read-only.
    let db = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .await
        .unwrap();
    let rows = db.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);

    // Write should fail.
    let result = db.execute("INSERT INTO t VALUES (2)", ()).await;
    assert!(result.is_err());

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_multiple_connections() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("multi.db");

    let db1 = Connection::open(&path).await.unwrap();
    db1.enable_wal().await.unwrap();
    db1.execute_script("CREATE TABLE t (v INTEGER)").await.unwrap();
    db1.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();

    let db2 = Connection::open(&path).await.unwrap();
    let rows = db2.execute_fetchall("SELECT * FROM t", ()).await.unwrap();
    assert_eq!(rows.len(), 1);

    db1.close().await.unwrap();
    db2.close().await.unwrap();
}
