use std::path::{Path, PathBuf};
use std::thread;

use rusqlite::OpenFlags;
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::cursor::RowData;
use crate::error::{Error, Result};

/// Type-erased operation sent to the worker thread.
type BoxedOp = Box<dyn FnOnce(&mut rusqlite::Connection) + Send + 'static>;

/// A message sent to the worker thread.
enum WorkerMsg {
    Op(BoxedOp),
    Stop,
}

/// Async SQLite connection.
///
/// All SQLite operations are dispatched to a dedicated worker thread via
/// a channel, mirroring [aiosqlite](https://github.com/omnilib/aiosqlite)'s
/// architecture. The worker thread processes operations sequentially, which
/// matches SQLite's single-writer threading model.
pub struct Connection {
    tx: mpsc::UnboundedSender<WorkerMsg>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
    path: PathBuf,
}

impl Connection {
    /// Open a database connection.
    ///
    /// The actual `rusqlite::Connection::open()` happens on the worker thread.
    /// This is equivalent to `aiosqlite.connect()`.
    pub async fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_flags(path, OpenFlags::default()).await
    }

    /// Open a database connection with custom flags.
    pub async fn open_with_flags<P: AsRef<Path>>(path: P, flags: OpenFlags) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let (tx, mut rx) = mpsc::unbounded_channel::<WorkerMsg>();

        let db_path = path.clone();
        let (ready_tx, ready_rx) = oneshot::channel::<std::result::Result<(), rusqlite::Error>>();

        let thread = thread::spawn(move || {
            let mut conn = match rusqlite::Connection::open_with_flags(&db_path, flags) {
                Ok(c) => {
                    let _ = ready_tx.send(Ok(()));
                    c
                }
                Err(e) => {
                    let _ = ready_tx.send(Err(e));
                    return;
                }
            };

            // Worker loop — process operations sequentially.
            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    WorkerMsg::Op(op) => op(&mut conn),
                    WorkerMsg::Stop => break,
                }
            }

            // Drain any remaining operations before exit.
            rx.close();
            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    WorkerMsg::Op(op) => op(&mut conn),
                    WorkerMsg::Stop => break,
                }
            }
        });

        ready_rx.await??;

        Ok(Connection {
            tx,
            thread: Mutex::new(Some(thread)),
            path,
        })
    }

    /// Open an in-memory database.
    pub async fn open_in_memory() -> Result<Self> {
        Self::open(":memory:").await
    }

    /// Send an operation to the worker thread and await the result.
    async fn call<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut rusqlite::Connection) -> std::result::Result<T, rusqlite::Error>
            + Send
            + 'static,
        T: Send + 'static,
    {
        let (resp_tx, resp_rx) = oneshot::channel();
        let op: BoxedOp = Box::new(move |conn| {
            let result = f(conn);
            let _ = resp_tx.send(result);
        });
        self.tx
            .send(WorkerMsg::Op(op))
            .map_err(|_| Error::ConnectionClosed)?;
        resp_rx.await?.map_err(Error::from)
    }

    // ─── Core SQL Methods ────────────────────────────────────────────

    /// Execute a SQL statement and return the number of rows changed.
    pub async fn execute<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
    ) -> Result<usize> {
        let sql = sql.into();
        let params = params.into_param_vec();
        self.call(move |conn| {
            let refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
            conn.execute(&sql, refs.as_slice())
        })
        .await
    }

    /// Execute a SQL statement and return the last insert rowid.
    ///
    /// This is equivalent to aiosqlite's `execute_insert()` — the INSERT
    /// and `last_insert_rowid()` happen atomically on the worker thread.
    pub async fn execute_insert<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
    ) -> Result<i64> {
        let sql = sql.into();
        let params = params.into_param_vec();
        self.call(move |conn| {
            let refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
            conn.execute(&sql, refs.as_slice())?;
            Ok(conn.last_insert_rowid())
        })
        .await
    }

    /// Execute a SQL statement, returning all result rows.
    ///
    /// This is equivalent to aiosqlite's `execute_fetchall()` — the query
    /// and fetch happen atomically in a single worker-thread call.
    pub async fn execute_fetchall<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
    ) -> Result<Vec<RowData>> {
        let sql = sql.into();
        let params = params.into_param_vec();
        self.call(move |conn| {
            let refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
            let mut stmt = conn.prepare(&sql)?;
            let col_count = stmt.column_count();
            let rows = stmt
                .query_map(refs.as_slice(), |row| RowData::from_row(row, col_count))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }

    /// Execute a SQL query, returning the first row or `None`.
    ///
    /// This is the equivalent of aiosqlite's cursor `fetchone()`. The query
    /// and fetch happen atomically in a single worker-thread call.
    pub async fn execute_fetchone<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
    ) -> Result<Option<RowData>> {
        let sql = sql.into();
        let params = params.into_param_vec();
        self.call(move |conn| {
            let refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
            let mut stmt = conn.prepare(&sql)?;
            let col_count = stmt.column_count();
            let mut rows = stmt.query(refs.as_slice())?;
            match rows.next()? {
                Some(row) => Ok(Some(RowData::from_row(row, col_count)?)),
                None => Ok(None),
            }
        })
        .await
    }

    /// Execute a SQL query, returning exactly one row.
    ///
    /// Returns an error if the query returns zero rows. Use `execute_fetchone`
    /// if you want an `Option` instead.
    pub async fn query_row<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
    ) -> Result<RowData> {
        let sql = sql.into();
        let params = params.into_param_vec();
        self.call(move |conn| {
            let refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
            let mut stmt = conn.prepare(&sql)?;
            let col_count = stmt.column_count();
            stmt.query_row(refs.as_slice(), |row| RowData::from_row(row, col_count))
        })
        .await
    }

    /// Execute a multi-statement SQL script.
    ///
    /// Equivalent to aiosqlite's `executescript()`.
    pub async fn execute_script<S: Into<String>>(&self, sql: S) -> Result<()> {
        let sql = sql.into();
        self.call(move |conn| conn.execute_batch(&sql)).await
    }

    /// Execute a statement with multiple parameter sets.
    ///
    /// Equivalent to aiosqlite's `executemany()`.
    pub async fn execute_many<S: Into<String>>(
        &self,
        sql: S,
        param_sets: Vec<Vec<rusqlite::types::Value>>,
    ) -> Result<usize> {
        let sql = sql.into();
        self.call(move |conn| {
            let mut total = 0usize;
            let mut stmt = conn.prepare(&sql)?;
            for params in &param_sets {
                let refs: Vec<&dyn rusqlite::types::ToSql> =
                    params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
                total += stmt.execute(refs.as_slice())?;
            }
            Ok(total)
        })
        .await
    }

    // ─── Streaming / Iteration ───────────────────────────────────────

    /// Execute a query and stream rows via an async channel.
    ///
    /// This is the Rust equivalent of aiosqlite's async iteration with
    /// chunked fetching, but uses Tokio channels for zero-polling delivery
    /// (aiosqlite polls with `asyncio.sleep(0.01)`).
    pub async fn query_stream<S: Into<String>>(
        &self,
        sql: S,
        params: impl IntoParams,
        buffer_size: usize,
    ) -> Result<RowStream> {
        let sql = sql.into();
        let params = params.into_param_vec();
        let buffer_size = buffer_size.max(1);
        let (row_tx, row_rx) = mpsc::channel(buffer_size);

        let (resp_tx, resp_rx) = oneshot::channel();
        let op: BoxedOp = Box::new(move |conn| {
            let result = (|| -> std::result::Result<(), rusqlite::Error> {
                let refs: Vec<&dyn rusqlite::types::ToSql> =
                    params.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
                let mut stmt = conn.prepare(&sql)?;
                let col_count = stmt.column_count();
                let mut rows = stmt.query(refs.as_slice())?;
                while let Some(row) = rows.next()? {
                    let data = RowData::from_row(row, col_count)?;
                    if row_tx.blocking_send(data).is_err() {
                        break; // receiver dropped
                    }
                }
                Ok(())
            })();
            let _ = resp_tx.send(result);
        });

        self.tx
            .send(WorkerMsg::Op(op))
            .map_err(|_| Error::ConnectionClosed)?;

        Ok(RowStream {
            rx: row_rx,
            completion: Some(resp_rx),
        })
    }

    // ─── Transaction Control ─────────────────────────────────────────

    /// Commit the current transaction.
    pub async fn commit(&self) -> Result<()> {
        self.execute_script("COMMIT").await
    }

    /// Roll back the current transaction.
    pub async fn rollback(&self) -> Result<()> {
        self.execute_script("ROLLBACK").await
    }

    /// Begin a transaction with the given behavior.
    pub async fn begin(&self, behavior: TransactionBehavior) -> Result<()> {
        let sql = match behavior {
            TransactionBehavior::Deferred => "BEGIN DEFERRED",
            TransactionBehavior::Immediate => "BEGIN IMMEDIATE",
            TransactionBehavior::Exclusive => "BEGIN EXCLUSIVE",
        };
        self.execute_script(sql).await
    }

    /// Execute a closure within a transaction.
    ///
    /// The transaction is committed on success, rolled back on error.
    /// This is a higher-level API than aiosqlite, which has no transaction
    /// context manager.
    pub async fn with_transaction<F, Fut, T>(&self, behavior: TransactionBehavior, f: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.begin(behavior).await?;
        match f().await {
            Ok(val) => {
                self.commit().await?;
                Ok(val)
            }
            Err(e) => {
                let _ = self.rollback().await;
                Err(e)
            }
        }
    }

    /// Check if the connection is in autocommit mode (no active transaction).
    pub async fn is_autocommit(&self) -> Result<bool> {
        self.call(|conn| Ok(conn.is_autocommit())).await
    }

    // ─── Configuration ───────────────────────────────────────────────

    /// Execute a PRAGMA and return its value.
    pub async fn pragma_query_value<S: Into<String>>(
        &self,
        pragma: S,
    ) -> Result<Option<String>> {
        let pragma = pragma.into();
        self.call(move |conn| {
            let mut stmt = conn.prepare(&format!("PRAGMA {pragma}"))?;
            let mut rows = stmt.query([])?;
            match rows.next()? {
                Some(row) => {
                    let val: rusqlite::types::Value = row.get(0)?;
                    let s = match val {
                        rusqlite::types::Value::Null => return Ok(None),
                        rusqlite::types::Value::Integer(n) => n.to_string(),
                        rusqlite::types::Value::Real(f) => f.to_string(),
                        rusqlite::types::Value::Text(s) => s,
                        rusqlite::types::Value::Blob(_) => return Ok(None),
                    };
                    Ok(Some(s))
                }
                None => Ok(None),
            }
        })
        .await
    }

    /// Set a PRAGMA value.
    pub async fn pragma_update<S: Into<String>>(
        &self,
        pragma: S,
        value: S,
    ) -> Result<()> {
        let pragma = pragma.into();
        let value = value.into();
        self.call(move |conn| conn.execute_batch(&format!("PRAGMA {pragma} = {value}")))
            .await
    }

    /// Enable WAL journal mode.
    pub async fn enable_wal(&self) -> Result<()> {
        self.pragma_update("journal_mode", "WAL").await
    }

    /// Set the busy timeout in milliseconds.
    pub async fn busy_timeout(&self, ms: u32) -> Result<()> {
        self.call(move |conn| {
            conn.busy_timeout(std::time::Duration::from_millis(ms as u64))
        })
        .await
    }

    /// Register a custom scalar SQL function.
    pub async fn create_scalar_function<F>(
        &self,
        name: String,
        n_args: i32,
        deterministic: bool,
        func: F,
    ) -> Result<()>
    where
        F: Fn(&rusqlite::functions::Context<'_>) -> rusqlite::Result<rusqlite::types::Value>
            + Send
            + 'static,
    {
        let flags = if deterministic {
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
                | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC
        } else {
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
        };
        self.call(move |conn| {
            conn.create_scalar_function(&name, n_args, flags, move |ctx| func(ctx))
        })
        .await
    }

    // ─── Backup ──────────────────────────────────────────────────────

    /// Backup this database to a file.
    ///
    /// Equivalent to aiosqlite's `backup()`.
    pub async fn backup<P: AsRef<Path>>(&self, dest: P) -> Result<()> {
        let dest = dest.as_ref().to_path_buf();
        self.call(move |conn| {
            let mut dst = rusqlite::Connection::open(&dest)?;
            let backup = rusqlite::backup::Backup::new(conn, &mut dst)?;
            backup.run_to_completion(100, std::time::Duration::from_millis(250), None)
        })
        .await
    }

    /// Dump the database as SQL statements.
    ///
    /// Returns the full SQL dump as a string. This is the Rust equivalent of
    /// aiosqlite's `iterdump()`.
    pub async fn dump(&self) -> Result<String> {
        self.call(|conn| {
            let mut dump = String::new();

            let mut stmt = conn.prepare(
                "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY \
                 CASE type WHEN 'table' THEN 1 WHEN 'index' THEN 2 ELSE 3 END",
            )?;
            let schemas: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<_, _>>()?;

            dump.push_str("BEGIN TRANSACTION;\n");
            for schema in &schemas {
                dump.push_str(schema);
                dump.push_str(";\n");
            }

            let mut tables_stmt = conn.prepare(
                "SELECT name FROM sqlite_master WHERE type='table' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )?;
            let tables: Vec<String> = tables_stmt
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<_, _>>()?;

            for table in &tables {
                let mut data_stmt = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let col_count = data_stmt.column_count();
                let mut rows = data_stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let mut values = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let val: rusqlite::types::Value = row.get(i)?;
                        values.push(match val {
                            rusqlite::types::Value::Null => "NULL".to_string(),
                            rusqlite::types::Value::Integer(n) => n.to_string(),
                            rusqlite::types::Value::Real(f) => f.to_string(),
                            rusqlite::types::Value::Text(s) => {
                                format!("'{}'", s.replace('\'', "''"))
                            }
                            rusqlite::types::Value::Blob(b) => {
                                format!("X'{}'", hex_encode(&b))
                            }
                        });
                    }
                    dump.push_str(&format!(
                        "INSERT INTO \"{table}\" VALUES({});\n",
                        values.join(",")
                    ));
                }
            }
            dump.push_str("COMMIT;\n");
            Ok(dump)
        })
        .await
    }

    // ─── Raw Access ──────────────────────────────────────────────────

    /// Run an arbitrary closure on the underlying `rusqlite::Connection`.
    ///
    /// This is the escape hatch for any rusqlite feature not directly
    /// exposed by raiosqlite.
    pub async fn call_raw<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut rusqlite::Connection) -> std::result::Result<T, rusqlite::Error>
            + Send
            + 'static,
        T: Send + 'static,
    {
        self.call(f).await
    }

    // ─── Lifecycle ───────────────────────────────────────────────────

    /// Close the connection.
    ///
    /// All queued operations will complete before the connection is closed.
    /// This is idempotent — calling it multiple times is safe.
    pub async fn close(self) -> Result<()> {
        // Signal the worker to stop. It will drain remaining ops first.
        let _ = self.tx.send(WorkerMsg::Stop);

        // Wait for the worker thread to finish.
        let handle = self.thread.lock().await.take();
        if let Some(handle) = handle {
            handle
                .join()
                .map_err(|_| Error::WorkerGone("worker thread panicked".into()))?;
        }
        Ok(())
    }

    /// Get the database path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Best-effort: signal the worker to stop.
        let _ = self.tx.send(WorkerMsg::Stop);
    }
}

/// Transaction behavior for `begin()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionBehavior {
    Deferred,
    Immediate,
    Exclusive,
}

/// Async stream of rows from `query_stream()`.
pub struct RowStream {
    rx: mpsc::Receiver<RowData>,
    completion: Option<oneshot::Receiver<std::result::Result<(), rusqlite::Error>>>,
}

impl RowStream {
    /// Receive the next row, or `None` when the query is complete.
    pub async fn next(&mut self) -> Result<Option<RowData>> {
        match self.rx.recv().await {
            Some(row) => Ok(Some(row)),
            None => {
                // Channel closed — check if the query succeeded.
                if let Some(rx) = self.completion.take() {
                    rx.await??;
                }
                Ok(None)
            }
        }
    }

    /// Collect all remaining rows.
    pub async fn collect_all(&mut self) -> Result<Vec<RowData>> {
        let mut rows = Vec::new();
        while let Some(row) = self.next().await? {
            rows.push(row);
        }
        Ok(rows)
    }
}

// ─── Parameter Helpers ───────────────────────────────────────────────

/// Trait for types that can be converted to SQL parameters.
///
/// Implemented for `()` (no params), `Vec<Value>`, arrays of `Value`,
/// and tuples of `ToSql` types.
pub trait IntoParams: Send + 'static {
    fn into_param_vec(self) -> Vec<rusqlite::types::Value>;
}

impl IntoParams for () {
    fn into_param_vec(self) -> Vec<rusqlite::types::Value> {
        Vec::new()
    }
}

impl IntoParams for Vec<rusqlite::types::Value> {
    fn into_param_vec(self) -> Vec<rusqlite::types::Value> {
        self
    }
}

impl<const N: usize> IntoParams for [rusqlite::types::Value; N] {
    fn into_param_vec(self) -> Vec<rusqlite::types::Value> {
        self.into()
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// Macro to create SQL parameters from heterogeneous types.
///
/// Converts each argument to `rusqlite::types::Value`. Supports `i32`, `i64`,
/// `f64`, `&str`, `String`, `bool`, `Vec<u8>`, and `Option<T>`.
///
/// # Examples
///
/// ```
/// use raiosqlite::params;
///
/// let p = params![1, "hello", 3.14];
/// ```
#[macro_export]
macro_rules! params {
    () => { () };
    ($($param:expr),+ $(,)?) => {
        vec![
            $($crate::into_value($param)),+
        ]
    };
}

/// Convert a value into a `rusqlite::types::Value`.
///
/// This is used by the `params!` macro. Not intended for direct use.
#[doc(hidden)]
pub fn into_value(v: impl IntoValue) -> rusqlite::types::Value {
    v.into_value()
}

/// Trait for converting Rust types to SQLite values. Used by the `params!` macro.
#[doc(hidden)]
pub trait IntoValue {
    fn into_value(self) -> rusqlite::types::Value;
}

impl IntoValue for i32 {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Integer(self as i64)
    }
}

impl IntoValue for i64 {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Integer(self)
    }
}

impl IntoValue for f64 {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Real(self)
    }
}

impl IntoValue for &str {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Text(self.to_string())
    }
}

impl IntoValue for String {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Text(self)
    }
}

impl IntoValue for bool {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Integer(self as i64)
    }
}

impl IntoValue for Vec<u8> {
    fn into_value(self) -> rusqlite::types::Value {
        rusqlite::types::Value::Blob(self)
    }
}

impl IntoValue for rusqlite::types::Value {
    fn into_value(self) -> rusqlite::types::Value {
        self
    }
}

impl<T: IntoValue> IntoValue for Option<T> {
    fn into_value(self) -> rusqlite::types::Value {
        match self {
            Some(v) => v.into_value(),
            None => rusqlite::types::Value::Null,
        }
    }
}
