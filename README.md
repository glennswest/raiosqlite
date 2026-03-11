# raiosqlite

Async SQLite for Rust — a port of Python's [aiosqlite](https://github.com/omnilib/aiosqlite).

Bridges synchronous [rusqlite](https://docs.rs/rusqlite) to async [Tokio](https://tokio.rs) via a dedicated worker thread per connection, exactly like aiosqlite bridges Python's `sqlite3` to `asyncio`.

## Architecture

```
Your async code                    Worker thread
─────────────                      ─────────────
await db.execute(sql)
    │
    ├─ create oneshot channel
    ├─ box closure + send via mpsc ──→ recv from channel
    ├─ await oneshot response          │
    │                                  ├─ call rusqlite synchronously
    │                                  ├─ send result via oneshot ──→ future resolves
    │                                  │
    ▼                                  ▼
result returned                    next operation...
```

Each `Connection` spawns **one background `std::thread`** that owns the `rusqlite::Connection`. Operations are dispatched via an unbounded `mpsc` channel and results returned through `oneshot` channels. This gives:

- **Zero event-loop blocking** — all SQLite I/O stays off the Tokio runtime
- **Sequential execution** — matches SQLite's single-writer model
- **Channel-based delivery** — no polling (aiosqlite polls with 10ms `asyncio.sleep`)
- **Clean shutdown** — queued operations drain before the connection closes

## Quick Start

```rust
use raiosqlite::{Connection, params};

#[tokio::main]
async fn main() -> raiosqlite::Result<()> {
    let db = Connection::open("my.db").await?;

    db.execute_script("
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT
        )
    ").await?;

    let id = db.execute_insert(
        "INSERT INTO users (name, email) VALUES (?1, ?2)",
        params!["Alice", "alice@example.com"],
    ).await?;
    println!("inserted user with id: {id}");

    let rows = db.execute_fetchall(
        "SELECT id, name, email FROM users",
        (),
    ).await?;

    for row in &rows {
        println!(
            "user {}: {} ({})",
            row.get::<i64>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
        );
    }

    db.close().await?;
    Ok(())
}
```

## Features

### Core SQL Operations

| Method | Description | aiosqlite equivalent |
|--------|-------------|---------------------|
| `execute(sql, params)` | Execute SQL, return rows changed | `execute()` |
| `execute_insert(sql, params)` | Insert and return rowid atomically | `execute_insert()` |
| `execute_fetchall(sql, params)` | Query and fetch all rows atomically | `execute_fetchall()` |
| `execute_fetchone(sql, params)` | Query and fetch first row (or None) | cursor `fetchone()` |
| `query_row(sql, params)` | Query exactly one row (error if none) | — |
| `execute_script(sql)` | Execute multi-statement SQL | `executescript()` |
| `execute_many(sql, params)` | Execute with multiple param sets | `executemany()` |

### Streaming Results

For large result sets, `query_stream` delivers rows through a bounded Tokio channel — backpressure-aware and zero-copy across the thread boundary:

```rust
let mut stream = db.query_stream("SELECT * FROM big_table", (), 64).await?;
while let Some(row) = stream.next().await? {
    process(row);
}
```

### Transactions

Manual control:

```rust
db.begin(TransactionBehavior::Immediate).await?;
db.execute("INSERT INTO t VALUES (?1)", params![42]).await?;
db.commit().await?;
```

Automatic commit/rollback (not available in aiosqlite):

```rust
db.with_transaction(TransactionBehavior::Immediate, || async {
    db.execute("INSERT INTO t VALUES (?1)", params![1]).await?;
    db.execute("INSERT INTO t VALUES (?1)", params![2]).await?;
    Ok(())
}).await?;
// Committed on Ok, rolled back on Err
```

### Configuration

```rust
db.enable_wal().await?;
db.busy_timeout(5000).await?;
db.pragma_update("synchronous", "NORMAL").await?;

let journal = db.pragma_query_value("journal_mode").await?;
```

### Custom Functions

```rust
use raiosqlite::Value;

db.create_scalar_function("double".into(), 1, true, |ctx| {
    let val = ctx.get::<i64>(0)?;
    Ok(Value::Integer(val * 2))
}).await?;

let row = db.query_row("SELECT double(21)", ()).await?;
assert_eq!(row.get::<i64>(0)?, 42);
```

### Backup & Dump

```rust
// Online backup to file
db.backup("backup.db").await?;

// SQL dump (like sqlite3 .dump)
let sql = db.dump().await?;
```

### Raw Access

For any rusqlite feature not directly exposed:

```rust
let version: String = db.call_raw(|conn| {
    conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))
}).await?;
```

## Row Data Access

Since rows cross the thread boundary, data is extracted into owned `RowData` values:

```rust
let row = db.query_row("SELECT id, name FROM users WHERE id = 1", ()).await?;

// By index (type-safe)
let id: i64 = row.get(0)?;
let name: String = row.get(1)?;

// By column name
let name: String = row.get_by_name("name")?;

// Index operator (returns raw Value)
let val = &row["name"];

// Column metadata
let cols = row.column_names(); // ["id", "name"]
```

## Parameters

The `params!` macro accepts mixed types:

```rust
params![42, "hello", 3.14, true, None::<i64>]
```

Supported types: `i32`, `i64`, `f64`, `&str`, `String`, `bool`, `Vec<u8>`, `Value`, `Option<T>`.

For no parameters, use `()`:

```rust
db.execute_fetchall("SELECT * FROM t", ()).await?;
```

## Comparison with aiosqlite

| Feature | aiosqlite (Python) | raiosqlite (Rust) |
|---------|-------------------|-------------------|
| Threading model | Dedicated thread per connection | Same |
| Operation dispatch | `queue.SimpleQueue` | `tokio::mpsc::unbounded_channel` |
| Result delivery | `call_soon_threadsafe` + Future | `tokio::oneshot` channel |
| Async iteration | `fetchmany` polling (10ms sleep) | Bounded `mpsc` channel (zero-polling) |
| Transaction helper | None | `with_transaction()` |
| Row type | `sqlite3.Row` (borrows statement) | `RowData` (owned, thread-safe) |
| Error propagation | Exception via Future | `Result<T, Error>` via channel |
| Custom functions | `create_function` | `create_scalar_function` |
| Connection pooling | None | None (use `deadpool` or similar) |

## Original Project

This is a Rust port of **[aiosqlite](https://github.com/omnilib/aiosqlite)** by Amethyst Reese, licensed under MIT. The core architecture — a dedicated worker thread per connection bridging sync SQLite to an async runtime — is preserved from the original. The Rust version improves on the original with typed channels, backpressure-aware streaming, and a transaction context helper.

## License

MIT
