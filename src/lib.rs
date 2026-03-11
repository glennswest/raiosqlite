//! # raiosqlite
//!
//! Async SQLite for Rust — inspired by Python's
//! [aiosqlite](https://github.com/omnilib/aiosqlite).
//!
//! Bridges synchronous [rusqlite](https://docs.rs/rusqlite) to async Tokio
//! via a dedicated worker thread per connection, exactly like aiosqlite
//! bridges Python's `sqlite3` to `asyncio`.
//!
//! ## Architecture
//!
//! Each [`Connection`] spawns one background thread that owns the
//! `rusqlite::Connection`. All SQL operations are dispatched to this thread
//! via an unbounded channel and results are returned through oneshot channels.
//! This design:
//!
//! - Never blocks the Tokio runtime
//! - Preserves SQLite's single-writer threading model
//! - Delivers results via channels (no polling, unlike aiosqlite's 10ms sleep)
//!
//! ## Quick Start
//!
//! ```rust
//! use raiosqlite::{Connection, params};
//!
//! # async fn example() -> raiosqlite::Result<()> {
//! let db = Connection::open_in_memory().await?;
//!
//! db.execute_script("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await?;
//!
//! let id = db.execute_insert("INSERT INTO users (name) VALUES (?1)", params!["Alice"]).await?;
//!
//! let rows = db.execute_fetchall("SELECT id, name FROM users", ()).await?;
//! for row in &rows {
//!     let name: String = row.get(1)?;
//!     println!("user {}: {name}", row.get::<i64>(0)?);
//! }
//!
//! db.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Streaming Large Result Sets
//!
//! ```rust
//! use raiosqlite::{Connection, params};
//!
//! # async fn example() -> raiosqlite::Result<()> {
//! let db = Connection::open_in_memory().await?;
//! # db.execute_script("CREATE TABLE logs (msg TEXT)").await?;
//!
//! let mut stream = db.query_stream("SELECT msg FROM logs", (), 64).await?;
//! while let Some(row) = stream.next().await? {
//!     let msg: String = row.get(0)?;
//!     println!("{msg}");
//! }
//! # db.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Transactions
//!
//! ```rust
//! use raiosqlite::{Connection, TransactionBehavior, params};
//!
//! # async fn example() -> raiosqlite::Result<()> {
//! let db = Connection::open_in_memory().await?;
//! # db.execute_script("CREATE TABLE t (v INTEGER)").await?;
//!
//! // Automatic commit/rollback:
//! db.with_transaction(TransactionBehavior::Immediate, || async {
//!     db.execute("INSERT INTO t VALUES (?1)", params![42]).await?;
//!     Ok(())
//! }).await?;
//!
//! // Or manual control:
//! db.begin(TransactionBehavior::Deferred).await?;
//! db.execute("INSERT INTO t VALUES (?1)", params![99]).await?;
//! db.commit().await?;
//! # db.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Original Project
//!
//! This library is a Rust port of [aiosqlite](https://github.com/omnilib/aiosqlite)
//! by Amethyst Reese (MIT license). The core architecture — a dedicated worker
//! thread bridging sync SQLite to an async runtime — is preserved. The Rust
//! version improves on the original by using typed channels instead of polling,
//! adding streaming row iteration, and providing a `with_transaction` helper.

mod connection;
mod cursor;
mod error;

pub use connection::{Connection, IntoParams, IntoValue, RowStream, TransactionBehavior, into_value};
pub use cursor::RowData;
pub use error::{Error, Result};

// Re-export commonly needed rusqlite types.
pub use rusqlite::types::{FromSql, ToSql, Value};
pub use rusqlite::OpenFlags;
