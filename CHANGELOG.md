# Changelog

## [v0.1.0] — 2026-03-11

### Added
- Initial release — Rust port of [aiosqlite](https://github.com/omnilib/aiosqlite)
- `Connection` with dedicated worker thread per connection
- Core SQL: `execute`, `execute_insert`, `execute_fetchall`, `execute_fetchone`, `query_row`, `execute_script`, `execute_many`
- `query_stream` for backpressure-aware row streaming via bounded Tokio channels
- Transaction support: `begin`/`commit`/`rollback` + `with_transaction` helper
- `RowData` with typed access by index and column name
- `params!` macro for ergonomic parameter construction
- PRAGMA helpers: `pragma_query_value`, `pragma_update`, `enable_wal`, `busy_timeout`
- Custom scalar SQL functions via `create_scalar_function`
- Database backup and SQL dump
- `call_raw` escape hatch for direct rusqlite access
- `OpenFlags` support for read-only and custom connection modes
- 34 integration tests + 4 doc-tests
