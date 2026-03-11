/// Row data extracted from SQLite queries.
///
/// Since rusqlite's `Row` borrows from the statement, we must extract values
/// before crossing the thread boundary. `RowData` holds owned column values.
#[derive(Debug, Clone)]
pub struct RowData {
    pub(crate) columns: Vec<String>,
    pub(crate) values: Vec<rusqlite::types::Value>,
}

impl RowData {
    /// Create RowData by extracting all columns from a rusqlite Row.
    pub(crate) fn from_row(row: &rusqlite::Row<'_>, col_count: usize) -> rusqlite::Result<Self> {
        let mut columns = Vec::with_capacity(col_count);
        let mut values = Vec::with_capacity(col_count);
        for i in 0..col_count {
            columns.push(
                row.as_ref()
                    .column_name(i)
                    .unwrap_or("")
                    .to_string(),
            );
            values.push(row.get::<_, rusqlite::types::Value>(i)?);
        }
        Ok(RowData { columns, values })
    }

    /// Number of columns.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the row is empty.
    pub fn is_empty(&self) -> bool {
        self.values.len() == 0
    }

    /// Get a value by column index.
    pub fn get<T: rusqlite::types::FromSql>(&self, idx: usize) -> crate::Result<T> {
        let val = self.values.get(idx).ok_or_else(|| {
            crate::Error::Sqlite(rusqlite::Error::InvalidColumnIndex(idx))
        })?;
        T::column_result(val.into())
            .map_err(|e| crate::Error::Sqlite(rusqlite::Error::FromSqlConversionFailure(
                idx,
                rusqlite::types::Type::Null,
                Box::new(e),
            )))
    }

    /// Get a value by column name.
    pub fn get_by_name<T: rusqlite::types::FromSql>(&self, name: &str) -> crate::Result<T> {
        let idx = self
            .columns
            .iter()
            .position(|c| c == name)
            .ok_or_else(|| {
                crate::Error::Sqlite(rusqlite::Error::InvalidColumnName(name.to_string()))
            })?;
        self.get(idx)
    }

    /// Get the raw Value by index.
    pub fn get_raw(&self, idx: usize) -> Option<&rusqlite::types::Value> {
        self.values.get(idx)
    }

    /// Get column names.
    pub fn column_names(&self) -> &[String] {
        &self.columns
    }
}

impl std::ops::Index<usize> for RowData {
    type Output = rusqlite::types::Value;

    fn index(&self, idx: usize) -> &Self::Output {
        &self.values[idx]
    }
}

impl std::ops::Index<&str> for RowData {
    type Output = rusqlite::types::Value;

    fn index(&self, name: &str) -> &Self::Output {
        let idx = self
            .columns
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("no column named '{name}'"));
        &self.values[idx]
    }
}
