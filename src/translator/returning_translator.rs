use crate::PgSqliteError;
use regex::Regex;
use once_cell::sync::Lazy;

// Pre-compiled regex patterns
static INSERT_TABLE_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)INSERT\s+INTO\s+([^\s(]+)").unwrap()
});

static UPDATE_TABLE_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)UPDATE\s+([^\s]+)").unwrap()
});

static DELETE_TABLE_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)DELETE\s+FROM\s+([^\s]+)").unwrap()
});

static WHERE_CLAUSE_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)\sWHERE\s+(.+?)(?:\s+RETURNING|$)").unwrap()
});

static UPDATE_WHERE_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)WHERE\s+(.+?)(?:\s+RETURNING|$)").unwrap()
});

/// Translates PostgreSQL RETURNING clause to SQLite-compatible operations
pub struct ReturningTranslator;

impl ReturningTranslator {
    fn find_returning_keyword(sql: &str) -> Option<usize> {
        let bytes = sql.as_bytes();
        let mut i = 0usize;
        let mut in_single = false;
        let mut in_double = false;
        let mut in_line_comment = false;
        let mut in_block_comment = false;
        while i < bytes.len() {
            let b = bytes[i];
            let next = bytes.get(i + 1).copied();
            if in_line_comment {
                if b == b'\n' {
                    in_line_comment = false;
                }
                i += 1;
                continue;
            }
            if in_block_comment {
                if b == b'*' && next == Some(b'/') {
                    in_block_comment = false;
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
            if in_single {
                if b == b'\'' {
                    if next == Some(b'\'') {
                        i += 2;
                    } else {
                        in_single = false;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
                continue;
            }
            if in_double {
                if b == b'"' {
                    if next == Some(b'"') {
                        i += 2;
                    } else {
                        in_double = false;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
                continue;
            }
            if b == b'-' && next == Some(b'-') {
                in_line_comment = true;
                i += 2;
                continue;
            }
            if b == b'/' && next == Some(b'*') {
                in_block_comment = true;
                i += 2;
                continue;
            }
            if b == b'\'' {
                in_single = true;
                i += 1;
                continue;
            }
            if b == b'"' {
                in_double = true;
                i += 1;
                continue;
            }
            if i + 9 <= bytes.len()
                && bytes[i..i + 9].eq_ignore_ascii_case(b"returning")
            {
                let prev_boundary = i == 0
                    || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                let after = i + 9;
                let next_boundary = after == bytes.len()
                    || !(bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_');
                if prev_boundary && next_boundary {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    /// Check if a query contains a RETURNING clause
    pub fn has_returning_clause(sql: &str) -> bool {
        Self::find_returning_keyword(sql).is_some()
    }
    
    fn rewrite_qualified_wildcards(returning_clause: &str) -> String {
        let mut items = Vec::new();
        let mut start = 0usize;
        let mut depth = 0i32;
        let mut in_single = false;
        let mut in_double = false;
        let chars: Vec<(usize, char)> = returning_clause.char_indices().collect();
        let mut index = 0usize;
        while index < chars.len() {
            let (byte_pos, ch) = chars[index];
            if in_single {
                if ch == '\'' {
                    if chars.get(index + 1).is_some_and(|(_, next)| *next == '\'') {
                        index += 2;
                        continue;
                    }
                    in_single = false;
                }
            } else if in_double {
                if ch == '"' {
                    if chars.get(index + 1).is_some_and(|(_, next)| *next == '"') {
                        index += 2;
                        continue;
                    }
                    in_double = false;
                }
            } else {
                match ch {
                    '\'' => in_single = true,
                    '"' => in_double = true,
                    '(' => depth += 1,
                    ')' => depth -= 1,
                    ',' if depth == 0 => {
                        items.push(&returning_clause[start..byte_pos]);
                        start = byte_pos + 1;
                    }
                    _ => {}
                }
            }
            index += 1;
        }
        items.push(&returning_clause[start..]);
        items
            .into_iter()
            .map(|item| {
                let trimmed = item.trim();
                if trimmed
                    .rsplit_once('.')
                    .is_some_and(|(_, column)| column.trim() == "*")
                {
                    "*".to_string()
                } else {
                    trimmed.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Extract RETURNING clause from a query
    pub fn extract_returning_clause(sql: &str) -> Option<(String, String)> {
        let pos = Self::find_returning_keyword(sql)?;
        let base_query = sql[..pos].trim().to_string();
        let returning_clause = sql[pos + "returning".len()..].trim();
        Some((
            base_query,
            Self::rewrite_qualified_wildcards(returning_clause),
        ))
    }
    
    /// Generate follow-up SELECT for INSERT with RETURNING
    pub fn generate_insert_returning_query(
        table_name: &str,
        returning_columns: &str,
        rowid: i64,
    ) -> String {
        format!("SELECT {returning_columns} FROM {table_name} WHERE rowid = {rowid}")
    }
    
    /// Extract table name from INSERT statement
    pub fn extract_table_from_insert(sql: &str) -> Option<String> {
        if let Some(captures) = INSERT_TABLE_REGEX.captures(sql) {
            Some(captures.get(1)?.as_str().to_string())
        } else {
            None
        }
    }
    
    /// Extract table name from UPDATE statement
    pub fn extract_table_from_update(sql: &str) -> Option<String> {
        if let Some(captures) = UPDATE_TABLE_REGEX.captures(sql) {
            Some(captures.get(1)?.as_str().to_string())
        } else {
            None
        }
    }
    
    /// Extract table name from DELETE statement
    pub fn extract_table_from_delete(sql: &str) -> Option<String> {
        if let Some(captures) = DELETE_TABLE_REGEX.captures(sql) {
            Some(captures.get(1)?.as_str().to_string())
        } else {
            None
        }
    }
    
    /// Extract WHERE clause from a query
    pub fn extract_where_clause(sql: &str) -> String {
        if let Some(captures) = WHERE_CLAUSE_REGEX.captures(sql) {
            format!("WHERE {}", captures.get(1).map(|m| m.as_str()).unwrap_or("1=1"))
        } else {
            String::new()
        }
    }
    
    /// Generate a query to capture affected rows before UPDATE/DELETE
    pub fn generate_capture_query(
        sql: &str,
        table_name: &str,
        returning_columns: &str,
    ) -> Result<String, PgSqliteError> {
        let upper_sql = sql.to_uppercase();
        
        if upper_sql.starts_with("UPDATE") {
            // Extract WHERE clause from UPDATE
            let where_clause = UPDATE_WHERE_REGEX.captures(sql)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str())
                .unwrap_or("1=1");
            
            Ok(format!("SELECT rowid, {returning_columns} FROM {table_name} WHERE {where_clause}"))
        } else if upper_sql.starts_with("DELETE") {
            // Extract WHERE clause from DELETE
            let where_clause = UPDATE_WHERE_REGEX.captures(sql)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str())
                .unwrap_or("1=1");
            
            Ok(format!("SELECT rowid, {returning_columns} FROM {table_name} WHERE {where_clause}"))
        } else {
            Err(PgSqliteError::Protocol("Unsupported operation for RETURNING".to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_has_returning_clause() {
        assert!(ReturningTranslator::has_returning_clause("INSERT INTO users (name) VALUES ('John') RETURNING id"));
        assert!(ReturningTranslator::has_returning_clause("UPDATE users SET name = 'Jane' WHERE id = 1 returning *"));
        assert!(!ReturningTranslator::has_returning_clause("INSERT INTO users (name) VALUES ('John')"));
    }
    
    #[test]
    fn test_extract_returning_clause() {
        let (base, returning) = ReturningTranslator::extract_returning_clause(
            "INSERT INTO users (name) VALUES ('John') RETURNING id, name"
        ).unwrap();
        assert_eq!(base, "INSERT INTO users (name) VALUES ('John')");
        assert_eq!(returning, "id, name");
    }
    
    #[test]
    fn test_extract_table_names() {
        assert_eq!(
            ReturningTranslator::extract_table_from_insert("INSERT INTO users (name) VALUES ('John')"),
            Some("users".to_string())
        );
        
        assert_eq!(
            ReturningTranslator::extract_table_from_update("UPDATE users SET name = 'Jane' WHERE id = 1"),
            Some("users".to_string())
        );
        
        assert_eq!(
            ReturningTranslator::extract_table_from_delete("DELETE FROM users WHERE id = 1"),
            Some("users".to_string())
        );
    }
    
    #[test]
    fn test_generate_capture_query() {
        let capture = ReturningTranslator::generate_capture_query(
            "UPDATE users SET name = 'Jane' WHERE id = 1 RETURNING *",
            "users",
            "*"
        ).unwrap();
        assert_eq!(capture, "SELECT rowid, * FROM users WHERE id = 1");
    }
}