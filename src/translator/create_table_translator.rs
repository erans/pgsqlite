use regex::Regex;
use std::collections::HashMap;
use crate::metadata::{TypeMapping, EnumMetadata};
use crate::types::TypeMapper;
use crate::PgSqliteError;
use rusqlite::Connection;
use once_cell::sync::Lazy;

// Pre-compiled regex patterns
static CREATE_TABLE_REGEX: Lazy<Result<Regex, regex::Error>> = Lazy::new(|| {
    // Updated regex to handle quoted table names like "django_migrations"
    Regex::new(r#"(?is)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"((?:""|[^"])+)"|(\w+))\s*\("#)
});

static CREATE_TABLE_AS_REGEX: Lazy<Result<Regex, regex::Error>> = Lazy::new(|| {
    Regex::new(r#"(?is)^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"((?:""|[^"])+)"|(\w+))\s+(.*)$"#)
});

/// Find the closing parenthesis matching the `(` at `open_index`.
fn find_matching_paren(sql: &str, open_index: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = sql[open_index..].char_indices().peekable();

    while let Some((offset, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        if ch == '-' && chars.peek().is_some_and(|(_, next)| *next == '-') {
            chars.next();
            for (_, comment_ch) in chars.by_ref() {
                if comment_ch == '\n' {
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek().is_some_and(|(_, next)| *next == '*') {
            chars.next();
            let mut previous = '\0';
            for (_, comment_ch) in chars.by_ref() {
                if previous == '*' && comment_ch == '/' {
                    break;
                }
                previous = comment_ch;
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(open_index + offset);
                }
            }
            _ => {}
        }
    }

    None
}

/// Split a comma-separated column list at top level, respecting parentheses
/// and quoted identifiers/strings.
fn split_top_level_commas(value: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut chars = value.chars().peekable();

    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            current.push(ch);
            if ch == q {
                if chars.peek() == Some(&q) {
                    current.push(chars.next().unwrap());
                } else {
                    quote = None;
                }
            }
            continue;
        }

        if ch == '-' && chars.peek() == Some(&'-') {
            chars.next();
            for c in chars.by_ref() {
                if c == '\n' {
                    break;
                }
            }
            if current.chars().last().is_some_and(|c| !c.is_whitespace()) {
                current.push(' ');
            }
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            chars.next();
            let mut previous = '\0';
            for c in chars.by_ref() {
                if previous == '*' && c == '/' {
                    break;
                }
                previous = c;
            }
            if current.chars().last().is_some_and(|c| !c.is_whitespace()) {
                current.push(' ');
            }
            continue;
        }

        match ch {
            '\'' | '"' => {
                quote = Some(ch);
                current.push(ch);
            }
            '(' => {
                depth += 1;
                current.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(ch),
        }
    }

    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
}

fn extract_column_name(column_def: &str) -> Option<String> {
    let trimmed = column_def.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('\'') {
        return None;
    }
    if trimmed.starts_with('"') {
        let mut chars = trimmed.char_indices().peekable();
        chars.next();
        while let Some((offset, ch)) = chars.next() {
            if ch == '"' {
                if chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    return Some(trimmed[..=offset].to_string());
                }
            }
        }
        return None;
    }
    let end = trimmed
        .find(|c: char| c.is_whitespace() || c == '(')
        .unwrap_or(trimmed.len());
    let name = trimmed[..end].trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// `CREATE TABLE t (a, b) AS SELECT ...` is valid PostgreSQL but SQLite
/// rejects a column list combined with `AS SELECT`. Wrap the query in a CTE
/// carrying the explicit column names, then create the table from that CTE;
/// SQLite preserves the SELECT's inferred column types through the CTE.
/// Find the top-level `AS` clause that starts a CTAS query, skipping quoted
/// strings and parenthesized storage options.
fn find_ctas_query(tail: &str) -> Option<&str> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut previous: Option<char> = None;
    let mut chars = tail.char_indices().peekable();

    while let Some((offset, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            previous = Some(ch);
            continue;
        }

        if ch == '-' && chars.peek().is_some_and(|(_, next)| *next == '-') {
            chars.next();
            for (_, comment_ch) in chars.by_ref() {
                if comment_ch == '\n' {
                    break;
                }
            }
            previous = Some(' ');
            continue;
        }
        if ch == '/' && chars.peek().is_some_and(|(_, next)| *next == '*') {
            chars.next();
            let mut comment_previous = '\0';
            for (_, comment_ch) in chars.by_ref() {
                if comment_previous == '*' && comment_ch == '/' {
                    break;
                }
                comment_previous = comment_ch;
            }
            previous = Some(' ');
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            'A' | 'a' if depth == 0
                && previous.is_none_or(|p| !(p.is_alphanumeric() || p == '_' || p == '$')) =>
            {
                let rest = &tail[offset..];
                if rest.len() >= 2
                    && rest.as_bytes()[..2].eq_ignore_ascii_case(b"AS")
                    && (rest[2..]
                        .chars()
                        .next()
                        .is_some_and(|next| next.is_whitespace() || next == '(')
                        || rest[2..].starts_with("--")
                        || rest[2..].starts_with("/*"))
                {
                    return Some(rest[2..].trim());
                }
            }
            _ => {}
        }
        previous = Some(ch);
    }

    None
}

fn split_trailing_comments(query: &str) -> (&str, &str) {
    let mut quote: Option<char> = None;
    let mut last_code_end = 0usize;
    let mut chars = query.char_indices().peekable();

    while let Some((offset, ch)) = chars.next() {
        if let Some(q) = quote {
            last_code_end = offset + ch.len_utf8();
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    let (next_offset, next_char) = chars.next().unwrap();
                    last_code_end = next_offset + next_char.len_utf8();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        if ch == '-' && chars.peek().is_some_and(|(_, next)| *next == '-') {
            chars.next();
            for (_, comment_ch) in chars.by_ref() {
                if comment_ch == '\n' {
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek().is_some_and(|(_, next)| *next == '*') {
            chars.next();
            let mut previous = '\0';
            for (_, comment_ch) in chars.by_ref() {
                if previous == '*' && comment_ch == '/' {
                    break;
                }
                previous = comment_ch;
            }
            continue;
        }

        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            last_code_end = offset + ch.len_utf8();
        } else if !ch.is_whitespace() {
            last_code_end = offset + ch.len_utf8();
        }
    }

    (&query[..last_code_end], &query[last_code_end..])
}

fn top_level_words(query: &str) -> Vec<(String, usize)> {
    let mut tokens = Vec::new();
    let mut quote: Option<char> = None;
    let mut depth = 0usize;
    let mut chars = query.char_indices().peekable();

    while let Some((offset, ch)) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                if chars.peek().is_some_and(|(_, next)| *next == q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }

        if ch == '-' && chars.peek().is_some_and(|(_, next)| *next == '-') {
            chars.next();
            for (_, comment_ch) in chars.by_ref() {
                if comment_ch == '\n' {
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek().is_some_and(|(_, next)| *next == '*') {
            chars.next();
            let mut previous = '\0';
            for (_, comment_ch) in chars.by_ref() {
                if previous == '*' && comment_ch == '/' {
                    break;
                }
                previous = comment_ch;
            }
            continue;
        }

        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            c if depth == 0 && (c.is_alphanumeric() || c == '_' || c == '$') => {
                let start = offset;
                let mut end = offset + c.len_utf8();
                while let Some((next_offset, next_ch)) = chars.peek().copied() {
                    if next_ch.is_alphanumeric() || next_ch == '_' || next_ch == '$' {
                        end = next_offset + next_ch.len_utf8();
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push((query[start..end].to_string(), start));
            }
            _ => {}
        }
    }

    tokens
}

/// Strip a trailing PostgreSQL CTAS `WITH [NO] DATA` modifier. Returns the
/// query without the modifier, whether `NO DATA` was requested, and any
/// trailing comments that should be re-appended after the generated SQL.
fn strip_ctas_data_modifier(query: &str) -> (&str, bool, &str) {
    let (code, trailing) = split_trailing_comments(query);
    let trimmed = code.trim_end();
    let words = top_level_words(trimmed);
    let modifier_start = if words.len() >= 3
        && words[words.len() - 1].0.eq_ignore_ascii_case("DATA")
        && words[words.len() - 2].0.eq_ignore_ascii_case("NO")
        && words[words.len() - 3].0.eq_ignore_ascii_case("WITH")
    {
        Some((words[words.len() - 3].1, true))
    } else if words.len() >= 2
        && words[words.len() - 1].0.eq_ignore_ascii_case("DATA")
        && words[words.len() - 2].0.eq_ignore_ascii_case("WITH")
    {
        Some((words[words.len() - 2].1, false))
    } else {
        None
    };

    if let Some((start, no_data)) = modifier_start {
        return (trimmed[..start].trim_end(), no_data, trailing);
    }
    (query, false, "")
}

fn strip_outer_parentheses(mut query: &str) -> &str {
    loop {
        let trimmed = query.trim();
        if !trimmed.starts_with('(') {
            return trimmed;
        }
        let Some(close) = find_matching_paren(trimmed, 0) else {
            return trimmed;
        };
        if close + 1 != trimmed.len() {
            return trimmed;
        }
        query = trimmed[1..close].trim();
    }
}

fn translate_ctas_with_columns(
    if_not_exists: &str,
    table_name_for_output: &str,
    column_names: &[String],
    query: &str,
    with_no_data: bool,
) -> String {
    let cte_name = format!("ctas_source_{}", uuid::Uuid::new_v4().simple());
    format!(
        "CREATE TABLE {}{} AS WITH {}({}) AS ({}\n) SELECT * FROM {}{}",
        if_not_exists,
        table_name_for_output,
        cte_name,
        column_names.join(", "),
        query,
        cte_name,
        if with_no_data { " WHERE 0" } else { "" }
    )
}

#[derive(Debug)]
pub struct CreateTableResult {
    pub sql: String,
    pub type_mappings: HashMap<String, TypeMapping>,
    pub enum_columns: Vec<(String, String)>, // (column_name, enum_type)
    pub array_columns: Vec<(String, String, i32)>, // (column_name, element_type, dimensions)
}

/// Context for tracking columns during translation
#[derive(Default)]
pub struct CreateTableContext {
    enum_columns: Vec<(String, String)>,
    array_columns: Vec<(String, String, i32)>,
}

pub struct CreateTableTranslator;

#[allow(unused_variables)]
impl CreateTableTranslator {
    /// Translate PostgreSQL CREATE TABLE statement to SQLite
    pub fn translate(pg_sql: &str) -> Result<(String, HashMap<String, TypeMapping>), PgSqliteError> {
        Self::translate_with_connection(pg_sql, None)
    }

    /// Translate PostgreSQL CREATE TABLE statement to SQLite with connection for ENUM support
    pub fn translate_with_connection(
        pg_sql: &str,
        conn: Option<&Connection>
    ) -> Result<(String, HashMap<String, TypeMapping>), PgSqliteError> {
        let result = Self::translate_with_connection_full(pg_sql, conn)?;
        Ok((result.sql, result.type_mappings))
    }

    /// Translate PostgreSQL CREATE TABLE statement to SQLite with full result including ENUM columns
    pub fn translate_with_connection_full(
        pg_sql: &str,
        conn: Option<&Connection>
    ) -> Result<CreateTableResult, PgSqliteError> {
        let mut type_mapping = HashMap::new();

        // Create context for tracking columns
        let mut context = CreateTableContext::default();

        // Basic regex to match CREATE TABLE - use DOTALL flag to match newlines
        let regex = CREATE_TABLE_REGEX.as_ref()
            .map_err(|e| PgSqliteError::Protocol(format!("Regex compilation error: {}", e)))?;
        if let Some(captures) = regex.captures(pg_sql) {
            let open_paren = captures.get(0).map_or(0, |m| m.end() - 1);
            let close_paren = find_matching_paren(pg_sql, open_paren)
                .ok_or_else(|| PgSqliteError::Protocol("Unclosed CREATE TABLE column list".to_string()))?;
            // Handle both quoted and unquoted table names
            let (table_name, table_name_for_output) = if let Some(quoted) = captures.get(1) {
                // quoted name - preserve quotes in output
                (
                    quoted.as_str().replace("\"\"", "\""),
                    format!("\"{}\"", quoted.as_str()),
                )
            } else if let Some(unquoted) = captures.get(2) {
                // unquoted name - use as-is
                let name = unquoted.as_str();
                (name.to_string(), name.to_string())
            } else {
                return Err(PgSqliteError::Protocol("Could not extract table name".to_string()));
            };
            let columns_str = &pg_sql[open_paren + 1..close_paren];
            let tail = pg_sql[close_paren + 1..].trim();
            let tail_trimmed = tail.trim_end_matches(';').trim_end();
            let ctas_query = find_ctas_query(tail_trimmed).filter(|query| !query.is_empty());
            let (ctas_query, with_no_data, ctas_trailing) = match ctas_query {
                Some(query) => {
                    let (query, no_data, trailing) = strip_ctas_data_modifier(query);
                    (Some(strip_outer_parentheses(query)), no_data, trailing)
                }
                None => (None, false, ""),
            };

            // Parse columns
            let sqlite_columns = Self::parse_and_translate_columns(
                columns_str,
                &table_name,
                &mut type_mapping,
                &mut context,
                conn
            )?;

            // No CHECK constraints to add anymore
            let final_columns = sqlite_columns;

            // Reconstruct CREATE TABLE, preserving IF NOT EXISTS.
            let name_start = captures.get(1).or_else(|| captures.get(2)).map_or(0, |m| m.start());
            let header = pg_sql[..name_start]
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_uppercase();
            let if_not_exists = if header.ends_with("IF NOT EXISTS") { "IF NOT EXISTS " } else { "" };
            let sqlite_sql = if let Some(query) = ctas_query {
                let column_names: Vec<String> = split_top_level_commas(&final_columns)
                    .iter()
                    .filter_map(|column| extract_column_name(column))
                    .collect();
                let sql = if column_names.is_empty() {
                    if with_no_data {
                        format!(
                            "CREATE TABLE {}{} AS SELECT * FROM ({}\n) WHERE 0",
                            if_not_exists, table_name_for_output, query
                        )
                    } else {
                        format!("CREATE TABLE {}{} AS {}", if_not_exists, table_name_for_output, query)
                    }
                } else {
                    translate_ctas_with_columns(
                        if_not_exists,
                        &table_name_for_output,
                        &column_names,
                        query,
                        with_no_data,
                    )
                };
                format!("{sql}{ctas_trailing}")
            } else {
                format!("CREATE TABLE {}{} ({})", if_not_exists, table_name_for_output, final_columns)
            };
            
            Ok(CreateTableResult {
                sql: sqlite_sql,
                type_mappings: type_mapping,
                enum_columns: context.enum_columns,
                array_columns: context.array_columns,
            })
        } else if let Some(sql) = Self::translate_plain_ctas(pg_sql) {
            Ok(CreateTableResult {
                sql,
                type_mappings: type_mapping,
                enum_columns: Vec::new(),
                array_columns: Vec::new(),
            })
        } else {
            // Not a CREATE TABLE statement, return as-is
            Ok(CreateTableResult {
                sql: pg_sql.to_string(),
                type_mappings: type_mapping,
                enum_columns: Vec::new(),
                array_columns: Vec::new(),
            })
        }
    }

    fn translate_plain_ctas(pg_sql: &str) -> Option<String> {
        let regex = CREATE_TABLE_AS_REGEX.as_ref().ok()?;
        let captures = regex.captures(pg_sql)?;
        let (_, table_name_for_output) = if let Some(quoted) = captures.get(1) {
            (
                quoted.as_str(),
                format!("\"{}\"", quoted.as_str()),
            )
        } else {
            let unquoted = captures.get(2)?;
            (unquoted.as_str(), unquoted.as_str().to_string())
        };
        let tail = captures
            .get(3)?
            .as_str()
            .trim()
            .trim_end_matches(';')
            .trim_end();
        let query = find_ctas_query(tail)?;
        if query.is_empty() {
            return None;
        }
        let (query, with_no_data, trailing) = strip_ctas_data_modifier(query);
        let query = strip_outer_parentheses(query);
        let table_name_start = captures.get(1).or_else(|| captures.get(2)).map_or(0, |m| m.start());
        let header = pg_sql[..table_name_start]
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_uppercase();
        let if_not_exists = if header.ends_with("IF NOT EXISTS") {
            "IF NOT EXISTS "
        } else {
            ""
        };
        let sql = if with_no_data {
            format!(
                "CREATE TABLE {}{} AS SELECT * FROM ({}\n) WHERE 0",
                if_not_exists, table_name_for_output, query
            )
        } else {
            format!(
                "CREATE TABLE {}{} AS {}",
                if_not_exists, table_name_for_output, query
            )
        };
        Some(format!("{sql}{trailing}"))
    }
    
    fn parse_and_translate_columns(
        columns_str: &str,
        table_name: &str,
        type_mapping: &mut HashMap<String, TypeMapping>,
        context: &mut CreateTableContext,
        conn: Option<&Connection>
    ) -> Result<String, PgSqliteError> {
        let mut sqlite_columns = Vec::new();
        let mut paren_depth = 0;
        let mut quote: Option<char> = None;
        let mut current_column = String::new();
        let mut column_definitions = Vec::new();
        let mut serial_columns = std::collections::HashSet::new();
        
        // First pass: collect all column definitions
        let mut chars = columns_str.chars().peekable();
        while let Some(ch) = chars.next() {
            if let Some(q) = quote {
                current_column.push(ch);
                if ch == q {
                    if chars.peek() == Some(&q) {
                        current_column.push(chars.next().unwrap());
                    } else {
                        quote = None;
                    }
                }
                continue;
            }
            match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    current_column.push(ch);
                }
                '(' => {
                    paren_depth += 1;
                    current_column.push(ch);
                }
                ')' => {
                    paren_depth -= 1;
                    current_column.push(ch);
                }
                ',' if paren_depth == 0 => {
                    // End of column definition
                    column_definitions.push(current_column.trim().to_string());
                    current_column.clear();
                }
                _ => {
                    current_column.push(ch);
                }
            }
        }
        
        // Don't forget the last column
        if !current_column.trim().is_empty() {
            column_definitions.push(current_column.trim().to_string());
        }
        
        // Identify SERIAL columns
        for column_def in &column_definitions {
            if let Some(column_name) = Self::extract_serial_column_name(column_def) {
                serial_columns.insert(column_name);
            }
        }
        
        // Second pass: translate columns, filtering out redundant PRIMARY KEY constraints
        for column_def in column_definitions {
            if Self::is_redundant_primary_key(&column_def, &serial_columns) {
                // Skip this PRIMARY KEY constraint as it's already handled by SERIAL
                continue;
            }
            
            let translated = Self::translate_column_definition(
                &column_def,
                table_name,
                type_mapping,
                context,
                conn
            )?;
            sqlite_columns.push(translated);
        }
        
        Ok(sqlite_columns.join(", "))
    }
    
    /// Extract column name if this is a SERIAL column definition
    fn extract_serial_column_name(column_def: &str) -> Option<String> {
        let parts: Vec<&str> = column_def.split_whitespace().collect();
        if parts.len() >= 2 {
            let pg_type = parts[1].to_uppercase();
            if pg_type == "SERIAL" || pg_type == "BIGSERIAL" {
                return Some(parts[0].to_string());
            }
        }
        None
    }
    
    /// Check if this is a PRIMARY KEY constraint that references a SERIAL column
    fn is_redundant_primary_key(column_def: &str, serial_columns: &std::collections::HashSet<String>) -> bool {
        let upper_def = column_def.to_uppercase();
        if upper_def.trim().starts_with("PRIMARY KEY") {
            // Parse PRIMARY KEY (column_name) format
            if let Some(start) = column_def.find('(')
                && let Some(end) = column_def.find(')') {
                    let column_list = &column_def[start + 1..end];
                    let column_name = column_list.trim();
                    // Check if this references a SERIAL column (case-insensitive)
                    return serial_columns.iter().any(|serial_col| serial_col.eq_ignore_ascii_case(column_name));
                }
        }
        false
    }
    
    fn translate_column_definition(
        column_def: &str,
        table_name: &str,
        type_mapping: &mut HashMap<String, TypeMapping>,
        context: &mut CreateTableContext,
        conn: Option<&Connection>
    ) -> Result<String, PgSqliteError> {
        // Handle constraints (PRIMARY KEY, FOREIGN KEY, etc.)
        if column_def.to_uppercase().starts_with("PRIMARY KEY") 
            || column_def.to_uppercase().starts_with("FOREIGN KEY")
            || column_def.to_uppercase().starts_with("UNIQUE")
            || column_def.to_uppercase().starts_with("CHECK")
            || column_def.to_uppercase().starts_with("CONSTRAINT") {
            return Ok(column_def.to_string());
        }
        
        // Parse column name and type
        let parts: Vec<&str> = column_def.split_whitespace().collect();
        if parts.is_empty() {
            return Ok(column_def.to_string());
        }

        let column_name = parts[0];
        if parts.len() < 2 {
            return Ok(column_def.to_string());
        }
        
        // Extract the PostgreSQL type (handle multi-word types and parametric types)
        let mut pg_type = parts[1].to_uppercase();
        let mut type_end_idx = 2;

        // Consume a separated modifier before multi-word type detection so
        // `TIMESTAMP (6) WITH TIME ZONE` sees the `WITH` qualifier.
        if parts.len() > type_end_idx && parts[type_end_idx].starts_with('(') {
            let mut combined = pg_type.clone();
            for (i, part) in parts[type_end_idx..].iter().enumerate() {
                combined.push_str(part);
                if part.contains(')') {
                    type_end_idx = type_end_idx + i + 1;
                    break;
                }
            }
            pg_type = combined;
        }
        
        // Handle multi-word types like "TIMESTAMP WITH TIME ZONE", "DOUBLE PRECISION", etc.
        if parts.len() > type_end_idx {
            // Check for known multi-word type patterns
            let potential_multiword = format!("{} {}", pg_type, parts[type_end_idx].to_uppercase());
            if Self::is_multiword_type_start(&potential_multiword) {
                let mut combined = pg_type.clone();
                let start_idx = type_end_idx;
                for (i, part) in parts[start_idx..].iter().enumerate() {
                    combined.push(' ');
                    combined.push_str(&part.to_uppercase());
                    type_end_idx = start_idx + i + 1;
                    
                    // Check if we've completed a known multi-word type
                    if Self::is_complete_multiword_type(&combined) {
                        break;
                    }
                    
                    // Stop if we hit a constraint keyword
                    if Self::is_constraint_keyword(part) {
                        // Remove the last part we added since it's not part of the type
                        combined = combined.rsplit_once(' ').map(|(s, _)| s.to_string()).unwrap_or(combined);
                        type_end_idx -= 1;
                        break;
                    }
                }
                pg_type = combined;
            }
        }
        
        // Handle types with parameters like VARCHAR(255) or NUMERIC(10,2)
        // Check if type already contains '(' (from splitting "NUMERIC(10," + "2)")
        if pg_type.contains('(') && !pg_type.contains(')') {
            // Need to continue collecting parts until we find the closing ')'
            let mut combined = pg_type.clone();
            for (i, part) in parts[type_end_idx..].iter().enumerate() {
                combined.push_str(part);  // Don't add space for comma-separated parameters
                if part.contains(')') {
                    type_end_idx = type_end_idx + i + 1;
                    break;
                }
            }
            pg_type = combined;
        } else if parts.len() > type_end_idx && parts[type_end_idx].starts_with('(') {
            // Handle case where type and parameters are separate: "NUMERIC" + "(255)"
            let mut combined = pg_type.clone();
            for (i, part) in parts[type_end_idx..].iter().enumerate() {
                combined.push_str(part);  // Don't add space
                if part.contains(')') {
                    type_end_idx = type_end_idx + i + 1;
                    break;
                }
            }
            pg_type = combined;
        }
        
        // Check for array types - handle [] notation
        let (is_array, element_type, dimensions) = Self::parse_array_type(&pg_type, &parts, type_end_idx);
        if is_array {
            // Adjust type_end_idx to skip array brackets
            for (i, part) in parts[type_end_idx..].iter().enumerate() {
                if part.contains('[') || part.contains(']') {
                    type_end_idx = type_end_idx + i + 1;
                } else if i > 0 && !parts[type_end_idx + i - 1].contains(']') {
                    // We've moved past the array brackets
                    break;
                }
            }
        }
        
        // Check if this is an array type first
        let (sqlite_type, normalized_pg_type) = if is_array {
            // Array types are stored as JSON TEXT
            let sqlite_type = "TEXT".to_string();
            
            // Store array column info for later metadata insertion
            context.array_columns.push((
                column_name.to_string(),
                element_type.to_lowercase(),
                dimensions
            ));
            
            // Note: We don't add JSON validation constraints for arrays because:
            // 1. PostgreSQL array syntax {1,2,3} is not valid JSON
            // 2. INSERT translator converts PostgreSQL syntax to JSON format
            // 3. The conversion happens after constraint validation
            // 4. Array parsing provides sufficient validation

            let array_pg_type = if pg_type.trim_end().ends_with(']') {
                pg_type.clone()
            } else {
                format!(
                    "{}{}",
                    pg_type.trim_end(),
                    "[]".repeat(dimensions.max(1) as usize)
                )
            };
            (sqlite_type, array_pg_type)
        } else if let Some(conn) = conn {
            // Check if the type is an ENUM
            match EnumMetadata::get_enum_type(conn, &pg_type.to_lowercase()) {
                Ok(Some(_enum_type)) => {
                    // It's an ENUM type - store as TEXT
                    // Note: We don't add CHECK constraints here anymore.
                    // Instead, we'll create triggers after the table is created.
                    let sqlite_type = "TEXT".to_string();
                    
                    // Store enum column info for later trigger creation
                    context.enum_columns.push((
                        column_name.to_string(),
                        pg_type.to_lowercase().to_string()
                    ));
                    
                    (sqlite_type, pg_type.to_lowercase())
                }
                _ => {
                    // Not an ENUM, use regular type mapping
                    let type_mapper = TypeMapper::new();
                    let sqlite_type = type_mapper.pg_to_sqlite_for_create_table(&pg_type);
                    let normalized_pg_type = Self::normalize_pg_type_name(&pg_type);
                    (sqlite_type, normalized_pg_type)
                }
            }
        } else {
            // No connection available, use regular type mapping
            let type_mapper = TypeMapper::new();
            let sqlite_type = type_mapper.pg_to_sqlite_for_create_table(&pg_type);
            let normalized_pg_type = Self::normalize_pg_type_name(&pg_type);
            (sqlite_type, normalized_pg_type)
        };
        
        // Extract type modifier (length constraint) if present
        let type_modifier = Self::extract_type_modifier(&pg_type);
        
        // Store both PostgreSQL and SQLite types with modifier
        let mapping_key = format!("{table_name}.{column_name}");
        type_mapping.insert(mapping_key, TypeMapping {
            pg_type: normalized_pg_type,
            sqlite_type: sqlite_type.clone(),
            type_modifier,
        });
        
        // Reconstruct the column definition with SQLite type
        let mut result = format!("{column_name} {sqlite_type}");

        // Add any remaining parts (constraints, defaults, etc.)
        let mut remaining_parts = Vec::new();
        let mut skip_next = false;
        let mut skip_count = 0;
        for (i, part) in parts[type_end_idx..].iter().enumerate() {
            if skip_count > 0 {
                skip_count -= 1;
                continue;
            }
            if skip_next {
                skip_next = false;
                continue;
            }

            // Special handling for SERIAL - skip PRIMARY KEY as it's included in the type translation
            if (pg_type.to_uppercase() == "SERIAL" || pg_type.to_uppercase() == "BIGSERIAL")
                && part.to_uppercase() == "PRIMARY" {
                    // Skip "PRIMARY" and check if next is "KEY"
                    if let Some(next_part) = parts.get(type_end_idx + i + 1)
                        && next_part.to_uppercase() == "KEY" {
                            skip_next = true;
                        }
                    continue;
                }

            // Special handling for GENERATED BY DEFAULT AS IDENTITY
            if part.to_uppercase() == "GENERATED" {
                // Check for "GENERATED BY DEFAULT AS IDENTITY" sequence
                let remaining_upper: Vec<String> = parts[type_end_idx + i..]
                    .iter().map(|s| s.to_uppercase()).collect();

                if remaining_upper.len() >= 5
                    && remaining_upper[0] == "GENERATED"
                    && remaining_upper[1] == "BY"
                    && remaining_upper[2] == "DEFAULT"
                    && remaining_upper[3] == "AS"
                    && remaining_upper[4] == "IDENTITY" {

                    // Check if PRIMARY KEY follows after IDENTITY
                    let primary_key_follows = remaining_upper.len() >= 7
                        && remaining_upper[5] == "PRIMARY"
                        && remaining_upper[6] == "KEY";

                    if primary_key_follows {
                        // Skip GENERATED BY DEFAULT AS IDENTITY and replace PRIMARY KEY with PRIMARY KEY AUTOINCREMENT
                        skip_count = 6; // Skip the next 6 parts (BY DEFAULT AS IDENTITY PRIMARY KEY)
                        remaining_parts.push("PRIMARY");
                        remaining_parts.push("KEY");
                        remaining_parts.push("AUTOINCREMENT");
                    } else {
                        // No PRIMARY KEY follows, so add it ourselves
                        skip_count = 4; // Skip the next 4 parts (BY DEFAULT AS IDENTITY)
                        remaining_parts.push("PRIMARY");
                        remaining_parts.push("KEY");
                        remaining_parts.push("AUTOINCREMENT");
                    }
                    continue;
                }
            }

            remaining_parts.push(*part);
        }
        
        // Join remaining parts and apply datetime translation if needed
        if !remaining_parts.is_empty() {
            let remaining_clause = remaining_parts.join(" ");
            
            // Apply datetime translation for DEFAULT clauses
            let translated_clause = if remaining_clause.to_uppercase().contains("DEFAULT") {
                use crate::translator::DateTimeTranslator;
                // Create a fake CREATE TABLE context so datetime translator uses SQLite's datetime('now')
                let fake_create_table_query = format!("CREATE TABLE temp ({column_name} {remaining_clause})");
                let translated_fake = DateTimeTranslator::translate_query(&fake_create_table_query);
                // Extract just the DEFAULT part from the translated result
                let temp_col_prefix = format!("CREATE TABLE temp ({column_name} ");
                if let Some(pos) = translated_fake.find(&temp_col_prefix) {
                    let start_pos = pos + temp_col_prefix.len();
                    let end_pos = translated_fake.rfind(')').unwrap_or(translated_fake.len());
                    translated_fake[start_pos..end_pos].to_string()
                } else {
                    remaining_clause
                }
            } else {
                remaining_clause
            };
            
            result.push(' ');
            result.push_str(&translated_clause);
        }
        
        Ok(result)
    }
    
    fn strip_type_params_for_match(type_str: &str) -> String {
        let mut out = String::with_capacity(type_str.len());
        let mut depth = 0usize;
        for ch in type_str.chars() {
            match ch {
                '(' => depth += 1,
                ')' if depth > 0 => depth -= 1,
                _ if depth == 0 => out.push(ch),
                _ => {}
            }
        }
        out.trim().to_string()
    }

    fn is_multiword_type_start(type_str: &str) -> bool {
        let normalized = Self::strip_type_params_for_match(type_str);
        let start_patterns = [
            "TIMESTAMP WITH", "TIMESTAMP WITHOUT", "TIME WITH", "TIME WITHOUT",
            "DOUBLE PRECISION", "CHARACTER VARYING", "BIT VARYING"
        ];
        start_patterns.iter().any(|pattern| normalized.starts_with(pattern))
    }
    
    fn is_complete_multiword_type(type_str: &str) -> bool {
        let normalized = Self::strip_type_params_for_match(type_str);
        let complete_types = [
            "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE",
            "TIME WITH TIME ZONE", "TIME WITHOUT TIME ZONE",
            "DOUBLE PRECISION", "CHARACTER VARYING", "BIT VARYING"
        ];
        complete_types.contains(&normalized.as_str())
    }
    
    fn is_constraint_keyword(word: &str) -> bool {
        let keywords = [
            "PRIMARY", "FOREIGN", "UNIQUE", "CHECK", "NOT", "NULL", "DEFAULT",
            "REFERENCES", "CONSTRAINT", "KEY"
        ];
        keywords.iter().any(|keyword| word.to_uppercase() == *keyword)
    }
    
    /// Normalize SQLite-style type names to their PostgreSQL equivalents
    fn normalize_pg_type_name(type_name: &str) -> String {
        match type_name.to_uppercase().as_str() {
            "BLOB" => "BYTEA".to_string(),
            _ => type_name.to_string(),
        }
    }
    
    /// Parse array type notation and return (is_array, element_type, dimensions)
    pub fn parse_array_type(pg_type: &str, parts: &[&str], type_start_idx: usize) -> (bool, String, i32) {
        // Check if the type ends with [] or has [] in subsequent parts
        let mut is_array = false;
        let mut element_type = pg_type.to_string();
        let mut dimensions = 0;
        
        // Check if the type itself contains []
        if pg_type.contains('[') {
            is_array = true;
            // Extract base type and count dimensions
            let base_end = pg_type.find('[').unwrap();
            element_type = pg_type[..base_end].to_string();
            dimensions = pg_type[base_end..].matches('[').count() as i32;
        } else if parts.len() > type_start_idx {
            // Check if [] appears in subsequent parts
            for part in &parts[type_start_idx..] {
                if part.starts_with('[') || *part == "[]" {
                    is_array = true;
                    dimensions += part.matches('[').count() as i32;
                    if !part.contains(']') {
                        // Multi-part array notation like [ ]
                        continue;
                    }
                    break;
                } else if dimensions > 0 && part.contains(']') {
                    // Found closing bracket
                    break;
                } else if dimensions == 0 {
                    // No array notation found yet
                    break;
                }
            }
        }
        
        // Normalize element type for known PostgreSQL array type names
        if element_type.ends_with("[]") {
            element_type = element_type[..element_type.len()-2].to_string();
        }
        
        // Ensure we have at least 1 dimension for arrays
        if is_array && dimensions == 0 {
            dimensions = 1;
        }
        
        (is_array, element_type, dimensions)
    }
    
    /// Extract type modifier from type definition
    /// For VARCHAR/CHAR: extracts length as modifier (e.g., VARCHAR(255) -> Some(255))
    /// For NUMERIC/DECIMAL: encodes precision and scale (e.g., NUMERIC(10,2) -> Some(655366))
    fn extract_type_modifier(type_name: &str) -> Option<i32> {
        // Look for pattern like TYPE(n) or TYPE(n,m)
        if let Some(start) = type_name.find('(')
            && let Some(end) = type_name.find(')') {
                let params = &type_name[start + 1..end];
                let type_base = type_name[..start].trim().to_uppercase();
                
                // Handle NUMERIC/DECIMAL with precision and scale
                if type_base == "NUMERIC" || type_base == "DECIMAL" {
                    let parts: Vec<&str> = params.split(',').collect();
                    if let Ok(precision) = parts[0].trim().parse::<i32>() {
                        let scale = if parts.len() > 1 {
                            parts[1].trim().parse::<i32>().unwrap_or(0)
                        } else {
                            0
                        };
                        // Encode as PostgreSQL does: ((precision << 16) | scale) + VARHDRSZ
                        // VARHDRSZ = 4
                        return Some(((precision << 16) | (scale & 0xFFFF)) + 4);
                    }
                } else {
                    // For other types (VARCHAR, CHAR), just return the first parameter
                    if let Some(first_param) = params.split(',').next()
                        && let Ok(length) = first_param.trim().parse::<i32>() {
                            return Some(length);
                        }
                }
            }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_extract_type_modifier() {
        // Basic cases
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR(255)"), Some(255));
        assert_eq!(CreateTableTranslator::extract_type_modifier("CHAR(10)"), Some(10));
        assert_eq!(CreateTableTranslator::extract_type_modifier("CHARACTER VARYING(100)"), Some(100));
        
        // With spaces
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR ( 50 )"), Some(50));
        
        // Without modifier
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR"), None);
        assert_eq!(CreateTableTranslator::extract_type_modifier("TEXT"), None);
        
        // Edge cases
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR(0)"), Some(0));
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR(1000000)"), Some(1000000));
        
        // Invalid cases
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR()"), None);
        assert_eq!(CreateTableTranslator::extract_type_modifier("VARCHAR(abc)"), None);
        
        // NUMERIC with precision and scale - encoded as PostgreSQL format
        // ((10 << 16) | 2) + 4 = 655366
        assert_eq!(CreateTableTranslator::extract_type_modifier("NUMERIC(10,2)"), Some(655366));
    }
    
    #[test]
    fn test_translate_varchar_constraints() {
        let sql = "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name VARCHAR(50),
            email VARCHAR(255),
            code CHAR(10)
        )";
        
        let (_translated, mappings) = CreateTableTranslator::translate(sql).unwrap();
        
        // Check that types were mapped correctly
        assert!(mappings.contains_key("users.name"));
        assert!(mappings.contains_key("users.email"));
        assert!(mappings.contains_key("users.code"));
        
        // Check type modifiers
        assert_eq!(mappings["users.name"].type_modifier, Some(50));
        assert_eq!(mappings["users.email"].type_modifier, Some(255));
        assert_eq!(mappings["users.code"].type_modifier, Some(10));
        
        // Check pg_type is preserved
        assert_eq!(mappings["users.name"].pg_type, "VARCHAR(50)");
        assert_eq!(mappings["users.code"].pg_type, "CHAR(10)");
    }
    
    #[test]
    fn test_translate_without_constraints() {
        let sql = "CREATE TABLE test (
            id INTEGER PRIMARY KEY,
            description TEXT,
            data VARCHAR
        )";
        
        let (_, mappings) = CreateTableTranslator::translate(sql).unwrap();
        
        // VARCHAR without length should have no modifier
        assert_eq!(mappings["test.data"].type_modifier, None);
        assert_eq!(mappings["test.data"].pg_type, "VARCHAR");
    }
    
    #[test]
    fn test_mixed_case_types() {
        let sql = "CREATE TABLE test (
            col1 VarChar(10),
            col2 CHARACTER varying(20),
            col3 Character(5)
        )";
        
        let (_, mappings) = CreateTableTranslator::translate(sql).unwrap();
        
        assert_eq!(mappings["test.col1"].type_modifier, Some(10));
        assert_eq!(mappings["test.col2"].type_modifier, Some(20));
        assert_eq!(mappings["test.col3"].type_modifier, Some(5));
    }
    
    #[test]
    fn test_parse_array_type() {
        // Test simple array types
        let (is_array, element, dims) = CreateTableTranslator::parse_array_type("INTEGER[]", &[], 0);
        assert!(is_array);
        assert_eq!(element, "INTEGER");
        assert_eq!(dims, 1);
        
        // Test multi-dimensional arrays
        let (is_array, element, dims) = CreateTableTranslator::parse_array_type("TEXT[][]", &[], 0);
        assert!(is_array);
        assert_eq!(element, "TEXT");
        assert_eq!(dims, 2);
        
        // Test array in separate parts
        let parts = vec!["column", "INTEGER", "[]"];
        let (is_array, element, dims) = CreateTableTranslator::parse_array_type("INTEGER", &parts, 2);
        assert!(is_array);
        assert_eq!(element, "INTEGER");
        assert_eq!(dims, 1);
        
        // Test non-array types
        let (is_array, _, _) = CreateTableTranslator::parse_array_type("VARCHAR(50)", &[], 0);
        assert!(!is_array);
    }
    
    #[test]
    fn test_translate_array_columns() {
        let sql = "CREATE TABLE array_test (
            id INTEGER PRIMARY KEY,
            int_array INTEGER[],
            text_array TEXT[],
            matrix REAL[][]
        )";
        
        let result = CreateTableTranslator::translate_with_connection_full(sql, None).unwrap();
        
        // Check that array columns were detected
        assert_eq!(result.array_columns.len(), 3);
        
        // Check array column metadata
        assert!(result.array_columns.iter().any(|(name, elem, dims)| {
            name == "int_array" && elem == "integer" && *dims == 1
        }));
        assert!(result.array_columns.iter().any(|(name, elem, dims)| {
            name == "text_array" && elem == "text" && *dims == 1
        }));
        assert!(result.array_columns.iter().any(|(name, elem, dims)| {
            name == "matrix" && elem == "real" && *dims == 2
        }));
        
        // Check that columns are mapped to TEXT
        assert_eq!(result.type_mappings["array_test.int_array"].sqlite_type, "TEXT");
        assert_eq!(result.type_mappings["array_test.text_array"].sqlite_type, "TEXT");
        assert_eq!(result.type_mappings["array_test.matrix"].sqlite_type, "TEXT");
        
        // Check that NO JSON validation constraints were added
        // (we removed them because PostgreSQL array syntax is not valid JSON)
        assert!(!result.sql.contains("json_valid"));
    }
    
    #[test]
    fn test_translate_default_now() {
        let sql = "CREATE TABLE orders (
            id SERIAL PRIMARY KEY,
            customer_id INTEGER,
            order_date TIMESTAMP DEFAULT NOW(),
            total_amount DECIMAL(12,2),
            status VARCHAR(50)
        )";

        let result = CreateTableTranslator::translate_with_connection_full(sql, None).unwrap();

        println!("Translated SQL: {}", result.sql);

        // Check that NOW() was translated to datetime('now')
        assert!(result.sql.contains("DEFAULT datetime('now')"),
                "Expected 'DEFAULT datetime('now')' but got: {}", result.sql);
        assert!(!result.sql.contains("DEFAULT now()"),
                "Found 'DEFAULT now()' which should have been translated: {}", result.sql);
    }

    #[test]
    fn test_translate_identity() {
        let sql = r#"CREATE TABLE "django_migrations" ("id" bigint NOT NULL PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, "app" varchar(255) NOT NULL, "name" varchar(255) NOT NULL, "applied" timestamp with time zone NOT NULL)"#;

        let result = CreateTableTranslator::translate_with_connection_full(sql, None).unwrap();

        println!("Input SQL: {}", sql);
        println!("Translated SQL: {}", result.sql);

        // Check that IDENTITY was translated to AUTOINCREMENT
        assert!(result.sql.contains("PRIMARY KEY AUTOINCREMENT"),
                "Expected 'PRIMARY KEY AUTOINCREMENT' but got: {}", result.sql);
        assert!(!result.sql.contains("GENERATED BY DEFAULT AS IDENTITY"),
               "Translation should not contain original IDENTITY syntax: {}", result.sql);
    }

    #[test]
    fn test_ctas_comments_do_not_fake_as_clause() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t (x INTEGER) -- AS SELECT 1",
            None,
        )
        .unwrap();
        assert!(!result.sql.contains("WITH ctas_source_"),
            "comment was mistaken for a CTAS clause: {}", result.sql);
        assert_eq!(result.sql, "CREATE TABLE t (x INTEGER)");
    }

    #[test]
    fn test_ctas_trailing_line_comment_terminates_before_suffix() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t (x) AS SELECT 1 -- trailing comment",
            None,
        )
        .unwrap();
        let cte_close = result.sql.find(") SELECT * FROM").expect("CTE suffix missing");
        assert!(
            result.sql[..cte_close].contains("\n"),
            "line comment must be terminated before generated CTE suffix: {}",
            result.sql
        );
    }

    #[test]
    fn test_ctas_with_no_data_trailing_comment() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t (x) AS SELECT 1 WITH NO DATA -- explanation",
            None,
        )
        .unwrap();
        assert!(result.sql.contains("WHERE 0"), "NO DATA not honored: {}", result.sql);
        assert!(result.sql.contains("-- explanation"), "comment lost: {}", result.sql);
    }

    #[test]
    fn test_plain_ctas_comment_before_modifier_keeps_newline_boundary() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t AS SELECT 1 -- why\nWITH NO DATA",
            None,
        )
        .unwrap();
        assert!(result.sql.contains("WHERE 0"), "NO DATA not honored: {}", result.sql);
        assert!(
            result.sql.contains("-- why\n) WHERE 0"),
            "line comment must not comment out generated suffix: {}",
            result.sql
        );
    }

    #[test]
    fn test_ctas_block_comment_keeps_column_token_boundary() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE snap (foo/*comment*/TEXT) AS SELECT 1",
            None,
        )
        .unwrap();
        assert!(
            result.sql.contains("(foo) AS ("),
            "comment merged column tokens: {}",
            result.sql
        );
        assert!(!result.sql.contains("fooTEXT"), "comment merged column tokens: {}", result.sql);
    }

    #[test]
    fn test_ctas_comment_after_as_is_recognized() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE snap (x) AS/* note */ SELECT 1",
            None,
        )
        .unwrap();
        assert!(
            result.sql.contains("(x) AS ("),
            "comment after AS prevented CTAS recognition: {}",
            result.sql
        );
    }

    #[test]
    fn test_ctas_modifier_allows_inline_comments_between_tokens() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t (x) AS SELECT 1 WITH /* note */ NO DATA",
            None,
        )
        .unwrap();
        assert!(
            result.sql.contains("WHERE 0"),
            "inline-comment modifier not honored: {}",
            result.sql
        );
    }

    #[test]
    fn test_ctas_modifier_after_block_comment_separator() {
        let result = CreateTableTranslator::translate_with_connection_full(
            "CREATE TABLE t (x) AS SELECT 1/* separator */WITH NO DATA",
            None,
        )
        .unwrap();
        assert!(
            result.sql.contains("WHERE 0"),
            "comment-separated modifier not honored: {}",
            result.sql
        );
    }
}