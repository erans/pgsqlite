use crate::session::db_handler::{DbHandler, DbResponse};
use crate::PgSqliteError;
use crate::types::PgType;
use sqlparser::ast::{Select, Expr, Value as SqlValue, SelectItem};
use tracing::debug;
use std::collections::HashMap;
use super::where_evaluator::WhereEvaluator;

pub struct PgAttributeHandler;

impl PgAttributeHandler {
    pub async fn handle_query(
        select: &Select,
        db: &DbHandler,
    ) -> Result<DbResponse, PgSqliteError> {
        // println!("PG_ATTRIBUTE DEBUG: Handling pg_attribute query, DbHandler id: {:p}", db);
        debug!("Handling pg_attribute query");
        debug!("SELECT clause: {:?}", select);
        if let Some(selection) = &select.selection {
            debug!("WHERE clause present: {:?}", selection);
        }
        
        // All available columns in pg_attribute
        let all_columns = vec![
            "attrelid".to_string(),
            "attname".to_string(),
            "atttypid".to_string(),
            "attstattarget".to_string(),
            "attlen".to_string(),
            "attnum".to_string(),
            "attndims".to_string(),
            "attcacheoff".to_string(),
            "atttypmod".to_string(),
            "attbyval".to_string(),
            "attstorage".to_string(),
            "attalign".to_string(),
            "attnotnull".to_string(),
            "atthasdef".to_string(),
            "atthasmissing".to_string(),
            "attidentity".to_string(),
            "attgenerated".to_string(),
            "attisdropped".to_string(),
            "attislocal".to_string(),
            "attinhcount".to_string(),
            "attcollation".to_string(),
            "attacl".to_string(),
            "attoptions".to_string(),
            "attfdwoptions".to_string(),
            "attmissingval".to_string(),
            "adsrc".to_string(), // Default expression from pg_attrdef (non-standard but useful)
        ];
        
        // Determine which columns are selected
        let (selected_columns, selected_indices) = if select.projection.is_empty() || 
            (select.projection.len() == 1 && matches!(&select.projection[0], SelectItem::Wildcard(_))) {
            // SELECT * or no projection - return all columns
            let indices: Vec<usize> = (0..all_columns.len()).collect();
            (all_columns.clone(), indices)
        } else {
            // Specific columns selected
            let mut columns = Vec::new();
            let mut indices = Vec::new();
            
            for item in &select.projection {
                match item {
                    SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                        let col_name = ident.value.to_lowercase();
                        if let Some(idx) = all_columns.iter().position(|c| c == &col_name) {
                            columns.push(col_name);
                            indices.push(idx);
                        }
                    }
                    SelectItem::UnnamedExpr(Expr::Cast { expr, .. }) => {
                        // Handle CAST expressions like CAST(atttypid AS TEXT)
                        if let Expr::Identifier(ident) = expr.as_ref() {
                            let col_name = ident.value.to_lowercase();
                            if let Some(idx) = all_columns.iter().position(|c| c == &col_name) {
                                columns.push(col_name);
                                indices.push(idx);
                            }
                        }
                    }
                    SelectItem::ExprWithAlias { expr: Expr::Identifier(ident), alias } => {
                        let col_name = ident.value.to_lowercase();
                        if let Some(idx) = all_columns.iter().position(|c| c == &col_name) {
                            columns.push(alias.value.clone());
                            indices.push(idx);
                        }
                    }
                    _ => {} // Ignore other types for now
                }
            }
            (columns, indices)
        };
        
        // Create column mapping for WHERE evaluation (using all columns)
        let column_mapping: HashMap<String, usize> = all_columns
            .iter()
            .enumerate()
            .map(|(i, name)| (name.clone(), i))
            .collect();
        
        // Check if there's a WHERE clause filtering by attrelid
        let filter_table = extract_table_filter(select);
        
        let mut rows = Vec::new();
        
        if let Some(table_name) = filter_table {
            // Query specific table
            debug!("PG_ATTRIBUTE: Filtering for specific table: {}", table_name);
            add_table_attributes(&table_name, db, &mut rows, select, &column_mapping, &selected_indices).await?;
        } else {
            // Query all tables
            debug!("PG_ATTRIBUTE: No table filter found, querying all tables");
            let tables_response = db.query("SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' AND substr(name, 1, 11) <> '__pgsqlite_'").await?;
            debug!("Found {} user tables in sqlite_master", tables_response.rows.len());
            
            for table_row in &tables_response.rows {
                if let Some(Some(table_name_bytes)) = table_row.first() {
                    let table_name = String::from_utf8_lossy(table_name_bytes);
                    debug!("Found table in sqlite_master: {}", table_name);
                    add_table_attributes(&table_name, db, &mut rows, select, &column_mapping, &selected_indices).await?;
                }
            }
            
            // Debug: Also check all tables without filters
            let all_tables_response = db.query("SELECT name, type FROM sqlite_master").await?;
            debug!("Total objects in sqlite_master: {}", all_tables_response.rows.len());
            for table_row in &all_tables_response.rows {
                if let (Some(Some(name_bytes)), Some(Some(type_bytes))) = (table_row.first(), table_row.get(1)) {
                    let name = String::from_utf8_lossy(name_bytes);
                    let obj_type = String::from_utf8_lossy(type_bytes);
                    debug!("sqlite_master object: {} (type: {})", name, obj_type);
                }
            }
        }
        
        let rows_affected = rows.len();
        
        
        Ok(DbResponse {
            columns: selected_columns,
            rows,
            rows_affected,
        })
    }

    /// Whether this handler can faithfully evaluate the SELECT. Aggregate,
    /// grouped, windowed, or FILTERed queries fall back to the SQLite-backed
    /// pg_attribute view, which evaluates them in SQLite.
    pub fn supports_query(select: &Select) -> bool {
        let has_group_by = match &select.group_by {
            sqlparser::ast::GroupByExpr::Expressions(exprs, modifiers) => {
                !exprs.is_empty() || !modifiers.is_empty()
            }
            sqlparser::ast::GroupByExpr::All(_) => true,
        };
        if has_group_by
            || select.having.is_some()
            || select.distinct.is_some()
            || select.top.is_some()
            || select.qualify.is_some()
            || !select.named_window.is_empty()
        {
            return false;
        }
        const AGGREGATES: &[&str] = &[
            "count", "sum", "avg", "min", "max", "array_agg", "string_agg",
            "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg",
            "json_group_array", "json_group_object", "group_concat",
            "bool_and", "bool_or", "every", "bit_and", "bit_or",
        ];
        fn expr_has_aggregate(expr: &Expr) -> bool {
            use sqlparser::ast::{CaseWhen, FunctionArg, FunctionArgExpr};
            match expr {
                Expr::Function(function) => {
                    if function.filter.is_some()
                        || function.over.is_some()
                        || !function.within_group.is_empty()
                    {
                        return true;
                    }
                    let name = function.name.to_string().to_lowercase();
                    let base = name.rsplit('.').next().unwrap_or(&name);
                    if AGGREGATES.contains(&base) {
                        return true;
                    }
                    match &function.args {
                        sqlparser::ast::FunctionArguments::List(list) => {
                            list.args.iter().any(|arg| match arg {
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } => {
                                    expr_has_aggregate(e)
                                }
                                _ => false,
                            })
                        }
                        sqlparser::ast::FunctionArguments::None => false,
                        sqlparser::ast::FunctionArguments::Subquery(query) => query
                            .body
                            .as_select()
                            .is_some_and(|s| {
                                s.projection.iter().any(|item| match item {
                                    SelectItem::UnnamedExpr(e)
                                    | SelectItem::ExprWithAlias { expr: e, .. } => {
                                        expr_has_aggregate(e)
                                    }
                                    _ => false,
                                })
                            }),
                    }
                }
                Expr::BinaryOp { left, right, .. } => {
                    expr_has_aggregate(left) || expr_has_aggregate(right)
                }
                Expr::UnaryOp { expr, .. }
                | Expr::Cast { expr, .. }
                | Expr::Nested(expr) => expr_has_aggregate(expr),
                Expr::Between { expr, low, high, .. } => {
                    expr_has_aggregate(expr)
                        || expr_has_aggregate(low)
                        || expr_has_aggregate(high)
                }
                Expr::InList { expr, list, .. } => {
                    expr_has_aggregate(expr) || list.iter().any(expr_has_aggregate)
                }
                Expr::Case { operand, conditions, else_result, .. } => {
                    operand.as_ref().is_some_and(|e| expr_has_aggregate(e))
                        || conditions.iter().any(|CaseWhen { condition, result, .. }| {
                            expr_has_aggregate(condition) || expr_has_aggregate(result)
                        })
                        || else_result.as_ref().is_some_and(|e| expr_has_aggregate(e))
                }
                _ => false,
            }
        }
        !select.projection.iter().any(|item| match item {
            SelectItem::UnnamedExpr(expr)
            | SelectItem::ExprWithAlias { expr, .. } => expr_has_aggregate(expr),
            _ => false,
        })
    }

}

async fn add_table_attributes(
    table_name: &str,
    db: &DbHandler,
    rows: &mut Vec<Vec<Option<Vec<u8>>>>,
    select: &Select,
    column_mapping: &HashMap<String, usize>,
    selected_indices: &[usize],
) -> Result<(), PgSqliteError> {
    let table_oid = crate::catalog::oid_registry::relation_oid_for_db(db, table_name).await;

    debug!("Getting column info for table: {}", table_name);
    println!("PG_ATTRIBUTE DEBUG: Getting column info for table: {}", table_name);

    let escaped_table = table_name.replace('\'', "''");
    // Get column information from PRAGMA
    let col_info_query = format!("SELECT * FROM pragma_table_info('{escaped_table}')");
    println!("PG_ATTRIBUTE DEBUG: Running PRAGMA query: {}", col_info_query);
    let col_info = db.query(&col_info_query).await?;
    println!("PG_ATTRIBUTE DEBUG: PRAGMA query returned {} rows", col_info.rows.len());
    
    debug!("PRAGMA table_info returned {} columns for table {}", col_info.rows.len(), table_name);
    
    // Also check if we have type info in __pgsqlite_schema. Views have no
    // schema rows, and a stale table row must not shadow the view definition.
    let object_type_query = format!(
        "SELECT type FROM sqlite_master WHERE name = '{escaped_table}' COLLATE NOCASE LIMIT 1"
    );
    let object_type = db
        .query(&object_type_query)
        .await
        .ok()
        .and_then(|response| {
            response
                .rows
                .first()
                .and_then(|row| row.first())
                .and_then(|value| value.as_ref())
                .map(|bytes| String::from_utf8_lossy(bytes).to_string())
        });
    let schema_info = if object_type.as_deref() == Some("view") {
        None
    } else {
        let schema_query = format!(
            "SELECT column_name, pg_type FROM __pgsqlite_schema WHERE table_name = '{escaped_table}'"
        );
        db.query(&schema_query).await.ok()
    };
    
    // Build a map of column name to pg_type
    let mut type_map = std::collections::HashMap::new();
    if let Some(schema) = schema_info {
        for row in &schema.rows {
            if let (Some(Some(col_bytes)), Some(Some(type_bytes))) = (row.first(), row.get(1)) {
                let col_name = String::from_utf8_lossy(col_bytes);
                let pg_type = String::from_utf8_lossy(type_bytes);
                type_map.insert(col_name.to_string(), pg_type.to_string());
            }
        }
    }
    
    for (idx, col_row) in col_info.rows.iter().enumerate() {
        // PRAGMA table_info returns: cid, name, type, notnull, dflt_value, pk
        if let Some(Some(col_name_bytes)) = col_row.get(1) {
            let col_name = String::from_utf8_lossy(col_name_bytes);
            if !type_map.contains_key(col_name.as_ref()) {
                let escaped_column = col_name.replace('\'', "''");
                let type_query = format!(
                    "SELECT __pgsqlite_relation_column_type('{escaped_table}', '{escaped_column}')"
                );
                if let Ok(response) = db.query(&type_query).await
                    && let Some(Some(bytes)) = response.rows.first().and_then(|row| row.first())
                {
                    let pg_type = String::from_utf8_lossy(bytes).to_string();
                    if !pg_type.trim().is_empty() {
                        type_map.insert(col_name.to_string(), pg_type);
                    }
                }
            }
            let sqlite_type = col_row.get(2)
                .and_then(|v| v.as_ref())
                .map(|v| String::from_utf8_lossy(v).to_string())
                .unwrap_or_else(|| "TEXT".to_string());
            
            let notnull = col_row.get(3)
                .and_then(|v| v.as_ref())
                .map(|v| String::from_utf8_lossy(v) == "1")
                .unwrap_or(false);
                
            let has_default = col_row.get(4).and_then(|v| v.as_ref()).is_some();

            // Get the actual default expression from PRAGMA table_info
            let default_expr = col_row.get(4)
                .and_then(|v| v.as_ref())
                .map(|v| String::from_utf8_lossy(v).to_string());
            
            // Check if this column is a primary key (pk flag is at index 5)
            let is_primary_key = col_row.get(5)
                .and_then(|v| v.as_ref())
                .map(|v| String::from_utf8_lossy(v) == "1")
                .unwrap_or(false);
            
            // PRIMARY KEY columns are implicitly NOT NULL in PostgreSQL
            let notnull = notnull || is_primary_key;

            // Determine if this is an identity/serial column
            let (attidentity, attgenerated) = if is_primary_key && sqlite_type.to_uppercase().contains("INTEGER") {
                // INTEGER PRIMARY KEY in SQLite behaves like PostgreSQL SERIAL
                ("d", "") // 'd' = GENERATED BY DEFAULT (like SERIAL)
            } else if let Some(ref default_val) = default_expr {
                // Check for generated column patterns
                if default_val.to_uppercase().contains("GENERATED") {
                    ("", "s") // 's' = stored generated column
                } else {
                    ("", "")
                }
            } else {
                ("", "")
            };
            
            // Debug logging for test failures
            if col_name == "id" && table_name.contains("pgattr_test") {
                debug!("pgattr_test_attrs.id: notnull={}, is_primary_key={}", notnull, is_primary_key);
            }
            
            // Determine PostgreSQL type
            let declared_type_for_layout = type_map
                .get(col_name.as_ref())
                .cloned()
                .unwrap_or_else(|| sqlite_type.clone());
            let layout = crate::catalog::column_type_info::pg_type_layout(&declared_type_for_layout);
            let (pg_type_oid, _attlen, _atttypmod) = if let Some(pg_type_str) = type_map.get(col_name.as_ref()) {
                // Check if this is an ENUM type
                let type_upper = pg_type_str.to_uppercase();
                let base_type = if let Some(paren_pos) = type_upper.find('(') {
                    type_upper[..paren_pos].trim()
                } else {
                    type_upper.trim()
                };
                
                // First try to parse as a known type
                let (oid, attlen, atttypmod) = parse_pg_type(pg_type_str);
                
                // If it's TEXT (default for unknown types), check if it's an ENUM
                if oid == PgType::Text.to_oid() && !matches!(base_type, "TEXT" | "VARCHAR" | "CHAR") {
                    // Query the ENUM metadata to see if this is an ENUM type
                    // Try the lowercase version of the type name since ENUM types are stored in lowercase
                    let enum_query = format!(
                        "SELECT type_oid FROM __pgsqlite_enum_types WHERE type_name = '{}'",
                        pg_type_str.to_lowercase()
                    );
                    
                    // Check if the enum types table exists first
                    let check_table = db.query("SELECT 1 FROM sqlite_master WHERE type='table' AND name='__pgsqlite_enum_types' LIMIT 1").await;
                    
                    if check_table.is_ok() && !check_table.unwrap().rows.is_empty() {
                        if let Ok(enum_result) = db.query(&enum_query).await {
                            if let Some(row) = enum_result.rows.first() {
                                if let Some(Some(oid_bytes)) = row.first() {
                                    if let Ok(enum_oid) = String::from_utf8_lossy(oid_bytes).parse::<i32>() {
                                        // This is an ENUM type
                                        (enum_oid, -1, -1)
                                    } else {
                                        (oid, attlen, atttypmod)
                                    }
                                } else {
                                    (oid, attlen, atttypmod)
                                }
                            } else {
                                (oid, attlen, atttypmod)
                            }
                        } else {
                            (oid, attlen, atttypmod)
                        }
                    } else {
                        // Enum tables don't exist yet
                        (oid, attlen, atttypmod)
                    }
                } else {
                    (oid, attlen, atttypmod)
                }
            } else {
                map_sqlite_to_pg_type(&sqlite_type)
            };
            
            let attlen = layout.attlen;
            let atttypmod = crate::catalog::column_type_info::pg_atttypmod(&declared_type_for_layout);

            // Build row data for WHERE evaluation
            let mut row_data = HashMap::new();
            row_data.insert("attrelid".to_string(), table_oid.to_string());
            row_data.insert("attname".to_string(), col_name.to_string());
            row_data.insert("atttypid".to_string(), pg_type_oid.to_string());
            row_data.insert("attstattarget".to_string(), "-1".to_string());
            row_data.insert("attlen".to_string(), attlen.to_string());
            row_data.insert("attnum".to_string(), ((idx + 1) as i16).to_string());
            row_data.insert("attndims".to_string(), "0".to_string());
            row_data.insert("attcacheoff".to_string(), "-1".to_string());
            row_data.insert("atttypmod".to_string(), atttypmod.to_string());
            row_data.insert("attbyval".to_string(), if layout.attbyval { "t" } else { "f" }.to_string());
            row_data.insert("attstorage".to_string(), layout.attstorage.to_string());
            row_data.insert("attalign".to_string(), layout.attalign.to_string());
            row_data.insert("attnotnull".to_string(), if notnull { "t" } else { "f" }.to_string());
            row_data.insert("atthasdef".to_string(), if has_default { "t" } else { "f" }.to_string());
            row_data.insert("atthasmissing".to_string(), "f".to_string());
            row_data.insert("attidentity".to_string(), attidentity.to_string());
            row_data.insert("attgenerated".to_string(), attgenerated.to_string());
            row_data.insert("attisdropped".to_string(), "f".to_string());
            row_data.insert("attislocal".to_string(), "t".to_string());
            row_data.insert("attinhcount".to_string(), "0".to_string());
            row_data.insert("attcollation".to_string(), "0".to_string());

            // Add the default expression if available (non-standard pg_attribute extension)
            let adsrc = default_expr.unwrap_or_default();
            row_data.insert("adsrc".to_string(), adsrc.clone());
            
            let include_row = if let Some(selection) = &select.selection {
                evaluate_attribute_where(selection, &row_data, column_mapping, table_name)
                    .unwrap_or(true)
            } else {
                true
            };
            
            if include_row {
                // Build the complete row first
                let full_row = vec![
                    Some(table_oid.to_string().into_bytes()),              // 0: attrelid
                    Some(col_name.to_string().into_bytes()),               // 1: attname
                    Some(pg_type_oid.to_string().into_bytes()),            // 2: atttypid
                    Some("-1".to_string().into_bytes()),                   // 3: attstattarget
                    Some(attlen.to_string().into_bytes()),                 // 4: attlen
                    Some(((idx + 1) as i16).to_string().into_bytes()),    // 5: attnum (1-based)
                    Some("0".to_string().into_bytes()),                    // 6: attndims
                    Some("-1".to_string().into_bytes()),                   // 7: attcacheoff
                    Some(atttypmod.to_string().into_bytes()),              // 8: atttypmod
                    Some(if layout.attbyval { b"t".to_vec() } else { b"f".to_vec() }), // 9: attbyval
                    Some(layout.attstorage.as_bytes().to_vec()),        // 10: attstorage
                    Some(layout.attalign.as_bytes().to_vec()),          // 11: attalign
                    Some(if notnull { b"t".to_vec() } else { b"f".to_vec() }),   // 12: attnotnull
                    Some(if has_default { b"t".to_vec() } else { b"f".to_vec() }), // 13: atthasdef
                    Some(b"f".to_vec()),                                // 14: atthasmissing
                    Some(attidentity.to_string().into_bytes()),         // 15: attidentity
                    Some(attgenerated.to_string().into_bytes()),        // 16: attgenerated
                    Some(b"f".to_vec()),                                // 17: attisdropped
                    Some(b"t".to_vec()),                                // 18: attislocal
                    Some("0".to_string().into_bytes()),                    // 19: attinhcount
                    Some("0".to_string().into_bytes()),                    // 20: attcollation
                    None,                                                  // 21: attacl
                    None,                                                  // 22: attoptions
                    None,                                                  // 23: attfdwoptions
                    None,                                                  // 24: attmissingval
                    Some(adsrc.into_bytes()),                               // 25: adsrc
                ];
                
                // Project only the selected columns
                let mut projected_row = Vec::new();
                for &idx in selected_indices {
                    projected_row.push(full_row.get(idx).cloned().flatten());
                }
                
                rows.push(projected_row);
            }
        }
    }
    
    Ok(())
}

fn is_attrelid_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case("attrelid"),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|p| p.value.eq_ignore_ascii_case("attrelid")),
        Expr::Cast { expr, .. } | Expr::Nested(expr) => is_attrelid_expr(expr),
        _ => false,
    }
}

fn table_name_from_attrelid_rhs(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Nested(expr) => table_name_from_attrelid_rhs(expr),
        Expr::Cast { expr, data_type, .. }
            if matches!(data_type, sqlparser::ast::DataType::Regclass) =>
        {
            if let Expr::Value(sqlparser::ast::ValueWithSpan {
                value: SqlValue::SingleQuotedString(s), ..
            }) = expr.as_ref()
            {
                let name = s.split('.').next_back().unwrap_or(s);
                return (!name.is_empty()).then(|| name.to_string());
            }
            None
        }
        Expr::Subquery(query) => query
            .body
            .as_select()
            .and_then(|select| select.selection.as_ref())
            .and_then(extract_table_where_unique),
        _ => None,
    }
}

fn evaluate_attribute_where(
    expr: &Expr,
    row_data: &HashMap<String, String>,
    column_mapping: &HashMap<String, usize>,
    table_name: &str,
) -> Option<bool> {
    use sqlparser::ast::BinaryOperator;
    match expr {
        Expr::Nested(inner) => {
            evaluate_attribute_where(inner, row_data, column_mapping, table_name)
        }
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Not,
            expr: inner,
        } => evaluate_attribute_where(inner, row_data, column_mapping, table_name).map(|v| !v),
        Expr::BinaryOp { left, op, right }
            if matches!(op, BinaryOperator::And | BinaryOperator::Or) =>
        {
            let l = evaluate_attribute_where(left, row_data, column_mapping, table_name);
            let r = evaluate_attribute_where(right, row_data, column_mapping, table_name);
            if matches!(op, BinaryOperator::And) {
                match (l, r) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                }
            } else {
                match (l, r) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                }
            }
        }
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            let target = if is_attrelid_expr(left) {
                table_name_from_attrelid_rhs(right)
            } else if is_attrelid_expr(right) {
                table_name_from_attrelid_rhs(left)
            } else {
                None
            };
            if let Some(target) = target {
                return Some(table_name.eq_ignore_ascii_case(&target));
            }
            WhereEvaluator::evaluate_opt(expr, row_data, column_mapping)
        }
        _ => WhereEvaluator::evaluate_opt(expr, row_data, column_mapping),
    }
}

fn extract_table_filter(select: &Select) -> Option<String> {
    // Look for WHERE attrelid = 'schema.table'::regclass or similar
    // Also handle subquery pattern: WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'table')
    if let Some(selection) = &select.selection {
        debug!("extract_table_filter: checking WHERE clause: {}", selection);
        return extract_table_from_expr(selection);
    }
    debug!("extract_table_filter: no WHERE clause found");
    println!("PG_ATTRIBUTE DEBUG: no WHERE clause found");
    None
}

fn is_relname_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case("relname"),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|p| p.value.eq_ignore_ascii_case("relname")),
        Expr::Nested(expr) => is_relname_expr(expr),
        _ => false,
    }
}

fn extract_table_where_unique(expr: &Expr) -> Option<String> {
    use sqlparser::ast::BinaryOperator;
    match expr {
        Expr::Nested(inner) => extract_table_where_unique(inner),
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            let candidates = [
                extract_table_where_unique(left),
                extract_table_where_unique(right),
            ];
            let mut unique: Option<String> = None;
            for candidate in candidates.into_iter().flatten() {
                match &unique {
                    Some(existing) if !existing.eq_ignore_ascii_case(&candidate) => return None,
                    None => unique = Some(candidate),
                    _ => {}
                }
            }
            unique
        }
        Expr::BinaryOp { op: BinaryOperator::Or, .. } => None,
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } if is_relname_expr(left) => {
            if let Expr::Value(sqlparser::ast::ValueWithSpan {
                value: SqlValue::SingleQuotedString(s), ..
            }) = right.as_ref() {
                return Some(s.clone());
            }
            None
        }
        _ => None,
    }
}

fn extract_table_from_expr(expr: &Expr) -> Option<String> {    match expr {
        Expr::BinaryOp { left, op, right } => {
            if matches!(op, sqlparser::ast::BinaryOperator::Eq) {
                let is_attrelid = match left.as_ref() {
                    Expr::Identifier(ident) => ident.value.to_lowercase() == "attrelid",
                    Expr::CompoundIdentifier(parts) => {
                        parts.last().map(|p| p.value.to_lowercase() == "attrelid").unwrap_or(false)
                    }
                    _ => false,
                };

                // Also check for relname = 'table' patterns
                let is_relname = match left.as_ref() {
                    Expr::Identifier(ident) => ident.value.to_lowercase() == "relname",
                    Expr::CompoundIdentifier(parts) => {
                        parts.last().map(|p| p.value.to_lowercase() == "relname").unwrap_or(false)
                    }
                    _ => false,
                };

                if is_attrelid {
                    debug!("extract_table_from_expr: found attrelid =, checking right side: {}", right);

                    // Extract table name from right side
                    if let Expr::Cast { expr, .. } = right.as_ref()
                        && let Expr::Value(sqlparser::ast::ValueWithSpan {
                            value: SqlValue::SingleQuotedString(s), ..
                        }) = expr.as_ref() {
                            // Remove schema prefix if present
                            let table_name = s.split('.').next_back().unwrap_or(s);
                            debug!("extract_table_from_expr: found regclass cast table: {}", table_name);
                            return Some(table_name.to_string());
                        }

                    // Handle subquery pattern: (SELECT oid FROM pg_class WHERE relname = 'table')
                    if let Expr::Nested(subquery_expr) = right.as_ref() {
                        debug!("extract_table_from_expr: found nested subquery: {}", subquery_expr);
                        if let Expr::Subquery(subquery) = subquery_expr.as_ref() {
                            if let Some(select) = subquery.body.as_select() {
                                debug!("extract_table_from_expr: processing subquery SELECT");
                                if let Some(subquery_where) = &select.selection {
                                    return extract_table_where_unique(subquery_where);
                                }
                            }
                        }
                    }

                    // Handle direct subquery pattern: (SELECT oid FROM pg_class WHERE relname = 'table')
                    if let Expr::Subquery(subquery) = right.as_ref() {
                        debug!("extract_table_from_expr: found direct subquery: {}", right);
                        if let Some(select) = subquery.body.as_select() {
                            debug!("extract_table_from_expr: processing direct subquery SELECT");
                            if let Some(subquery_where) = &select.selection {
                                return extract_table_where_unique(subquery_where);
                            }
                        }
                    }

                    // Handle string matching as fallback
                    let where_str = format!("{}", expr);
                    debug!("extract_table_from_expr: fallback string matching on: {}", where_str);
                    if where_str.contains("relname") {
                        // Look for pattern like: relname = 'table_name'
                        if let Some(start) = where_str.find("relname = '") {
                            let start_pos = start + "relname = '".len();
                            if let Some(end_pos) = where_str[start_pos..].find('\'') {
                                let table_name = &where_str[start_pos..start_pos + end_pos];
                                debug!("extract_table_from_expr: found table via string matching: {}", table_name);
                                return Some(table_name.to_string());
                            }
                        }
                    }
                }

                if is_relname {
                    debug!("extract_table_from_expr: found relname =, checking right side: {}", right);
                    // Extract table name from right side for relname = 'table' patterns
                    if let Expr::Value(sqlparser::ast::ValueWithSpan {
                        value: SqlValue::SingleQuotedString(s), ..
                    }) = right.as_ref() {
                        debug!("extract_table_from_expr: found table name: {}", s);
                        return Some(s.clone());
                    }
                }
            }

        }
        Expr::Identifier(ident) if ident.value.to_lowercase() == "relname" => {
            debug!("extract_table_from_expr: found relname identifier (should be in = clause)");
        }
        _ => {
            debug!("extract_table_from_expr: no match for expression type: {:?}", expr);
        }
    }
    None
}

fn parse_pg_type(pg_type_str: &str) -> (i32, i16, i32) {
    // Parse PostgreSQL type string and return (oid, attlen, atttypmod)
    let type_upper = pg_type_str.to_uppercase();
    
    // Extract base type and modifiers
    let (base_type, type_mod) = if let Some(paren_pos) = type_upper.find('(') {
        let base = &type_upper[..paren_pos].trim();
        let mod_str = &type_upper[paren_pos+1..type_upper.len()-1];
        let mods: Vec<&str> = mod_str.split(',').map(|s| s.trim()).collect();
        (base.to_string(), Some(mods))
    } else {
        (type_upper.trim().to_string(), None)
    };
    
    // Map base type to OID and attlen
    let (oid, attlen) = match base_type.as_str() {
        "BOOL" | "BOOLEAN" => (PgType::Bool.to_oid(), 1),
        "INT2" | "SMALLINT" => (PgType::Int2.to_oid(), 2),
        "INT4" | "INT" | "INTEGER" => (PgType::Int4.to_oid(), 4),
        "INT8" | "BIGINT" => (PgType::Int8.to_oid(), 8),
        "FLOAT" => {
            if type_mod
                .as_ref()
                .and_then(|mods| mods.first())
                .and_then(|modifier| modifier.parse::<i32>().ok())
                .is_some_and(|precision| precision <= 24)
            {
                (PgType::Float4.to_oid(), 4)
            } else {
                (PgType::Float8.to_oid(), 8)
            }
        }
        "FLOAT4" | "REAL" => (PgType::Float4.to_oid(), 4),
        "FLOAT8" | "DOUBLE PRECISION" | "DOUBLE" => (PgType::Float8.to_oid(), 8),
        "TEXT" => (PgType::Text.to_oid(), -1),
        "VARCHAR" => (PgType::Varchar.to_oid(), -1),
        "CHAR" => (PgType::Char.to_oid(), -1),
        "BYTEA" => (PgType::Bytea.to_oid(), -1),
        "DATE" => (PgType::Date.to_oid(), 4),
        "TIME" => (PgType::Time.to_oid(), 8),
        "TIMESTAMP" => (PgType::Timestamp.to_oid(), 8),
        "TIMESTAMPTZ" => (PgType::Timestamptz.to_oid(), 8),
        "UUID" => (PgType::Uuid.to_oid(), 16),
        "JSON" => (PgType::Json.to_oid(), -1),
        "JSONB" => (PgType::Jsonb.to_oid(), -1),
        "NUMERIC" | "DECIMAL" => (PgType::Numeric.to_oid(), -1),
        _ => {
            // For unknown types, return the original type name's OID if it looks like an ENUM
            // ENUMs are stored as the type name itself in __pgsqlite_schema
            // We'll need to look it up from the database, but for now return TEXT
            (PgType::Text.to_oid(), -1)
        }
    };
    
    // Calculate atttypmod
    let atttypmod = match base_type.as_str() {
        "VARCHAR" | "CHAR" => {
            if let Some(mods) = type_mod {
                if let Ok(len) = mods[0].parse::<i32>() {
                    len + 4 // PostgreSQL adds 4 to the length
                } else {
                    -1
                }
            } else {
                -1
            }
        }
        "NUMERIC" | "DECIMAL" => {
            if let Some(mods) = type_mod {
                if mods.len() >= 2 {
                    if let (Ok(precision), Ok(scale)) = (mods[0].parse::<i32>(), mods[1].parse::<i32>()) {
                        ((precision << 16) | scale) + 4
                    } else {
                        -1
                    }
                } else if let Ok(precision) = mods[0].parse::<i32>() {
                    (precision << 16) + 4
                } else {
                    -1
                }
            } else {
                -1
            }
        }
        _ => -1,
    };
    
    (oid, attlen, atttypmod)
}

fn map_sqlite_to_pg_type(sqlite_type: &str) -> (i32, i16, i32) {
    let type_upper = sqlite_type.to_uppercase();
    
    // SQLite is very flexible with types, try to match common patterns
    let (oid, attlen) = if type_upper.contains("INT") {
        if type_upper.contains("BIGINT") || type_upper.contains("INT8") {
            (PgType::Int8.to_oid(), 8)
        } else if type_upper.contains("SMALLINT") || type_upper.contains("INT2") {
            (PgType::Int2.to_oid(), 2)
        } else {
            (PgType::Int4.to_oid(), 4)
        }
    } else if type_upper.contains("REAL") || type_upper.contains("FLOAT") || type_upper.contains("DOUBLE") {
        if type_upper.contains("DOUBLE") {
            (PgType::Float8.to_oid(), 8)
        } else {
            (PgType::Float4.to_oid(), 4)
        }
    } else if type_upper.contains("BOOL") {
        (PgType::Bool.to_oid(), 1)
    } else if type_upper.contains("BLOB") || type_upper.contains("BYTEA") {
        (PgType::Bytea.to_oid(), -1)
    } else if type_upper.contains("DATE") && !type_upper.contains("TIME") {
        (PgType::Date.to_oid(), 4)
    } else if type_upper.contains("TIME") && !type_upper.contains("STAMP") {
        (PgType::Time.to_oid(), 8)
    } else if type_upper.contains("TIMESTAMP") {
        (PgType::Timestamp.to_oid(), 8)
    } else if type_upper.contains("NUMERIC") || type_upper.contains("DECIMAL") {
        (PgType::Numeric.to_oid(), -1)
    } else if type_upper.contains("UUID") {
        (PgType::Uuid.to_oid(), 16)
    } else if type_upper.contains("JSON") {
        (PgType::Json.to_oid(), -1)
    } else if type_upper.contains("VARCHAR") {
        (PgType::Varchar.to_oid(), -1)
    } else if type_upper.contains("CHAR") {
        (PgType::Char.to_oid(), -1)
    } else {
        // Default to TEXT for SQLite's flexible typing
        (PgType::Text.to_oid(), -1)
    };
    
    (oid, attlen, -1) // atttypmod = -1 for no modifier
}



#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_declared_float_types_map_to_float_oids() {
        assert_eq!(parse_pg_type("DOUBLE").0, PgType::Float8.to_oid());
        assert_eq!(parse_pg_type("FLOAT").0, PgType::Float8.to_oid());
        assert_eq!(parse_pg_type("FLOAT(24)").0, PgType::Float4.to_oid());
        assert_eq!(parse_pg_type("FLOAT(25)").0, PgType::Float8.to_oid());
    }
}
