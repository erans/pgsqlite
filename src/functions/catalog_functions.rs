use rusqlite::{Connection, Result, functions::FunctionFlags};
use tracing::debug;

/// Register PostgreSQL catalog-related functions
pub fn register_catalog_functions(conn: &Connection) -> Result<()> {
    debug!("Registering catalog functions");
    
    // pg_table_is_visible(oid) - checks if table is in search path
    // For SQLite, all tables are visible
    conn.create_scalar_function(
        "pg_table_is_visible",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            // Accept either integer or text OID
            // Try to get as i64 first, if that fails try as string and parse
            let _oid = match ctx.get::<i64>(0) {
                Ok(oid) => oid,
                Err(_) => {
                    // Try as string
                    let oid_str: String = ctx.get(0)?;
                    oid_str.parse::<i64>().unwrap_or(0)
                }
            };
            // In SQLite, all tables are visible
            // Return 1 for true (SQLite boolean convention)
            Ok(1i32)
        },
    )?;
    
    // Note: SQLite doesn't support schema-qualified function names,
    // so we handle pg_catalog.pg_table_is_visible through query rewriting
    
    // regclass type cast function
    conn.create_scalar_function(
        "regclass",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let table_name: String = ctx.get(0)?;
            let oid = unsafe {
                ctx.get_connection()
                    .ok()
                    .and_then(|conn| {
                        crate::catalog::oid_registry::lookup_relation_oid(&conn, &table_name)
                            .ok()
                            .flatten()
                    })
            }
            .unwrap_or_else(|| crate::utils::generate_table_oid(&table_name));
            Ok(oid as i32)
        },
    )?;
    
    // __pgsqlite_table_oid(name) - canonical relation OID used by catalog views.
    conn.create_scalar_function(
        "__pgsqlite_table_oid",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let name: Option<String> = ctx.get(0)?;
            Ok(name.map(|n| {
                let oid = unsafe {
                    ctx.get_connection()
                        .ok()
                        .and_then(|conn| {
                            crate::catalog::oid_registry::lookup_relation_oid(&conn, &n)
                                .ok()
                                .flatten()
                        })
                }
                .unwrap_or_else(|| crate::utils::generate_table_oid(&n));
                i64::from(oid)
            }))
        },
    )?;

    // __pgsqlite_function_oid(name) - shared function-comment OID for pg_proc.
    conn.create_scalar_function(
        "__pgsqlite_function_oid",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let name: Option<String> = ctx.get(0)?;
            Ok(name.map(|n| i64::from(crate::metadata::ObjectResolver::resolve_function_oid(&n))))
        },
    )?;

    // __pgsqlite_relnamespace(name) - namespace OID for a relation.
    // Lets catalog views ask "is this relation ours?" by exact name rather than
    // by prefix. Returns NULL for NULL input so a view row degrades rather than
    // failing the query.
    conn.create_scalar_function(
        "__pgsqlite_relnamespace",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let name: Option<String> = ctx.get(0)?;
            Ok(name.map(|n| crate::catalog::internal_relations::relnamespace(&n)))
        },
    )?;

    // Column type metadata for the information_schema.columns view. Four
    // scalar functions rather than one, because a SQLite scalar UDF returns a
    // single value and the view needs four fields from the same input.
    macro_rules! register_column_info_fn {
        ($name:literal, $field:ident) => {
            conn.create_scalar_function(
                $name,
                1,
                FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
                |ctx| {
                    let pg_type: Option<String> = ctx.get(0)?;
                    let value: Option<i32> = pg_type
                        .and_then(|t| crate::catalog::column_type_info::pg_column_info(&t).$field);
                    Ok(value)
                },
            )?;
        };
    }

    conn.create_scalar_function(
        "__pgsqlite_pg_data_type",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| crate::catalog::column_type_info::pg_column_info(&t).data_type))
        },
    )?;

    register_column_info_fn!("__pgsqlite_char_max_length", character_maximum_length);
    register_column_info_fn!("__pgsqlite_char_octet_length", character_octet_length);
    register_column_info_fn!("__pgsqlite_numeric_precision", numeric_precision);
    register_column_info_fn!("__pgsqlite_numeric_scale", numeric_scale);

    conn.create_scalar_function(
        "__pgsqlite_view_definition",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let sql: Option<String> = ctx.get(0)?;
            Ok(sql.map(|sql| extract_view_definition(&sql)))
        },
    )?;

    conn.create_scalar_function(
        "__pgsqlite_relation_column_type",
        2,
        FunctionFlags::SQLITE_UTF8,
        |ctx| {
            let relation: Option<String> = ctx.get(0)?;
            let column: Option<String> = ctx.get(1)?;
            let (Some(relation), Some(column)) = (relation, column) else {
                return Ok(None);
            };
            let conn = unsafe { ctx.get_connection() }?;
            Ok(crate::catalog::view_column_type::relation_column_type(
                &conn, &relation, &column,
            ))
        },
    )?;

    conn.create_scalar_function(
        "__pgsqlite_pg_type_oid",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| {
                crate::types::SchemaTypeMapper::pg_type_string_to_oid(&t) as i64
            }))
        },
    )?;

    for (name, func) in [
        ("__pgsqlite_attlen", crate::catalog::column_type_info::pg_attlen as fn(&str) -> i32),
        ("__pgsqlite_atttypmod", crate::catalog::column_type_info::pg_atttypmod),
    ] {
        conn.create_scalar_function(
            name,
            1,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
            move |ctx| {
                let pg_type: Option<String> = ctx.get(0)?;
                Ok(pg_type.map(|t| func(&t)))
            },
        )?;
    }
    conn.create_scalar_function(
        "__pgsqlite_attbyval",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| if crate::catalog::column_type_info::pg_type_layout(&t).attbyval { 1 } else { 0 }))
        },
    )?;
    conn.create_scalar_function(
        "__pgsqlite_attstorage",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| crate::catalog::column_type_info::pg_type_layout(&t).attstorage))
        },
    )?;
    conn.create_scalar_function(
        "__pgsqlite_attalign",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| crate::catalog::column_type_info::pg_type_layout(&t).attalign))
        },
    )?;

    conn.create_scalar_function(
        "__pgsqlite_array_element_type",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| crate::catalog::column_type_info::array_element_type(&t)))
        },
    )?;

    conn.create_scalar_function(
        "__pgsqlite_udt_name",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pg_type: Option<String> = ctx.get(0)?;
            Ok(pg_type.map(|t| crate::catalog::column_type_info::pg_column_info(&t).udt_name))
        },
    )?;

    conn.create_scalar_function(
        "__pgsqlite_parse_bool",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            use rusqlite::types::ValueRef;
            match ctx.get_raw(0) {
                ValueRef::Null => Ok(None),
                ValueRef::Integer(value) if value == 0 || value == 1 => Ok(Some(value)),
                ValueRef::Text(bytes) => {
                    let text = std::str::from_utf8(bytes).map_err(|e| {
                        rusqlite::Error::UserFunctionError(Box::new(e))
                    })?;
                    match text.trim().to_ascii_lowercase().as_str() {
                        "t" | "true" | "y" | "yes" | "on" | "1" => Ok(Some(1)),
                        "f" | "false" | "n" | "no" | "off" | "0" => Ok(Some(0)),
                        _ => Err(rusqlite::Error::UserFunctionError(
                            format!("invalid input syntax for type boolean: {text}").into(),
                        )),
                    }
                }
                _ => Err(rusqlite::Error::UserFunctionError(
                    "invalid input syntax for type boolean".into(),
                )),
            }
        },
    )?;

    debug!("Catalog functions registered successfully");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_pg_table_is_visible() {
        let conn = Connection::open_in_memory().unwrap();
        register_catalog_functions(&conn).unwrap();
        
        // Test with any OID - should always return true
        let result: bool = conn
            .query_row("SELECT pg_table_is_visible(12345)", [], |row| row.get(0))
            .unwrap();
        assert!(result);
    }
    
    #[test]
    fn test_regclass_cast() {
        let conn = Connection::open_in_memory().unwrap();
        register_catalog_functions(&conn).unwrap();
        
        // Test regclass cast
        let oid: i32 = conn
            .query_row("SELECT regclass('test_table')", [], |row| row.get(0))
            .unwrap();
        assert!(oid > 0);
        
        // Same table name should produce same OID
        let oid2: i32 = conn
            .query_row("SELECT regclass('test_table')", [], |row| row.get(0))
            .unwrap();
        assert_eq!(oid, oid2);
    }
}

pub fn extract_view_definition(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut saw_view = false;
    while i < len {
        let ch = bytes[i];
        if ch.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if ch == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if ch == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        if matches!(ch, b'"' | b'\'' | b'`') {
            let quote = ch;
            i += 1;
            while i < len {
                if bytes[i] == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if ch == b'[' {
            i += 1;
            while i < len && bytes[i] != b']' {
                i += 1;
            }
            i += 1;
            continue;
        }
        if ch == b'(' {
            let mut depth = 1usize;
            i += 1;
            while i < len && depth > 0 {
                match bytes[i] {
                    b'(' => depth += 1,
                    b')' => depth -= 1,
                    b'"' | b'\'' | b'`' => {
                        let quote = bytes[i];
                        i += 1;
                        while i < len {
                            if bytes[i] == quote {
                                if i + 1 < len && bytes[i + 1] == quote {
                                    i += 1;
                                } else {
                                    break;
                                }
                            }
                            i += 1;
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            continue;
        }
        if ch.is_ascii_alphanumeric() || ch == b'_' || ch == b'$' {
            let start = i;
            while i < len
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            let word = &sql[start..i];
            if !saw_view {
                if word.eq_ignore_ascii_case("VIEW") {
                    saw_view = true;
                }
            } else if word.eq_ignore_ascii_case("AS") {
                return sql[i..].trim_start().to_string();
            }
            continue;
        }
        i += 1;
    }
    sql.trim().to_string()
}

#[cfg(test)]
mod view_definition_tests {
    use super::extract_view_definition;

    #[test]
    fn extracts_query_with_various_as_whitespace() {
        assert_eq!(extract_view_definition("CREATE VIEW v AS SELECT 1"), "SELECT 1");
        assert_eq!(
            extract_view_definition("CREATE VIEW v\nAS SELECT 1"),
            "SELECT 1"
        );
        assert_eq!(
            extract_view_definition("CREATE VIEW v\tAS SELECT 1"),
            "SELECT 1"
        );
        assert_eq!(
            extract_view_definition("CREATE VIEW v (a, b) AS\n SELECT 1"),
            "SELECT 1"
        );
        assert_eq!(
            extract_view_definition("CREATE VIEW v /* AS note */ AS SELECT 1"),
            "SELECT 1"
        );
        assert_eq!(
            extract_view_definition("CREATE VIEW v -- AS note\nAS SELECT 1"),
            "SELECT 1"
        );
    }
}
