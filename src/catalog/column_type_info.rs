//! PostgreSQL type string to `information_schema` column metadata.
//!
//! Moved out of `CatalogInterceptor::map_sqlite_type_to_pg_column_info` when the
//! `information_schema.columns` handler was deleted, so the views could keep
//! reporting `character_maximum_length`, `numeric_precision` and `numeric_scale`.
//!
//! Input is the declared PostgreSQL type from `__pgsqlite_schema.pg_type`
//! (`VARCHAR(50)`, `NUMERIC(10,2)`, `TIMESTAMPTZ`), falling back to the SQLite
//! declared type for databases created outside pgsqlite. Deriving from the
//! string rather than an OID is deliberate — an OID cannot carry the modifier.

/// The four `information_schema.columns` fields that depend on a column's type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgColumnInfo {
    pub data_type: String,
    pub character_maximum_length: Option<i32>,
    pub character_octet_length: Option<i32>,
    pub numeric_precision: Option<i32>,
    pub numeric_scale: Option<i32>,
    pub udt_name: String,
}

const UNBOUNDED_TEXT_OCTETS: i32 = 1_073_741_824;

impl PgColumnInfo {
    fn plain(data_type: &str, udt_name: &str) -> Self {
        Self {
            data_type: data_type.to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_scale: None,
            udt_name: udt_name.to_string(),
        }
    }

    fn integral(data_type: &str, udt_name: &str, precision: i32) -> Self {
        Self {
            data_type: data_type.to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(precision),
            numeric_scale: Some(0),
            udt_name: udt_name.to_string(),
        }
    }
}


fn strip_array_suffixes(input: &str) -> Option<&str> {
    let mut element = input.trim();
    let mut saw_array = false;
    loop {
        let trimmed = element.trim_end();
        if !trimmed.ends_with(']') {
            break;
        }
        let Some(open) = trimmed.rfind('[') else {
            break;
        };
        let inside = &trimmed[open + 1..trimmed.len() - 1];
        if !inside.is_empty() && !inside.chars().all(|c| c.is_ascii_digit()) {
            break;
        }
        saw_array = true;
        element = trimmed[..open].trim_end();
    }
    saw_array.then_some(element)
}

/// Strip all trailing array dimensions from a declared type string.
pub fn array_element_type(pg_type: &str) -> String {
    strip_array_suffixes(pg_type)
        .unwrap_or(pg_type.trim())
        .to_lowercase()
}

/// Split `NUMERIC(10,2)` into `("NUMERIC", ["10", "2"], "")`.
fn split_modifier(upper: &str) -> (&str, Vec<&str>, &str) {
    match (upper.find('('), upper.rfind(')')) {
        (Some(open), Some(close)) if close > open => {
            let base = upper[..open].trim();
            let params = upper[open + 1..close]
                .split(',')
                .map(|p| p.trim())
                .collect();
            let suffix = upper[close + 1..].trim();
            (base, params, suffix)
        }
        _ => (upper.trim(), Vec::new(), ""),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PgTypeLayout {
    pub attlen: i32,
    pub attbyval: bool,
    pub attstorage: &'static str,
    pub attalign: &'static str,
}

pub fn pg_type_layout(pg_type: &str) -> PgTypeLayout {
    let udt = pg_column_info(pg_type).udt_name;
    let layout = |attlen, attbyval, attstorage, attalign| PgTypeLayout {
        attlen,
        attbyval,
        attstorage,
        attalign,
    };
    if udt.starts_with('_') {
        return layout(-1, false, "x", "d");
    }
    match udt.as_str() {
        "bool" => layout(1, true, "p", "c"),
        "int2" => layout(2, true, "p", "s"),
        "int4" => layout(4, true, "p", "i"),
        "int8" => layout(8, true, "p", "d"),
        "float4" => layout(4, true, "p", "i"),
        "float8" => layout(8, true, "p", "d"),
        "money" => layout(8, true, "p", "d"),
        "date" => layout(4, true, "p", "i"),
        "time" => layout(8, true, "p", "d"),
        "timetz" => layout(12, false, "p", "d"),
        "timestamp" | "timestamptz" => layout(8, true, "p", "d"),
        "interval" => layout(16, false, "p", "d"),
        "uuid" => layout(16, false, "p", "c"),
        "text" | "varchar" | "bpchar" | "bytea" | "json" | "jsonb" | "bit" | "varbit" => {
            layout(-1, false, "x", "i")
        }
        "numeric" => layout(-1, false, "m", "i"),
        "inet" | "cidr" => layout(-1, false, "x", "i"),
        "macaddr" => layout(6, false, "p", "i"),
        "macaddr8" => layout(8, false, "p", "d"),
        "int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange" => {
            layout(-1, false, "x", "d")
        }
        _ => layout(4, true, "p", "i"),
    }
}

/// PostgreSQL `pg_attribute.attlen` for a declared type (handler-compatible).
pub fn pg_attlen(pg_type: &str) -> i32 {
    pg_type_layout(pg_type).attlen
}

/// PostgreSQL `pg_attribute.atttypmod` for a declared type (handler-compatible).
pub fn pg_atttypmod(pg_type: &str) -> i32 {
    let info = pg_column_info(pg_type);
    if matches!(info.udt_name.as_str(), "varchar" | "bpchar") {
        return info.character_maximum_length.map_or(-1, |n| n + 4);
    }
    if info.udt_name == "numeric"
        && let Some(precision) = info.numeric_precision
    {
        let scale = info.numeric_scale.unwrap_or(0);
        return ((precision << 16) | scale) + 4;
    }
    if matches!(info.udt_name.as_str(), "time" | "timetz" | "timestamp" | "timestamptz" | "bit" | "varbit") {
        let upper = pg_type.to_uppercase();
        if let Some(open) = upper.find('(') {
            let precision = upper[open + 1..]
                .split(')')
                .next()
                .and_then(|p| p.trim().parse::<i32>().ok());
            if let Some(precision) = precision {
                return precision;
            }
        }
    }
    -1
}

pub fn pg_column_info(pg_type: &str) -> PgColumnInfo {
    let upper = pg_type.trim().to_uppercase();

    // Array types report `ARRAY`, with the element type in udt_name in real
    // PostgreSQL. Checked before modifiers so `NUMERIC(10,2)[]` is an array.
    if let Some(element) = strip_array_suffixes(&upper) {
        let element_info = pg_column_info(element);
        return PgColumnInfo {
            data_type: "ARRAY".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_scale: None,
            udt_name: format!("_{}", element_info.udt_name),
        };
    }

    let (base, params, suffix) = split_modifier(&upper);
    let base = if suffix.is_empty() {
        base.to_string()
    } else {
        format!("{base} {suffix}")
    };
    let param = |i: usize| params.get(i).and_then(|p| p.parse::<i32>().ok());

    match base.as_str() {
        "VARCHAR" | "CHARACTER VARYING" => PgColumnInfo {
            data_type: "character varying".to_string(),
            character_maximum_length: param(0),
            character_octet_length: Some(
                param(0)
                    .map(|length| length.saturating_mul(4))
                    .unwrap_or(UNBOUNDED_TEXT_OCTETS),
            ),
            numeric_precision: None,
            numeric_scale: None,
            udt_name: "varchar".to_string(),
        },
        "CHAR" | "CHARACTER" | "BPCHAR" => {
            let length = param(0).unwrap_or(1);
            PgColumnInfo {
                data_type: "character".to_string(),
                character_maximum_length: Some(length),
                character_octet_length: Some(length.saturating_mul(4)),
                numeric_precision: None,
                numeric_scale: None,
                udt_name: "bpchar".to_string(),
            }
        }
        "NUMERIC" | "DECIMAL" => PgColumnInfo {
            data_type: "numeric".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: param(0),
            // A precision with no scale means scale 0; no precision means
            // unconstrained, where PostgreSQL reports NULL for both.
            numeric_scale: param(1).or(param(0).map(|_| 0)),
            udt_name: "numeric".to_string(),
        },

        "SMALLINT" | "INT2" | "SMALLSERIAL" => {
            PgColumnInfo::integral("smallint", "int2", 16)
        }
        "INTEGER" | "INT" | "INT4" | "SERIAL" => {
            PgColumnInfo::integral("integer", "int4", 32)
        }
        "BIGINT" | "INT8" | "BIGSERIAL" => PgColumnInfo::integral("bigint", "int8", 64),

        "REAL" | "FLOAT4" => PgColumnInfo {
            data_type: "real".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(24),
            numeric_scale: None,
            udt_name: "float4".to_string(),
        },
        "FLOAT" => {
            let is_single = param(0).is_some_and(|p| p <= 24);
            if is_single {
                PgColumnInfo {
                    data_type: "real".to_string(),
                    character_maximum_length: None,
                    character_octet_length: None,
                    numeric_precision: Some(24),
                    numeric_scale: None,
                    udt_name: "float4".to_string(),
                }
            } else {
                PgColumnInfo {
                    data_type: "double precision".to_string(),
                    character_maximum_length: None,
                    character_octet_length: None,
                    numeric_precision: Some(53),
                    numeric_scale: None,
                    udt_name: "float8".to_string(),
                }
            }
        }
        "DOUBLE PRECISION" | "FLOAT8" | "DOUBLE" => PgColumnInfo {
            data_type: "double precision".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(53),
            numeric_scale: None,
            udt_name: "float8".to_string(),
        },

        "TEXT" => PgColumnInfo {
            data_type: "text".to_string(),
            character_maximum_length: None,
            character_octet_length: Some(UNBOUNDED_TEXT_OCTETS),
            numeric_precision: None,
            numeric_scale: None,
            udt_name: "text".to_string(),
        },
        "BYTEA" | "BLOB" => PgColumnInfo::plain("bytea", "bytea"),
        "BOOLEAN" | "BOOL" => PgColumnInfo::plain("boolean", "bool"),
        "UUID" => PgColumnInfo::plain("uuid", "uuid"),
        "JSON" => PgColumnInfo::plain("json", "json"),
        "JSONB" => PgColumnInfo::plain("jsonb", "jsonb"),
        "BIT" => PgColumnInfo {
            data_type: "bit".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_scale: None,
            udt_name: "bit".to_string(),
        },
        "BIT VARYING" | "VARBIT" => PgColumnInfo {
            data_type: "bit varying".to_string(),
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_scale: None,
            udt_name: "varbit".to_string(),
        },
        "MONEY" => PgColumnInfo::plain("money", "money"),
        "INTERVAL" => PgColumnInfo::plain("interval", "interval"),

        "DATE" => PgColumnInfo::plain("date", "date"),
        "TIME" | "TIME WITHOUT TIME ZONE" => {
            PgColumnInfo::plain("time without time zone", "time")
        }
        "TIMETZ" | "TIME WITH TIME ZONE" => {
            PgColumnInfo::plain("time with time zone", "timetz")
        }
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP WITHOUT TIME ZONE" => {
            PgColumnInfo::plain("timestamp without time zone", "timestamp")
        }
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => {
            PgColumnInfo::plain("timestamp with time zone", "timestamptz")
        }

        // External SQLite declarations fall back to affinity before treating
        // the unknown type as a UDT/enum.
        _ => {
            if base.contains("INT") {
                PgColumnInfo::integral("integer", "int4", 32)
            } else if base.contains("CHAR") || base.contains("TEXT") || base.contains("CLOB") {
                PgColumnInfo {
                    data_type: "text".to_string(),
                    character_maximum_length: None,
                    character_octet_length: Some(UNBOUNDED_TEXT_OCTETS),
                    numeric_precision: None,
                    numeric_scale: None,
                    udt_name: "text".to_string(),
                }
            } else if base.contains("REAL") || base.contains("FLOA") || base.contains("DOUB") {
                PgColumnInfo {
                    data_type: "real".to_string(),
                    character_maximum_length: None,
                    character_octet_length: None,
                    numeric_precision: Some(24),
                    numeric_scale: None,
                    udt_name: "float4".to_string(),
                }
            } else {
                PgColumnInfo {
                    data_type: "text".to_string(),
                    character_maximum_length: None,
                    character_octet_length: None,
                    numeric_precision: None,
                    numeric_scale: None,
                    udt_name: if pg_type.trim().is_empty() {
                        "text".to_string()
                    } else {
                        pg_type.trim().to_lowercase()
                    },
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dt(pg_type: &str) -> String {
        pg_column_info(pg_type).data_type
    }

    /// Types the deleted handler already got right. These must not regress.
    #[test]
    fn preserves_correct_handler_behavior() {
        assert_eq!(dt("INTEGER"), "integer");
        assert_eq!(dt("TEXT"), "text");
        assert_eq!(dt("BOOLEAN"), "boolean");
        assert_eq!(dt("UUID"), "uuid");
        assert_eq!(dt("JSONB"), "jsonb");
        assert_eq!(dt("NUMERIC(10,2)"), "numeric");
        assert_eq!(dt("VARCHAR(50)"), "character varying");
        assert_eq!(dt("TIMESTAMP"), "timestamp without time zone");
        assert_eq!(dt("DATE"), "date");
        assert_eq!(dt("BLOB"), "bytea");
    }

    /// Types the deleted handler got wrong. Measured in the spec.
    #[test]
    fn fixes_types_the_handler_reported_as_text() {
        assert_eq!(dt("SERIAL"), "integer");
        assert_eq!(dt("BIGSERIAL"), "bigint");
        assert_eq!(dt("TIMESTAMPTZ"), "timestamp with time zone");
        assert_eq!(dt("TIMESTAMP WITH TIME ZONE"), "timestamp with time zone");
        assert_eq!(dt("TIMETZ"), "time with time zone");
        assert_eq!(dt("TIME WITH TIME ZONE"), "time with time zone");
        assert_eq!(dt("TIME"), "time without time zone");
    }

    #[test]
    fn array_types_report_array() {
        assert_eq!(dt("TEXT[]"), "ARRAY");
        assert_eq!(dt("INTEGER[]"), "ARRAY");
        assert_eq!(dt("NUMERIC(10,2)[]"), "ARRAY");
        assert_eq!(pg_column_info("TEXT[]").udt_name, "_text");
        assert_eq!(pg_column_info("INTEGER[]").udt_name, "_int4");
        assert_eq!(pg_column_info("INTEGER[][]").udt_name, "_int4");
        assert_eq!(pg_column_info("INTEGER[3]").udt_name, "_int4");
        assert_eq!(pg_column_info("INTEGER[3][4]").udt_name, "_int4");
        assert_eq!(pg_column_info("NUMERIC(10,2)[]").udt_name, "_numeric");
    }

    #[test]
    fn octet_length_and_udt_name_match_postgresql() {
        let varchar = pg_column_info("VARCHAR(50)");
        assert_eq!(varchar.character_octet_length, Some(200));
        assert_eq!(varchar.udt_name, "varchar");

        let char = pg_column_info("CHAR");
        assert_eq!(char.character_maximum_length, Some(1));
        assert_eq!(char.character_octet_length, Some(4));
        assert_eq!(char.udt_name, "bpchar");

        let text = pg_column_info("TEXT");
        assert_eq!(text.character_octet_length, Some(1_073_741_824));
        assert_eq!(text.udt_name, "text");

        assert_eq!(pg_column_info("INTEGER").udt_name, "int4");
        assert_eq!(pg_column_info("BIGINT").udt_name, "int8");
        assert_eq!(pg_column_info("BOOLEAN").udt_name, "bool");
        assert_eq!(pg_column_info("TIMESTAMPTZ").udt_name, "timestamptz");
        assert_eq!(
            pg_column_info("TIMESTAMP(6) WITH TIME ZONE").data_type,
            "timestamp with time zone"
        );
        assert_eq!(
            pg_column_info("TIMESTAMP(6) WITH TIME ZONE").udt_name,
            "timestamptz"
        );
        assert_eq!(
            pg_column_info("TIME(6) WITH TIME ZONE").udt_name,
            "timetz"
        );
        assert_eq!(
            pg_column_info("TIMESTAMP(6) WITH TIME ZONE[]").udt_name,
            "_timestamptz"
        );
        let f24 = pg_column_info("FLOAT(24)");
        assert_eq!(f24.data_type, "real");
        assert_eq!(f24.numeric_precision, Some(24));
        assert_eq!(f24.udt_name, "float4");
        let f25 = pg_column_info("FLOAT(25)");
        assert_eq!(f25.data_type, "double precision");
        assert_eq!(f25.numeric_precision, Some(53));
        assert_eq!(f25.udt_name, "float8");
        assert_eq!(pg_column_info("FLOAT").udt_name, "float8");
        assert_eq!(pg_column_info("BIT(8)").udt_name, "bit");
        assert_eq!(pg_column_info("BIT(8)").character_maximum_length, None);
        assert_eq!(pg_column_info("BIT VARYING(32)").udt_name, "varbit");
        assert_eq!(pg_column_info("BIT VARYING(32)").character_maximum_length, None);
        assert_eq!(pg_column_info("BIT(8)[]").udt_name, "_bit");
        assert_eq!(pg_column_info("BIT VARYING(32)[]").udt_name, "_varbit");
    }

    #[test]
    fn character_maximum_length_comes_from_the_modifier() {
        assert_eq!(pg_column_info("VARCHAR(50)").character_maximum_length, Some(50));
        assert_eq!(pg_column_info("CHAR(8)").character_maximum_length, Some(8));
        assert_eq!(pg_column_info("VARCHAR").character_maximum_length, None);
        assert_eq!(pg_column_info("TEXT").character_maximum_length, None);
    }

    #[test]
    fn numeric_precision_and_scale_come_from_the_modifier() {
        let info = pg_column_info("NUMERIC(10,2)");
        assert_eq!(info.numeric_precision, Some(10));
        assert_eq!(info.numeric_scale, Some(2));

        let info = pg_column_info("DECIMAL(38)");
        assert_eq!(info.numeric_precision, Some(38));
        assert_eq!(info.numeric_scale, Some(0));

        let info = pg_column_info("NUMERIC");
        assert_eq!(info.numeric_precision, None);
        assert_eq!(info.numeric_scale, None);
    }

    /// PostgreSQL reports precision and scale for integer types too.
    #[test]
    fn integer_types_report_binary_precision() {
        let info = pg_column_info("INTEGER");
        assert_eq!(info.numeric_precision, Some(32));
        assert_eq!(info.numeric_scale, Some(0));

        let info = pg_column_info("BIGINT");
        assert_eq!(info.numeric_precision, Some(64));
        assert_eq!(info.numeric_scale, Some(0));
    }

    /// Text is the safe fallback: matches both the deleted handler's final
    /// branch and the view's `ELSE 'text'`. ENUM types land here (#88 non-goal).
    #[test]
    fn unknown_types_fall_back_to_text() {
        assert_eq!(dt("my_enum_type"), "text");
        assert_eq!(dt(""), "text");
    }

    #[test]
    fn external_declarations_keep_sqlite_affinity_fallback() {
        let tinyint = pg_column_info("TINYINT");
        assert_eq!(tinyint.data_type, "integer");
        assert_eq!(tinyint.numeric_precision, Some(32));
        assert_eq!(tinyint.udt_name, "int4");
        assert_eq!(dt("TINYTEXT"), "text");
        assert_eq!(pg_column_info("MYFLOAT").data_type, "real");
    }

    #[test]
    fn case_is_insensitive() {
        assert_eq!(dt("varchar(50)"), "character varying");
        assert_eq!(dt("TimestampTZ"), "timestamp with time zone");
    }

    #[test]
    fn udfs_are_callable_from_sql() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        crate::functions::register_all_functions(&conn).unwrap();

        let (dt, len): (String, Option<i32>) = conn
            .query_row(
                "SELECT __pgsqlite_pg_data_type('VARCHAR(50)'), __pgsqlite_char_max_length('VARCHAR(50)')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(dt, "character varying");
        assert_eq!(len, Some(50));

        let (p, s): (Option<i32>, Option<i32>) = conn
            .query_row(
                "SELECT __pgsqlite_numeric_precision('NUMERIC(10,2)'), __pgsqlite_numeric_scale('NUMERIC(10,2)')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((p, s), (Some(10), Some(2)));

        let dt: Option<String> = conn
            .query_row("SELECT __pgsqlite_pg_data_type(NULL)", [], |r| r.get(0))
            .unwrap();
        assert_eq!(dt, None);
    }
}
