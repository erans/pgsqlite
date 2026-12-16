//! Central OID generation module to ensure consistency across the codebase

const OID_MIN: u32 = 16_384;
const OID_SPAN: u32 = 2_000_000_000;

/// Deterministic FNV-1a hash mapped into the positive, i32-safe user OID range.
/// Unlike `DefaultHasher`, this is stable across Rust releases. Every name-based
/// OID producer (views, Rust catalog handlers, to_regclass, comments) uses this
/// one function so joins on OIDs resolve to the same relation.
fn stable_oid(name: &str) -> u32 {
    let mut hash: u32 = 2_166_136_261;
    for byte in name.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(16_777_619);
    }
    OID_MIN + (hash % OID_SPAN)
}

/// Generate a stable, low-collision OID from a name.
pub fn generate_oid(name: &str) -> u32 {
    stable_oid(name)
}

/// Generate OID as i32 (for functions that need signed integers)
pub fn generate_oid_i32(name: &str) -> i32 {
    generate_oid(name) as i32
}

/// Generate OID as String (for database storage)
pub fn generate_oid_string(name: &str) -> String {
    generate_oid(name).to_string()
}

/// Generate the canonical table-identity OID from a name.
/// Shared by the `__pgsqlite_table_oid` SQLite UDF (used by catalog views) and
/// every Rust site that produces attrelid, conrelid, indrelid, etc.
pub fn generate_table_oid(name: &str) -> u32 {
    stable_oid(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_oid_generation_consistency() {
        let oid1 = generate_oid("test_table");
        let oid2 = generate_oid("test_table");
        assert_eq!(oid1, oid2);

        let oid3 = generate_oid("other_table");
        assert_ne!(oid1, oid3);
    }

    #[test]
    fn test_generate_oid_stable_values() {
        assert_eq!(generate_oid("users"), 1_585_251_603);
        assert_eq!(generate_oid("customers"), 1_230_893_278);
        assert_eq!(generate_oid("orders"), 845_076_204);
        assert_eq!(generate_oid("café"), 821_427_273);
        assert_eq!(generate_oid("日本語"), 153_749_735);
        assert_eq!(generate_oid("\u{10FFFF}x"), 1_321_600_998);
    }

    #[test]
    fn test_oid_range_and_no_prefix_collisions() {
        for name in ["orders", "orderz", "user_roles", "user_rolez", "customers", "customerz"] {
            let oid = generate_table_oid(name);
            assert!(oid >= OID_MIN);
            assert!(oid < i32::MAX as u32);
        }
        assert_ne!(generate_table_oid("orders"), generate_table_oid("orderz"));
        assert_ne!(generate_table_oid("user_roles"), generate_table_oid("user_rolez"));
        assert_ne!(generate_table_oid("customers"), generate_table_oid("customerz"));
    }

    #[test]
    fn test_oid_formats() {
        let name = "users";
        let oid_u32 = generate_oid(name);
        let oid_i32 = generate_oid_i32(name);
        let oid_string = generate_oid_string(name);

        assert_eq!(oid_u32 as i32, oid_i32);
        assert_eq!(oid_u32.to_string(), oid_string);
    }

    #[test]
    fn test_generate_table_oid_matches_generate_oid() {
        for name in ["customers", "orders", "café", "日本語"] {
            assert_eq!(generate_table_oid(name), generate_oid(name));
        }
    }
}
