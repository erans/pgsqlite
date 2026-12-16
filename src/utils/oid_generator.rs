//! Central OID generation module to ensure consistency across the codebase

const OID_MIN: u32 = 16_384;
const OID_SPAN: u32 = 2_000_000_000;

/// Deterministic FNV-1a hash mapped into the positive, i32-safe user OID range.
/// Unlike `DefaultHasher`, this is stable across Rust releases. This is the
/// starting candidate for the persisted relation-OID registry, which probes on
/// any collision; relation identity is never a bare hash.
fn stable_oid(name: &str) -> u32 {
    let mut hash: u64 = 14_695_981_039_346_656_037;
    for byte in name.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    OID_MIN + ((hash % u64::from(OID_SPAN)) as u32)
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
        assert_eq!(generate_oid("users"), 91_212_595);
        assert_eq!(generate_oid("customers"), 1_345_810_366);
        assert_eq!(generate_oid("orders"), 582_081_356);
        assert_eq!(generate_oid("café"), 431_049_097);
        assert_eq!(generate_oid("日本語"), 1_725_116_295);
        assert_eq!(generate_oid("\u{10FFFF}x"), 438_143_686);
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
        assert_ne!(generate_table_oid("costarring"), generate_table_oid("liquid"));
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
