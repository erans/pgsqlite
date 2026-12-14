/// SQL comment stripping utilities
/// 
/// This module provides functionality to strip SQL comments from queries
/// to prevent issues with query parsing and execution.
/// Strip SQL comments from a query
/// 
/// Removes both single-line (--) and multi-line (/* */) comments
/// while preserving string literals and their contents.
fn ends_with_escape_string_prefix(result: &str) -> bool {
    let mut chars = result.chars().rev();
    matches!(chars.next(), Some('E' | 'e'))
        && chars.next().is_none_or(|prev| {
            !(prev.is_alphanumeric() || prev == '_' || prev == '$')
        })
}

pub fn strip_sql_comments(query: &str) -> String {
    let mut result = String::with_capacity(query.len());
    let mut chars = query.chars().peekable();
    let mut in_string = false;
    let mut string_delimiter = '\0';
    let mut escape_string = false;
    
    while let Some(ch) = chars.next() {
        if in_string {
            result.push(ch);
            if escape_string && ch == '\\' {
                if let Some(next) = chars.next() {
                    result.push(next);
                }
                continue;
            }
            if ch == string_delimiter {
                if chars.peek() == Some(&ch) {
                    result.push(chars.next().unwrap());
                } else {
                    in_string = false;
                    string_delimiter = '\0';
                    escape_string = false;
                }
            }
            continue;
        }

        if ch == '\'' || ch == '"' {
            escape_string = ch == '\'' && ends_with_escape_string_prefix(&result);
            in_string = true;
            string_delimiter = ch;
            result.push(ch);
            continue;
        }

        if ch == '-' && chars.peek() == Some(&'-') {
            chars.next();
            for c in chars.by_ref() {
                if c == '\n' {
                    result.push('\n');
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            chars.next();
            let mut prev_char = '\0';
            for c in chars.by_ref() {
                if prev_char == '*' && c == '/' {
                    break;
                }
                prev_char = c;
            }
            result.push(' ');
            continue;
        }

        result.push(ch);
    }
    
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strip_single_line_comments() {
        assert_eq!(
            strip_sql_comments("SELECT * FROM users -- get all users"),
            "SELECT * FROM users "
        );
        
        assert_eq!(
            strip_sql_comments("SELECT * FROM users\n-- This is a comment\nWHERE id = 1"),
            "SELECT * FROM users\n\nWHERE id = 1"
        );
    }

    #[test]
    fn test_strip_multi_line_comments() {
        assert_eq!(
            strip_sql_comments("SELECT /* all columns */ * FROM users"),
            "SELECT   * FROM users"
        );
        
        assert_eq!(
            strip_sql_comments("SELECT * /* multi\nline\ncomment */ FROM users"),
            "SELECT *   FROM users"
        );
    }

    #[test]
    fn test_preserve_strings() {
        assert_eq!(
            strip_sql_comments("SELECT '--not a comment' FROM users"),
            "SELECT '--not a comment' FROM users"
        );
        
        assert_eq!(
            strip_sql_comments("SELECT '/* also not a comment */' FROM users"),
            "SELECT '/* also not a comment */' FROM users"
        );
        
        assert_eq!(
            strip_sql_comments("SELECT \"--double quoted\" FROM users"),
            "SELECT \"--double quoted\" FROM users"
        );
    }

    #[test]
    fn test_preserves_e_string_comment_markers() {
        assert_eq!(
            strip_sql_comments(r"SELECT E'a\'b -- c' AS x"),
            r"SELECT E'a\'b -- c' AS x"
        );
        assert_eq!(
            strip_sql_comments(r"SELECT E'a\'b -- c' AS x -- real comment"),
            r"SELECT E'a\'b -- c' AS x "
        );
        assert_eq!(
            strip_sql_comments(r"SELECT E'a\\' AS x -- comment"),
            r"SELECT E'a\\' AS x "
        );
    }

    #[test]
    fn test_escaped_quotes() {
        assert_eq!(
            strip_sql_comments("SELECT 'It''s a test' FROM users -- comment"),
            "SELECT 'It''s a test' FROM users "
        );
        
        assert_eq!(
            strip_sql_comments("SELECT \"She said \"\"Hello\"\"\" FROM users"),
            "SELECT \"She said \"\"Hello\"\"\" FROM users"
        );
    }

    #[test]
    fn test_mixed_comments() {
        let query = r#"
-- Initial comment
SELECT 
    id, -- user id
    name, /* user name */
    email
FROM users
/* WHERE clause */
WHERE active = true -- only active users
"#;
        
        let expected = r#"

SELECT 
    id, 
    name,  
    email
FROM users
 
WHERE active = true 
"#;
        
        assert_eq!(strip_sql_comments(query), expected);
    }

    #[test]
    fn test_nested_comments() {
        // PostgreSQL doesn't support nested comments, but we should handle them gracefully
        assert_eq!(
            strip_sql_comments("SELECT /* outer /* inner */ comment */ * FROM users"),
            "SELECT   comment */ * FROM users"
        );
    }

    #[test]
    fn test_comment_like_operators() {
        // Make sure we don't strip things that look like comments but aren't
        assert_eq!(
            strip_sql_comments("SELECT * FROM users WHERE data->>'type' = 'admin'"),
            "SELECT * FROM users WHERE data->>'type' = 'admin'"
        );
        
        assert_eq!(
            strip_sql_comments("SELECT * FROM users WHERE count --> 5"),
            "SELECT * FROM users WHERE count "
        );
    }
}