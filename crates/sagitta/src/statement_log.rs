//! Log-safe facts about a SQL statement: its kind and a fingerprint, never its text.

/// The statement's leading keyword from a fixed set, or `other`; never caller text.
pub(crate) fn statement_kind(sql: &str) -> &'static str {
  let keyword = sql
    .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
    .split(|c: char| !c.is_ascii_alphabetic())
    .next()
    .unwrap_or_default()
    .to_ascii_lowercase();
  match keyword.as_str() {
    "select" => "select",
    "with" => "with",
    "values" => "values",
    "insert" => "insert",
    "update" => "update",
    "delete" => "delete",
    "create" => "create",
    "drop" => "drop",
    "alter" => "alter",
    "explain" => "explain",
    "show" => "show",
    "describe" => "describe",
    _ => "other",
  }
}

/// A stable 64-bit FNV-1a fingerprint of the statement's shape, as 16 hex digits.
///
/// String and numeric literals and comments are dropped and whitespace and case are folded
/// before hashing, so statements that differ only in their values share a fingerprint and the
/// fingerprint cannot be reversed to a value.
pub(crate) fn statement_fingerprint(sql: &str) -> String {
  const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
  const PRIME: u64 = 0x0000_0100_0000_01b3;
  let hash = normalize(sql).bytes().fold(OFFSET, |hash, byte| {
    (hash ^ u64::from(byte)).wrapping_mul(PRIME)
  });
  format!("{hash:016x}")
}

/// The statement with each literal replaced by `?`, comments removed, whitespace collapsed to
/// one space and everything outside quoted identifiers lowercased.
fn normalize(sql: &str) -> String {
  let mut out = String::with_capacity(sql.len());
  let mut chars = sql.chars().peekable();
  let mut space = false;
  while let Some(c) = chars.next() {
    match c {
      '\'' => {
        // A string literal; `''` inside it is an escaped quote.
        while let Some(c) = chars.next() {
          if c == '\'' {
            if chars.peek() == Some(&'\'') {
              chars.next();
            } else {
              break;
            }
          }
        }
        push(&mut out, &mut space, '?');
      }
      '"' => {
        push(&mut out, &mut space, '"');
        for c in chars.by_ref() {
          out.push(c);
          if c == '"' {
            break;
          }
        }
      }
      '-' if chars.peek() == Some(&'-') => {
        for c in chars.by_ref() {
          if c == '\n' {
            break;
          }
        }
        space = true;
      }
      '/' if chars.peek() == Some(&'*') => {
        chars.next();
        let mut previous = '\0';
        for c in chars.by_ref() {
          if previous == '*' && c == '/' {
            break;
          }
          previous = c;
        }
        space = true;
      }
      c if c.is_ascii_digit() && !out.ends_with(is_identifier_char) => {
        while chars
          .peek()
          .is_some_and(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '_')
        {
          chars.next();
        }
        push(&mut out, &mut space, '?');
      }
      c if c.is_whitespace() => space = true,
      c => {
        for lower in c.to_lowercase() {
          push(&mut out, &mut space, lower);
        }
      }
    }
  }
  out
}

/// Append `c`, preceded by one space if whitespace came before it and `out` is not empty.
fn push(out: &mut String, space: &mut bool, c: char) {
  if *space && !out.is_empty() {
    out.push(' ');
  }
  *space = false;
  out.push(c);
}

fn is_identifier_char(c: char) -> bool {
  c.is_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn test_statement_kind_reads_leading_keyword() {
    assert_eq!(statement_kind("  SELECT 1"), "select");
    assert_eq!(statement_kind("(select 1)"), "select");
    assert_eq!(statement_kind("Insert into t values (1)"), "insert");
    assert_eq!(
      statement_kind("WITH x AS (SELECT 1) SELECT * FROM x"),
      "with"
    );
    assert_eq!(statement_kind("secret_token"), "other");
    assert_eq!(statement_kind(""), "other");
  }

  #[test]
  fn test_fingerprint_ignores_literals_comments_case_and_spacing() {
    let a = statement_fingerprint("SELECT * FROM t WHERE email = 'alice@example.com' AND n = 42");
    let b = statement_fingerprint(
      "select *  from t -- note\n where email = 'it''s' /* c */ and n = 7.5e3",
    );
    assert_eq!(a, b);
    assert_eq!(a.len(), 16);
    assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
  }

  #[test]
  fn test_fingerprint_tells_statement_shapes_apart() {
    assert_ne!(
      statement_fingerprint("SELECT a FROM t"),
      statement_fingerprint("SELECT b FROM t")
    );
    assert_ne!(
      statement_fingerprint("SELECT * FROM \"T\""),
      statement_fingerprint("SELECT * FROM \"t\"")
    );
    assert_ne!(
      statement_fingerprint("SELECT * FROM t1"),
      statement_fingerprint("SELECT * FROM t2")
    );
  }

  #[test]
  fn test_normalize_replaces_literals() {
    assert_eq!(
      normalize("INSERT INTO t2 VALUES ('a''b', 12, x1) -- tail"),
      "insert into t2 values (?, ?, x1)"
    );
    assert_eq!(normalize("/* unterminated"), "");
    assert_eq!(normalize("'unterminated"), "?");
  }
}
