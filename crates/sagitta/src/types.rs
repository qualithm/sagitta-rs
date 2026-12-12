//! Core types for Sagitta.

use std::fmt;

use arrow_flight::FlightDescriptor;
use bytes::Bytes;

use crate::error::{Error, Result};

/// A data path represented as a vector of path segments.
///
/// For example, `["test", "integers"]` represents a dataset at path `test/integers`.
///
/// A valid segment is non-empty, is not `.` or `..`, and contains no `/`, no
/// `\\`, no control character and no Unicode format character (such as a
/// bidirectional override or zero-width space), so a path never collides with another when its
/// segments are joined and never escapes a base directory. [`DataPath::try_new`]
/// and every path a client sends are held to this; [`DataPath::new`] and the
/// `From` impls are for trusted, fixed paths and do not check.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DataPath(Vec<String>);

impl DataPath {
  /// Create a new data path from segments, without checking them.
  ///
  /// Use [`DataPath::try_new`] for segments that come from outside the
  /// program.
  pub fn new(segments: Vec<String>) -> Self {
    Self(segments)
  }

  /// Create a new data path from segments, refusing an invalid segment.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] if a segment is empty, `.` or `..`, or
  /// contains `/`, `\\`, a control character or a Unicode format character.
  ///
  /// # Examples
  ///
  /// ```
  /// # use sagitta::DataPath;
  /// assert!(DataPath::try_new(vec!["sales".into(), "2024".into()]).is_ok());
  /// assert!(DataPath::try_new(vec!["sales/2024".into()]).is_err());
  /// assert!(DataPath::try_new(vec!["..".into(), "etc".into()]).is_err());
  /// ```
  pub fn try_new(segments: Vec<String>) -> Result<Self> {
    let path = Self(segments);
    path.validate()?;
    Ok(path)
  }

  /// Check every segment against the rules [`DataPath::try_new`] applies.
  fn validate(&self) -> Result<()> {
    for (index, segment) in self.0.iter().enumerate() {
      let problem = if segment.is_empty() {
        "is empty"
      } else if segment == "." || segment == ".." {
        "is a relative path component"
      } else if segment.contains('/') {
        "contains '/'"
      } else if segment.contains('\\') {
        "contains '\\'"
      } else if segment.chars().any(char::is_control) {
        "contains a control character"
      } else if segment.chars().any(is_format_char) {
        "contains a Unicode format character"
      } else {
        continue;
      };
      return Err(Error::InvalidRequest(format!(
        "path segment {index} {problem}: {segment:?}"
      )));
    }
    Ok(())
  }

  /// Get the path segments.
  pub fn segments(&self) -> &[String] {
    &self.0
  }

  /// Convert to a display string (e.g., "test/integers").
  #[deprecated(since = "0.8.0", note = "use the `Display` impl: `path.to_string()`")]
  pub fn display(&self) -> String {
    self.to_string()
  }

  /// Convert to a URI by appending the path to `base`.
  ///
  /// Each segment is percent-encoded, keeping only RFC 3986 unreserved
  /// characters. A `/` separator is inserted between `base` and the path
  /// segments if `base` does not already end with one.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] if a segment is invalid (see
  /// [`DataPath::try_new`]), so the URI never leaves `base`.
  ///
  /// # Examples
  ///
  /// ```
  /// # use sagitta::DataPath;
  /// let path = DataPath::from(vec!["schema", "my table"]);
  /// assert_eq!(path.to_uri("file:///data").unwrap(), "file:///data/schema/my%20table");
  /// assert!(DataPath::from(vec!["..", "etc"]).to_uri("file:///data").is_err());
  /// ```
  pub fn to_uri(&self, base: &str) -> Result<String> {
    self.validate()?;
    let mut uri = base.trim_end_matches('/').to_string();
    for segment in &self.0 {
      uri.push('/');
      percent_encode_into(segment, &mut uri);
    }
    Ok(uri)
  }
}

/// Whether `c` is in Unicode general category Cf (format), such as a
/// bidirectional override (U+202E) or a zero-width space (U+200B): invisible
/// characters that make two different names look the same.
fn is_format_char(c: char) -> bool {
  matches!(
    u32::from(c),
    0x00AD
      | 0x0600..=0x0605
      | 0x061C
      | 0x06DD
      | 0x070F
      | 0x0890..=0x0891
      | 0x08E2
      | 0x180E
      | 0x200B..=0x200F
      | 0x202A..=0x202E
      | 0x2060..=0x2064
      | 0x2066..=0x206F
      | 0xFEFF
      | 0xFFF9..=0xFFFB
      | 0x110BD
      | 0x110CD
      | 0x13430..=0x1343F
      | 0x1BCA0..=0x1BCA3
      | 0x1D173..=0x1D17A
      | 0xE0001
      | 0xE0020..=0xE007F
  )
}

/// Append `segment` to `out`, percent-encoding every byte that is not an RFC
/// 3986 unreserved character.
fn percent_encode_into(segment: &str, out: &mut String) {
  use fmt::Write;
  for byte in segment.bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
      out.push(char::from(byte));
    } else {
      let _ = write!(out, "%{byte:02X}");
    }
  }
}

/// Formats the segments joined by `/` (e.g. `test/integers`).
impl fmt::Display for DataPath {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for (index, segment) in self.0.iter().enumerate() {
      if index > 0 {
        f.write_str("/")?;
      }
      f.write_str(segment)?;
    }
    Ok(())
  }
}

impl From<Vec<String>> for DataPath {
  fn from(segments: Vec<String>) -> Self {
    Self::new(segments)
  }
}

impl From<Vec<&str>> for DataPath {
  fn from(segments: Vec<&str>) -> Self {
    Self::new(segments.into_iter().map(String::from).collect())
  }
}

/// Extension trait for `FlightDescriptor` providing helper methods.
pub trait FlightDescriptorExt {
  /// Extract path segments from a PATH-type descriptor.
  fn path_segments(&self) -> Option<Vec<String>>;

  /// Extract command bytes from a CMD-type descriptor.
  fn command_bytes(&self) -> Option<&Bytes>;

  /// Convert to a `DataPath` if this is a PATH descriptor.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] if a segment is invalid (see
  /// [`DataPath::try_new`]).
  fn to_data_path(&self) -> Result<Option<DataPath>>;
}

impl FlightDescriptorExt for FlightDescriptor {
  fn path_segments(&self) -> Option<Vec<String>> {
    if self.path.is_empty() {
      None
    } else {
      Some(self.path.clone())
    }
  }

  fn command_bytes(&self) -> Option<&Bytes> {
    if self.cmd.is_empty() {
      None
    } else {
      Some(&self.cmd)
    }
  }

  fn to_data_path(&self) -> Result<Option<DataPath>> {
    self.path_segments().map(DataPath::try_new).transpose()
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use arrow_flight::FlightDescriptor;

  #[test]
  fn test_data_path_new_and_segments() {
    let path = DataPath::new(vec!["a".to_string(), "b".to_string()]);
    assert_eq!(path.segments(), &["a", "b"]);
  }

  #[test]
  fn test_data_path_display() {
    let path = DataPath::from(vec!["schema", "table"]);
    assert_eq!(path.to_string(), "schema/table");
    assert_eq!(format!("{path}"), "schema/table");
  }

  #[test]
  fn test_data_path_display_single_segment() {
    let path = DataPath::from(vec!["mytable"]);
    assert_eq!(path.to_string(), "mytable");
  }

  #[test]
  #[allow(deprecated)]
  fn test_data_path_deprecated_display_matches_display_impl() {
    let path = DataPath::from(vec!["schema", "table"]);
    assert_eq!(path.display(), path.to_string());
  }

  /// Segments `try_new` and every client-sent path must refuse.
  const INVALID_SEGMENTS: &[&str] = &[
    "a\\b",
    "\\",
    "\u{202e}evil",
    "a\u{200b}b",
    "\u{feff}",
    "\u{ad}",
    "",
    ".",
    "..",
    "a/b",
    "/",
    "a\0b",
    "a\nb",
    "\u{7f}",
    "\u{85}",
  ];

  #[test]
  fn test_try_new_accepts_valid_segments() {
    for segments in [
      vec!["a"],
      vec!["schema", "table"],
      vec!["_watermarks", "a.b", "a_b", "..."],
    ] {
      let owned: Vec<String> = segments.iter().map(|s| s.to_string()).collect();
      assert_eq!(
        DataPath::try_new(owned.clone()).unwrap().segments(),
        &owned[..]
      );
    }
  }

  #[test]
  fn test_try_new_refuses_invalid_segments() {
    for bad in INVALID_SEGMENTS {
      let err = DataPath::try_new(vec!["ok".to_string(), bad.to_string()]).unwrap_err();
      assert!(
        matches!(&err, Error::InvalidRequest(msg) if msg.starts_with("path segment 1 ")),
        "{bad:?}: {err}"
      );
    }
  }

  #[test]
  fn test_data_path_to_uri() {
    let path = DataPath::from(vec!["schema", "table"]);
    assert_eq!(
      path.to_uri("file:///data").unwrap(),
      "file:///data/schema/table"
    );
  }

  #[test]
  fn test_data_path_to_uri_trailing_slash() {
    let path = DataPath::from(vec!["schema", "table"]);
    assert_eq!(
      path.to_uri("file:///data/").unwrap(),
      "file:///data/schema/table"
    );
  }

  #[test]
  fn test_data_path_to_uri_percent_encodes_segments() {
    let path = DataPath::from(vec!["my table", "a%b", "caf\u{e9}", "x.parquet", "a_b-c~d"]);
    assert_eq!(
      path.to_uri("s3://bucket").unwrap(),
      "s3://bucket/my%20table/a%25b/caf%C3%A9/x.parquet/a_b-c~d"
    );
  }

  #[test]
  fn test_data_path_to_uri_cannot_leave_base() {
    let base = "file:///data";
    for segments in [
      vec!["..", "..", "etc", "x"],
      vec!["ok", ".."],
      vec![".", "x"],
      vec!["..%2F..", "x"],
      vec!["a/../../etc"],
      vec!["", "etc"],
    ] {
      match DataPath::from(segments.clone()).to_uri(base) {
        Err(Error::InvalidRequest(_)) => {}
        Ok(uri) => {
          // Only a segment with no dot component or separator gets through,
          // and it stays one level under the base.
          let rest = uri.strip_prefix("file:///data/").expect("uri under base");
          for part in rest.split('/') {
            assert!(
              !part.is_empty() && part != "." && part != "..",
              "{segments:?} -> {uri}"
            );
            assert!(!part.eq_ignore_ascii_case("%2e") && !part.eq_ignore_ascii_case("%2e%2e"));
          }
          assert_eq!(
            rest.split('/').count(),
            segments.len(),
            "{segments:?} -> {uri}"
          );
        }
        Err(other) => panic!("{segments:?}: unexpected error {other}"),
      }
    }
  }

  #[test]
  fn test_data_path_from_string_vec() {
    let path = DataPath::from(vec!["a".to_string(), "b".to_string()]);
    assert_eq!(path.segments(), &["a", "b"]);
  }

  #[test]
  fn test_data_path_equality() {
    let p1 = DataPath::from(vec!["a", "b"]);
    let p2 = DataPath::from(vec!["a", "b"]);
    assert_eq!(p1, p2);
  }

  #[test]
  fn test_data_path_hash() {
    use std::collections::HashMap;
    let mut map = HashMap::new();
    let path = DataPath::from(vec!["a", "b"]);
    map.insert(path.clone(), 42);
    assert_eq!(map[&path], 42);
  }

  #[test]
  fn test_flight_descriptor_path_segments_non_empty() {
    let descriptor = FlightDescriptor::new_path(vec!["a".to_string(), "b".to_string()]);
    let segments = descriptor.path_segments();
    assert!(segments.is_some());
    assert_eq!(segments.unwrap(), vec!["a", "b"]);
  }

  #[test]
  fn test_flight_descriptor_path_segments_empty() {
    let descriptor = FlightDescriptor::new_cmd("SELECT 1");
    let segments = descriptor.path_segments();
    assert!(segments.is_none());
  }

  #[test]
  fn test_flight_descriptor_command_bytes_non_empty() {
    let descriptor = FlightDescriptor::new_cmd("SELECT 1");
    let cmd = descriptor.command_bytes();
    assert!(cmd.is_some());
    assert_eq!(cmd.unwrap().as_ref(), b"SELECT 1");
  }

  #[test]
  fn test_flight_descriptor_command_bytes_empty_for_path() {
    let descriptor = FlightDescriptor::new_path(vec!["a".to_string()]);
    let cmd = descriptor.command_bytes();
    assert!(cmd.is_none());
  }

  #[test]
  fn test_flight_descriptor_to_data_path() {
    let descriptor = FlightDescriptor::new_path(vec!["a".to_string(), "b".to_string()]);
    let path = descriptor.to_data_path().unwrap();
    assert!(path.is_some());
    assert_eq!(path.unwrap().segments(), &["a", "b"]);
  }

  #[test]
  fn test_flight_descriptor_to_data_path_cmd_returns_none() {
    let descriptor = FlightDescriptor::new_cmd("SELECT 1");
    let path = descriptor.to_data_path().unwrap();
    assert!(path.is_none());
  }

  #[test]
  fn test_flight_descriptor_to_data_path_refuses_invalid_segments() {
    for bad in INVALID_SEGMENTS {
      let descriptor = FlightDescriptor::new_path(vec![bad.to_string()]);
      assert!(
        matches!(descriptor.to_data_path(), Err(Error::InvalidRequest(_))),
        "{bad:?}"
      );
    }
  }
}
