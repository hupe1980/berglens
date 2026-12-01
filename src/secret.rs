//! Secrets that cannot be printed by accident.

use std::fmt;

/// A string that never appears in `Debug` or `Display` output.
///
/// Tokens, client secrets and pre-signed URLs travel in this type so that a stray `{:?}` in
/// a log line or an error message prints `[redacted]` rather than the value.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap a value.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value, for the one place that must send it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl<'de> serde::Deserialize<'de> for Secret {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d).map(Secret)
    }
}

/// A location safe to show: the query string and any userinfo removed.
///
/// Pre-signed URLs carry their signature in the query string; a file location in an error
/// message is useful, its signature is a bearer credential.
pub fn display_location(location: &str) -> String {
    match url::Url::parse(location) {
        Ok(mut u) if matches!(u.scheme(), "http" | "https") => {
            u.set_query(None);
            u.set_fragment(None);
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.to_string()
        }
        _ => location.split('?').next().unwrap_or(location).to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_is_never_printed() {
        let s = Secret::new("tok-123");
        assert_eq!(format!("{s:?} {s}"), "[redacted] [redacted]");
        assert_eq!(s.expose(), "tok-123");
    }

    #[test]
    fn signatures_are_stripped_from_locations() {
        let shown =
            display_location("https://u:p@bucket.s3.example/a/b.parquet?X-Amz-Signature=abc");
        assert_eq!(shown, "https://bucket.s3.example/a/b.parquet");
        assert_eq!(display_location("s3://b/k.parquet?x=1"), "s3://b/k.parquet");
    }
}
