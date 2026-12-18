//! Opaque keyset-pagination cursors.
//!
//! A cursor wraps the sort key of the last row a client saw. Encoding it
//! keeps clients from depending on its shape, and the version prefix lets
//! the format change later without breaking cursors already handed out.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

const PREFIX: &str = "v1:";

pub fn encode(key: &str) -> String {
    URL_SAFE_NO_PAD.encode(format!("{PREFIX}{key}"))
}

pub fn decode(cursor: &str) -> Result<String, InvalidCursor> {
    let bytes = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| InvalidCursor)?;
    let text = String::from_utf8(bytes).map_err(|_| InvalidCursor)?;
    text.strip_prefix(PREFIX).map(str::to_owned).ok_or(InvalidCursor)
}

#[derive(Debug, thiserror::Error)]
#[error("invalid pagination cursor")]
pub struct InvalidCursor;

/// Clamps a requested page size: 0 means the default, anything above the
/// maximum is capped.
pub fn page_limit(requested: u32) -> u32 {
    const DEFAULT: u32 = 25;
    const MAX: u32 = 100;
    match requested {
        0 => DEFAULT,
        n => n.min(MAX),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let c = encode("0193f1a2-0000-7000-8000-000000000000");
        assert_eq!(decode(&c).unwrap(), "0193f1a2-0000-7000-8000-000000000000");
    }

    #[test]
    fn rejects_tampered_cursor() {
        assert!(decode("not base64 !!").is_err());
        assert!(decode(&URL_SAFE_NO_PAD.encode("v0:abc")).is_err());
    }

    #[test]
    fn clamps_page_size() {
        assert_eq!(page_limit(0), 25);
        assert_eq!(page_limit(10), 10);
        assert_eq!(page_limit(1000), 100);
    }
}
