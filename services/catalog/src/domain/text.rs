//! Validation for user-supplied names, descriptions and emails.

use crate::error::{CatalogError, Result};

pub const MAX_NAME_CHARS: usize = 100;
pub const MAX_DESCRIPTION_CHARS: usize = 2_000;

/// Trims and checks a display name (dataset, eval, model).
pub fn name(field: &str, raw: &str) -> Result<String> {
    let v = raw.trim();
    if v.is_empty() {
        return Err(CatalogError::invalid(format!("{field} is required")));
    }
    if v.chars().count() > MAX_NAME_CHARS {
        return Err(CatalogError::invalid(format!("{field} must be at most {MAX_NAME_CHARS} characters")));
    }
    if v.chars().any(char::is_control) {
        return Err(CatalogError::invalid(format!("{field} must not contain control characters")));
    }
    Ok(v.to_owned())
}

pub fn description(raw: &str) -> Result<String> {
    let v = raw.trim();
    if v.chars().count() > MAX_DESCRIPTION_CHARS {
        return Err(CatalogError::invalid(format!(
            "description must be at most {MAX_DESCRIPTION_CHARS} characters"
        )));
    }
    Ok(v.to_owned())
}

/// Normalises an email to lowercase and applies a deliberately loose shape
/// check; real verification would be a confirmation email.
pub fn email(raw: &str) -> Result<String> {
    let v = raw.trim().to_lowercase();
    let valid = v.len() <= 254
        && matches!(v.split_once('@'), Some((local, domain))
            if !local.is_empty() && domain.contains('.') && !domain.starts_with('.')
               && !domain.ends_with('.') && !domain.contains('@'))
        && !v.chars().any(char::is_whitespace);
    if valid { Ok(v) } else { Err(CatalogError::invalid("email is not valid")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_trimmed_and_bounded() {
        assert_eq!(name("name", "  qa set ").unwrap(), "qa set");
        assert!(name("name", "   ").is_err());
        assert!(name("name", &"x".repeat(101)).is_err());
        assert!(name("name", "tab\there").is_err());
    }

    #[test]
    fn emails_are_normalised() {
        assert_eq!(email(" Ada@Example.COM ").unwrap(), "ada@example.com");
        for bad in ["", "ada", "ada@", "@x.com", "ada@x", "a b@x.com", "a@b@c.com", "a@.com"] {
            assert!(email(bad).is_err(), "{bad} should be rejected");
        }
    }
}
