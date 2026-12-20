//! Prill's desktop app: the web app (`web/dist`) in a native window.
//!
//! The web app runs from Tauri's own origin, so instead of the BFF's
//! same-site cookie it signs in with a bearer token. This side keeps that
//! token in the operating system's credential store (macOS Keychain,
//! Windows Credential Manager), one entry per server, rather than in the
//! web view's storage. See ADR 0014.

use keyring::Entry;

/// The credential store's service name for Prill's tokens.
const SERVICE: &str = "dev.prill.desktop";

/// A server is an `http(s)` origin such as `https://prill.example.com`; the
/// entry is keyed by it, so each server keeps its own sign-in.
fn entry(server: &str) -> Result<Entry, String> {
    let is_origin = (server.starts_with("https://") || server.starts_with("http://"))
        && !server.trim_start_matches("https://").trim_start_matches("http://").contains('/');
    if !is_origin {
        return Err(format!("not a server address: {server}"));
    }
    Entry::new(SERVICE, server).map_err(|e| e.to_string())
}

/// The token saved for `server`, if any.
#[tauri::command]
fn token_get(server: String) -> Result<Option<String>, String> {
    match entry(&server)?.get_password() {
        Ok(token) => Ok(Some(token)),
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

#[tauri::command]
fn token_set(server: String, token: String) -> Result<(), String> {
    entry(&server)?.set_password(&token).map_err(|e| e.to_string())
}

#[tauri::command]
fn token_delete(server: String) -> Result<(), String> {
    match entry(&server)?.delete_credential() {
        Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

pub fn run() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![token_get, token_set, token_delete])
        .run(tauri::generate_context!())
        .expect("error while running Prill");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_server_origins_name_an_entry() {
        assert!(entry("https://prill.example.com").is_ok());
        assert!(entry("http://localhost:8000").is_ok());
        assert!(entry("https://prill.example.com/api").is_err());
        assert!(entry("prill.example.com").is_err());
        assert!(entry("file:///etc/passwd").is_err());
    }
}
