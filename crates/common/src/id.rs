use uuid::Uuid;

/// New time-ordered ID (UUIDv7). Because the high bits are a timestamp,
/// inserts land at the end of B-tree indexes and `ORDER BY id` is
/// creation order, which keyset pagination relies on.
pub fn new_id() -> Uuid {
    Uuid::now_v7()
}

/// Parses an ID that arrived over the wire, naming the field on failure.
pub fn parse_id(field: &'static str, raw: &str) -> Result<Uuid, InvalidId> {
    Uuid::parse_str(raw).map_err(|_| InvalidId { field })
}

#[derive(Debug, thiserror::Error)]
#[error("{field} is not a valid id")]
pub struct InvalidId {
    pub field: &'static str,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_time_ordered() {
        let a = new_id();
        let b = new_id();
        assert!(a < b);
    }

    #[test]
    fn parse_rejects_garbage_and_names_field() {
        let err = parse_id("dataset_id", "nope").unwrap_err();
        assert_eq!(err.to_string(), "dataset_id is not a valid id");
    }
}
