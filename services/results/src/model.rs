//! The caller, and the text forms enums take in the database.

use prill_proto::catalog::v1 as cat;
use prill_proto::events::v1 as ev;
use uuid::Uuid;

use crate::error::{Result, ResultsError};

/// The user on whose behalf a call is made, as forwarded by the BFF.
#[derive(Debug, Clone, Copy)]
pub struct Caller {
    pub user_id: Uuid,
    pub admin: bool,
}

impl Caller {
    pub fn from_proto(c: Option<cat::Caller>) -> Result<Self> {
        let c = c.ok_or_else(|| ResultsError::invalid("caller is required"))?;
        let admin = match cat::Role::try_from(c.role) {
            Ok(cat::Role::Member) => false,
            Ok(cat::Role::Admin) => true,
            _ => return Err(ResultsError::invalid("caller.role must be MEMBER or ADMIN")),
        };
        Ok(Self { user_id: prill_common::id::parse_id("caller.user_id", &c.user_id)?, admin })
    }

    /// Owner filter for queries: admins see every run.
    pub fn owner_filter(self) -> Option<Uuid> {
        (!self.admin).then_some(self.user_id)
    }
}

pub fn provider_to_db(p: cat::Provider) -> &'static str {
    match p {
        cat::Provider::Anthropic => "anthropic",
        cat::Provider::Openai => "openai",
        cat::Provider::Ollama => "ollama",
        cat::Provider::Mock | cat::Provider::Unspecified => "mock",
    }
}

pub fn provider_from_db(s: Option<&str>) -> cat::Provider {
    match s {
        Some("anthropic") => cat::Provider::Anthropic,
        Some("openai") => cat::Provider::Openai,
        Some("ollama") => cat::Provider::Ollama,
        Some("mock") => cat::Provider::Mock,
        _ => cat::Provider::Unspecified,
    }
}

pub fn failure_kind(k: ev::FailureKind) -> &'static str {
    match k {
        ev::FailureKind::ProviderError => "provider_error",
        ev::FailureKind::RateLimited => "rate_limited",
        ev::FailureKind::Timeout => "timeout",
        ev::FailureKind::InvalidRequest => "invalid_request",
        ev::FailureKind::ScorerError => "scorer_error",
        ev::FailureKind::DeadLettered => "dead_lettered",
        ev::FailureKind::Refused => "refused",
        ev::FailureKind::NoAnswer => "no_answer",
        ev::FailureKind::Unspecified => "unknown",
    }
}
