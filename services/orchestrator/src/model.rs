//! Domain enums and their database (text) and wire (proto) forms.

use chrono::{DateTime, Utc};
use prill_evalkit::scorer;
use prill_proto::catalog::v1 as cat;
use prill_proto::orchestrator::v1 as pb;
use uuid::Uuid;

use crate::error::{OrchError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Member,
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Member => "member",
            Role::Admin => "admin",
        }
    }

    pub fn parse(s: &str) -> Role {
        if s == "admin" { Role::Admin } else { Role::Member }
    }
}

/// The user on whose behalf a call is made, as forwarded by the BFF.
#[derive(Debug, Clone, Copy)]
pub struct Caller {
    pub user_id: Uuid,
    pub role: Role,
    /// Set for guests: when their account, and so their runs, end.
    pub expires_at: Option<DateTime<Utc>>,
}

impl Caller {
    pub fn from_proto(c: Option<cat::Caller>) -> Result<Self> {
        let c = c.ok_or_else(|| OrchError::invalid("caller is required"))?;
        let role = match cat::Role::try_from(c.role) {
            Ok(cat::Role::Member) => Role::Member,
            Ok(cat::Role::Admin) => Role::Admin,
            _ => return Err(OrchError::invalid("caller.role must be MEMBER or ADMIN")),
        };
        let expires_at = match c.expires_at_ms {
            0 => None,
            ms => Some(
                DateTime::from_timestamp_millis(ms)
                    .ok_or_else(|| OrchError::invalid("caller.expires_at_ms is out of range"))?,
            ),
        };
        Ok(Self { user_id: prill_common::id::parse_id("caller.user_id", &c.user_id)?, role, expires_at })
    }

    pub fn to_proto(self) -> cat::Caller {
        let role = match self.role {
            Role::Member => cat::Role::Member,
            Role::Admin => cat::Role::Admin,
        };
        cat::Caller {
            user_id: self.user_id.to_string(),
            role: role as i32,
            expires_at_ms: self.expires_at.map_or(0, |t| t.timestamp_millis()),
        }
    }

    pub fn is_guest(self) -> bool {
        self.expires_at.is_some()
    }

    /// Owner filter for queries: admins see every run.
    pub fn owner_filter(self) -> Option<Uuid> {
        (self.role != Role::Admin).then_some(self.user_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    Pending,
    Expanding,
    Running,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn parse(s: &str) -> RunStatus {
        match s {
            "pending" => RunStatus::Pending,
            "expanding" => RunStatus::Expanding,
            "running" => RunStatus::Running,
            "cancelling" => RunStatus::Cancelling,
            "completed" => RunStatus::Completed,
            "cancelled" => RunStatus::Cancelled,
            _ => RunStatus::Failed,
        }
    }

    pub fn to_proto(self) -> pb::RunStatus {
        match self {
            RunStatus::Pending => pb::RunStatus::Pending,
            RunStatus::Expanding => pb::RunStatus::Expanding,
            RunStatus::Running => pb::RunStatus::Running,
            RunStatus::Cancelling => pb::RunStatus::Cancelling,
            RunStatus::Completed => pb::RunStatus::Completed,
            RunStatus::Failed => pb::RunStatus::Failed,
            RunStatus::Cancelled => pb::RunStatus::Cancelled,
        }
    }

    /// Completed, failed or cancelled: nothing more will change.
    pub fn is_final(self) -> bool {
        matches!(self, RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled)
    }
}

pub fn provider_to_db(p: cat::Provider) -> Option<&'static str> {
    match p {
        cat::Provider::Anthropic => Some("anthropic"),
        cat::Provider::Openai => Some("openai"),
        cat::Provider::Ollama => Some("ollama"),
        cat::Provider::Mock => Some("mock"),
        cat::Provider::Unspecified => None,
    }
}

pub fn provider_from_db(s: &str) -> cat::Provider {
    match s {
        "anthropic" => cat::Provider::Anthropic,
        "openai" => cat::Provider::Openai,
        "ollama" => cat::Provider::Ollama,
        "mock" => cat::Provider::Mock,
        _ => cat::Provider::Unspecified,
    }
}

pub fn scorer_to_db(s: cat::ScorerType) -> Option<(&'static str, scorer::Kind)> {
    match s {
        cat::ScorerType::ExactMatch => Some(("exact_match", scorer::Kind::ExactMatch)),
        cat::ScorerType::Regex => Some(("regex", scorer::Kind::Regex)),
        cat::ScorerType::JsonSchema => Some(("json_schema", scorer::Kind::JsonSchema)),
        cat::ScorerType::LlmJudge => Some(("llm_judge", scorer::Kind::LlmJudge)),
        cat::ScorerType::Unspecified => None,
    }
}

pub fn scorer_from_db(s: &str) -> cat::ScorerType {
    match s {
        "exact_match" => cat::ScorerType::ExactMatch,
        "regex" => cat::ScorerType::Regex,
        "json_schema" => cat::ScorerType::JsonSchema,
        "llm_judge" => cat::ScorerType::LlmJudge,
        _ => cat::ScorerType::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enums_round_trip_through_their_db_form() {
        for p in [cat::Provider::Anthropic, cat::Provider::Openai, cat::Provider::Ollama, cat::Provider::Mock]
        {
            assert_eq!(provider_from_db(provider_to_db(p).unwrap()), p);
        }
        for s in [
            cat::ScorerType::ExactMatch,
            cat::ScorerType::Regex,
            cat::ScorerType::JsonSchema,
            cat::ScorerType::LlmJudge,
        ] {
            assert_eq!(scorer_from_db(scorer_to_db(s).unwrap().0), s);
        }
        for s in ["pending", "expanding", "running", "cancelling", "completed", "failed", "cancelled"] {
            assert_eq!(format!("{:?}", RunStatus::parse(s)).to_lowercase(), s);
        }
    }

    #[test]
    fn admins_have_no_owner_filter() {
        let id = Uuid::now_v7();
        assert_eq!(Caller { user_id: id, role: Role::Member, expires_at: None }.owner_filter(), Some(id));
        assert_eq!(Caller { user_id: id, role: Role::Admin, expires_at: None }.owner_filter(), None);
    }
}
