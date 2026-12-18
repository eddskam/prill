//! Domain enums and the authenticated caller. Each enum has a stable string
//! form (stored in Postgres) and a mapping to and from its protobuf enum.

use crucible_proto::catalog::v1 as pb;
use uuid::Uuid;

use crate::error::{CatalogError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Member,
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Admin => "admin",
        }
    }

    pub fn from_db(s: &str) -> Result<Self> {
        match s {
            "member" => Ok(Self::Member),
            "admin" => Ok(Self::Admin),
            other => Err(CatalogError::Internal(format!("unknown role in db: {other}"))),
        }
    }

    pub fn from_proto(v: i32) -> Result<Self> {
        match pb::Role::try_from(v) {
            Ok(pb::Role::Member) => Ok(Self::Member),
            Ok(pb::Role::Admin) => Ok(Self::Admin),
            _ => Err(CatalogError::invalid("role is required")),
        }
    }

    pub fn to_proto(self) -> pb::Role {
        match self {
            Self::Member => pb::Role::Member,
            Self::Admin => pb::Role::Admin,
        }
    }
}

/// The authenticated user a request acts for, as asserted by the BFF.
#[derive(Debug, Clone, Copy)]
pub struct Caller {
    pub user_id: Uuid,
    pub role: Role,
}

impl Caller {
    pub fn from_proto(c: Option<pb::Caller>) -> Result<Self> {
        let c = c.ok_or_else(|| CatalogError::invalid("caller is required"))?;
        Ok(Self {
            user_id: crucible_common::id::parse_id("caller.user_id", &c.user_id)?,
            role: Role::from_proto(c.role)?,
        })
    }

    pub fn is_admin(&self) -> bool {
        self.role == Role::Admin
    }

    pub fn require_admin(&self) -> Result<()> {
        if self.is_admin() { Ok(()) } else { Err(CatalogError::PermissionDenied("admin role required")) }
    }

    /// Owner filter for list queries: admins see everything.
    pub fn owner_filter(&self) -> Option<Uuid> {
        (!self.is_admin()).then_some(self.user_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    Anthropic,
    OpenAi,
    Ollama,
    Mock,
}

impl Provider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic",
            Self::OpenAi => "openai",
            Self::Ollama => "ollama",
            Self::Mock => "mock",
        }
    }

    pub fn from_db(s: &str) -> Result<Self> {
        match s {
            "anthropic" => Ok(Self::Anthropic),
            "openai" => Ok(Self::OpenAi),
            "ollama" => Ok(Self::Ollama),
            "mock" => Ok(Self::Mock),
            other => Err(CatalogError::Internal(format!("unknown provider in db: {other}"))),
        }
    }

    pub fn from_proto(v: i32) -> Result<Self> {
        match pb::Provider::try_from(v) {
            Ok(pb::Provider::Anthropic) => Ok(Self::Anthropic),
            Ok(pb::Provider::Openai) => Ok(Self::OpenAi),
            Ok(pb::Provider::Ollama) => Ok(Self::Ollama),
            Ok(pb::Provider::Mock) => Ok(Self::Mock),
            _ => Err(CatalogError::invalid("provider is required")),
        }
    }

    pub fn to_proto(self) -> pb::Provider {
        match self {
            Self::Anthropic => pb::Provider::Anthropic,
            Self::OpenAi => pb::Provider::Openai,
            Self::Ollama => pb::Provider::Ollama,
            Self::Mock => pb::Provider::Mock,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScorerType {
    ExactMatch,
    Regex,
    JsonSchema,
    LlmJudge,
}

impl ScorerType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExactMatch => "exact_match",
            Self::Regex => "regex",
            Self::JsonSchema => "json_schema",
            Self::LlmJudge => "llm_judge",
        }
    }

    pub fn from_db(s: &str) -> Result<Self> {
        match s {
            "exact_match" => Ok(Self::ExactMatch),
            "regex" => Ok(Self::Regex),
            "json_schema" => Ok(Self::JsonSchema),
            "llm_judge" => Ok(Self::LlmJudge),
            other => Err(CatalogError::Internal(format!("unknown scorer in db: {other}"))),
        }
    }

    pub fn from_proto(v: i32) -> Result<Self> {
        match pb::ScorerType::try_from(v) {
            Ok(pb::ScorerType::ExactMatch) => Ok(Self::ExactMatch),
            Ok(pb::ScorerType::Regex) => Ok(Self::Regex),
            Ok(pb::ScorerType::JsonSchema) => Ok(Self::JsonSchema),
            Ok(pb::ScorerType::LlmJudge) => Ok(Self::LlmJudge),
            _ => Err(CatalogError::invalid("scorer_type is required")),
        }
    }

    pub fn to_proto(self) -> pb::ScorerType {
        match self {
            Self::ExactMatch => pb::ScorerType::ExactMatch,
            Self::Regex => pb::ScorerType::Regex,
            Self::JsonSchema => pb::ScorerType::JsonSchema,
            Self::LlmJudge => pb::ScorerType::LlmJudge,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enums_round_trip_through_db_and_proto() {
        for r in [Role::Member, Role::Admin] {
            assert_eq!(Role::from_db(r.as_str()).unwrap(), r);
            assert_eq!(Role::from_proto(r.to_proto() as i32).unwrap(), r);
        }
        for p in [Provider::Anthropic, Provider::OpenAi, Provider::Ollama, Provider::Mock] {
            assert_eq!(Provider::from_db(p.as_str()).unwrap(), p);
            assert_eq!(Provider::from_proto(p.to_proto() as i32).unwrap(), p);
        }
        for s in [ScorerType::ExactMatch, ScorerType::Regex, ScorerType::JsonSchema, ScorerType::LlmJudge] {
            assert_eq!(ScorerType::from_db(s.as_str()).unwrap(), s);
            assert_eq!(ScorerType::from_proto(s.to_proto() as i32).unwrap(), s);
        }
    }

    #[test]
    fn unspecified_enums_are_rejected() {
        assert!(Role::from_proto(0).is_err());
        assert!(Provider::from_proto(0).is_err());
        assert!(ScorerType::from_proto(0).is_err());
        assert!(ScorerType::from_proto(99).is_err());
    }

    #[test]
    fn admins_see_everything_members_see_their_own() {
        let id = Uuid::now_v7();
        let member = Caller { user_id: id, role: Role::Member };
        let admin = Caller { user_id: id, role: Role::Admin };
        assert_eq!(member.owner_filter(), Some(id));
        assert_eq!(admin.owner_filter(), None);
        assert!(member.require_admin().is_err());
        assert!(admin.require_admin().is_ok());
    }
}
