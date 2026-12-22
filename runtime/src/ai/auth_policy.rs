use serde::{Deserialize, Serialize};

pub use ox_auth::AuthDispatchPolicy as DispatchPolicy;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum AccountPolicy {
    #[default]
    FollowOwnerSelection,
    #[serde(alias = "oauth_then_standby_key")]
    OAuthThenStandbyKey {
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(rename = "organizationRef", default, skip_serializing_if = "Option::is_none")]
        organization_ref: Option<String>,
    },
    PinnedAccount {
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(rename = "ownerScope")]
        owner_scope: String,
        #[serde(rename = "accountRef")]
        account_ref: String,
    },
}

impl AccountPolicy {
    pub fn from_ticket(ticket: &ox_auth::AuthDispatchTicket) -> Self {
        Self::PinnedAccount {
            provider_id: ticket.observation.provider_id.clone(),
            owner_scope: ticket.observation.owner_scope.clone(),
            account_ref: ticket.account_ref.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Self::OAuthThenStandbyKey { organization_ref, .. } = self {
            if organization_ref.as_ref().is_some_and(|value| value.chars().any(char::is_control)) {
                return Err("standby recovery requires a provider and a bounded explicit organization reference".into());
            }
        }
        Ok(())
    }

    pub fn validate_provider(&self, provider: &str) -> Result<(), String> {
        self.validate()?;
        if matches!(self, Self::PinnedAccount { provider_id, .. } | Self::OAuthThenStandbyKey { provider_id, .. } if provider_id != provider) {
            return Err("AccountMismatch: selected provider differs from pinned account".into());
        }
        Ok(())
    }

    pub fn check(&self, ticket: &ox_auth::AuthDispatchTicket) -> Result<(), String> {
        self.validate_provider(&ticket.observation.provider_id)?;
        if let Self::PinnedAccount { owner_scope, account_ref, .. } = self {
            if *owner_scope != ticket.observation.owner_scope || *account_ref != ticket.account_ref {
                return Err("AccountMismatch: auth owner selection differs from pinned account".into());
            }
        }
        Ok(())
    }
}
