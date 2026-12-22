mod commands;
pub(crate) mod control;
#[cfg(unix)]
pub(crate) mod delegated_models;
mod delivery;
pub mod delta;
pub mod framing;
mod input;
pub(crate) mod replay;
#[cfg(unix)]
pub mod listen;
#[cfg(not(unix))]
pub mod listen_tcp;
#[cfg(unix)]
pub mod prompt_client;
mod wire;

pub(crate) fn runtime_capabilities() -> [ox_protocol::ui::Capability; 18] {
    [ox_protocol::ui::Capability::DurableAdmissionV1,
        ox_protocol::ui::Capability::AuthDispatchPolicyV1,
        ox_protocol::ui::Capability::RoleChildSpawnV1,
        ox_protocol::ui::Capability::ManualRetryV1,
        ox_protocol::ui::Capability::TurnRewindV1,
        ox_protocol::ui::Capability::CompactFirstModelV1,
        ox_protocol::ui::Capability::PlanReviewV1,
        ox_protocol::ui::Capability::SideQuestionV1,
        ox_protocol::ui::Capability::CacheWarming,
        ox_protocol::ui::Capability::PredictionV1,
        ox_protocol::ui::Capability::CombinedModelThinkingV1,
        ox_protocol::ui::Capability::ModelTaskMentionV1,
        ox_protocol::ui::Capability::LoopControlV1,
        ox_protocol::ui::Capability::LanguageServerControlV1,
        ox_protocol::ui::Capability::SessionPickerV1,
        ox_protocol::ui::Capability::SessionManageV1,
        ox_protocol::ui::Capability::SessionArchiveV1,
        ox_protocol::ui::Capability::HostSessionReopenV1]
}

#[must_use]
pub fn identity() -> ox_protocol::ui::HostIdentity {
    ox_protocol::ui::HostIdentity {
        name: "ox-runtime".to_owned(),
        generation: "v0".to_owned(),
        version: env!("OPENCLIS_CARD_VERSION").to_owned(),
    }
}

