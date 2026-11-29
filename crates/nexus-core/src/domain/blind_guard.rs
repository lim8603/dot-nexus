//! Pure `BlindGuard` domain filter (`FR-014`, `REQ-002 R8`, `REQ-026 R3`).

use nexus_protocol::{ActorScope, MessageDto, SenderType, ThreadKind, ThreadStatus};

/// Returns `true` when `BlindGuard` must hide peer workers' messages from the viewer
/// (`parallel_ask` + `open` + `blind_mode == true` + `ActorScope::Worker`).
#[must_use]
pub const fn is_blind_active(
    actor_scope: ActorScope,
    thread_kind: ThreadKind,
    thread_status: ThreadStatus,
    blind_mode: bool,
) -> bool {
    blind_mode
        && matches!(thread_kind, ThreadKind::ParallelAsk)
        && matches!(thread_status, ThreadStatus::Open)
        && matches!(actor_scope, ActorScope::Worker)
}

/// Filters messages in an open blind `parallel_ask` thread so workers cannot observe
/// peer workers' responses while the thread remains open.
#[must_use]
pub fn filter_blind_messages(
    actor_scope: ActorScope,
    viewer_worker_id: Option<&str>,
    thread_kind: ThreadKind,
    thread_status: ThreadStatus,
    blind_mode: bool,
    messages: Vec<MessageDto>,
) -> Vec<MessageDto> {
    if !is_blind_active(actor_scope, thread_kind, thread_status, blind_mode) {
        return messages;
    }

    messages
        .into_iter()
        .filter(|msg| match msg.sender_type {
            SenderType::Human | SenderType::System => true,
            SenderType::Worker => viewer_worker_id.is_some_and(|id| msg.sender_id == id),
        })
        .collect()
}
