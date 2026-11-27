//! Pure `BlindGuard` domain filter (`FR-014`, `REQ-002 R8`, implemented in `TASK-013`).

use nexus_protocol::{ActorScope, MessageDto, SenderType, ThreadKind, ThreadStatus};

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
    let blind_active = blind_mode
        && thread_kind == ThreadKind::ParallelAsk
        && thread_status == ThreadStatus::Open
        && actor_scope == ActorScope::Worker;

    if !blind_active {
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
