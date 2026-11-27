//! Pure thread and autonomous mission budget/state invariants (`ADR-006`, `REQ-006 R7`).

use nexus_protocol::{DomainError, ThreadKind};

use crate::domain::model::{MAX_THREAD_TURNS, MIN_MISSION_MAX_TURNS};

/// Validates thread `max_turns` constraints (`3..=100` for missions, `1..=100` for others).
pub fn validate_thread_max_turns(kind: ThreadKind, max_turns: u32) -> Result<(), DomainError> {
    let min_turns = match kind {
        ThreadKind::Mission => MIN_MISSION_MAX_TURNS,
        ThreadKind::Chat | ThreadKind::ParallelAsk | ThreadKind::Debate => 1,
    };

    if max_turns < min_turns || max_turns > MAX_THREAD_TURNS {
        return Err(DomainError::validation(format!(
            "max_turns for {kind:?} must be within {min_turns}..={MAX_THREAD_TURNS}."
        )));
    }

    Ok(())
}

/// Computes `regular_turn_cap = max_turns - 1`, reserving the final turn strictly for `Summarizing`.
#[must_use]
pub const fn mission_regular_turn_cap(max_turns: u32) -> u32 {
    max_turns.saturating_sub(1)
}

#[cfg(test)]
mod tests {
    use nexus_protocol::{ErrorCode, ThreadKind};

    use super::{mission_regular_turn_cap, validate_thread_max_turns};

    #[test]
    fn mission_max_turns_enforces_minimum_three_and_reserves_summary_slot() {
        let err = validate_thread_max_turns(ThreadKind::Mission, 2)
            .expect_err("mission max_turns < 3 must fail");
        assert_eq!(err.code, ErrorCode::ErrValidation);

        assert!(validate_thread_max_turns(ThreadKind::Mission, 3).is_ok());
        assert_eq!(mission_regular_turn_cap(3), 2);
        assert!(validate_thread_max_turns(ThreadKind::Mission, 100).is_ok());
        assert!(validate_thread_max_turns(ThreadKind::Mission, 101).is_err());
    }
}
