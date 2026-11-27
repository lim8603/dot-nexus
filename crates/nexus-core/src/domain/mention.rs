//! Pure slug validation and mention parsing utilities (`TASK-007`).

use nexus_protocol::{DomainError, ErrorCode};

/// Validates that a room, worker, human, or skill slug contains only safe lowercase ASCII
/// alphanumerics, hyphens, or underscores, and blocks path traversal sequences (`NFR-005`).
pub fn validate_slug(raw: &str, field_name: &str) -> Result<(), DomainError> {
    if raw.is_empty() || raw.len() > 64 {
        return Err(DomainError::validation(format!(
            "{field_name} must be between 1 and 64 characters."
        )));
    }

    if raw.contains("..") || raw.contains('/') || raw.contains('\\') {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            format!("{field_name} contains disallowed path traversal characters."),
        ));
    }

    let valid = raw
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    let starts_alnum = raw
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());

    if !valid || !starts_alnum {
        return Err(DomainError::validation(format!(
            "{field_name} must start with a lowercase letter or digit and use only [a-z0-9-_]."
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ErrorCode;

    use super::validate_slug;

    #[test]
    fn slug_validation_accepts_valid_and_blocks_traversal() {
        assert!(validate_slug("general", "room").is_ok());
        assert!(validate_slug("claude-desk_01", "worker_id").is_ok());

        let err = validate_slug("../etc/passwd", "skill").expect_err("traversal must fail");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);

        let err_upper = validate_slug("UpperCase", "room").expect_err("uppercase must fail");
        assert_eq!(err_upper.code, ErrorCode::ErrValidation);
    }
}
