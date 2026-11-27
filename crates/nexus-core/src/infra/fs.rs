//! `.nexus/` local directory layout and path-traversal-safe resolution helpers (`data_model.md`).

use std::path::{Component, Path, PathBuf};

use nexus_protocol::{DomainError, ErrorCode};

/// Canonical filesystem layout rooted at `--data-dir` (default `.nexus/`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NexusDataDir {
    root: PathBuf,
}

impl NexusDataDir {
    /// Constructs a layout helper for the given data directory root.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Returns the root `.nexus/` directory path.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path to the primary SQLite WAL database (`.nexus/nexus.db`).
    #[must_use]
    pub fn db_path(&self) -> PathBuf {
        self.root.join("nexus.db")
    }

    /// Path to worker auth token hash config (`.nexus/auth.json`).
    #[must_use]
    pub fn auth_json_path(&self) -> PathBuf {
        self.root.join("auth.json")
    }

    /// Directory for uploaded media attachments (`.nexus/files/`).
    #[must_use]
    pub fn files_dir(&self) -> PathBuf {
        self.root.join("files")
    }

    /// Directory for two-phase handoff summaries (`.nexus/handoffs/`).
    #[must_use]
    pub fn handoffs_dir(&self) -> PathBuf {
        self.root.join("handoffs")
    }

    /// Directory for shared skills (`.nexus/skills/`).
    #[must_use]
    pub fn skills_dir(&self) -> PathBuf {
        self.root.join("skills")
    }

    /// Directory for auto-generated local CA and server TLS certificates (`.nexus/tls/`).
    #[must_use]
    pub fn tls_dir(&self) -> PathBuf {
        self.root.join("tls")
    }

    /// Safely resolves a relative path stored in `attachments.stored_rel_path` or
    /// `pending_file_deletions.path_rel` strictly beneath `<root>/files/`.
    ///
    /// Rejects absolute paths, drive prefixes, parent/current directory segments (`.`, `..`),
    /// empty segments, backslashes, NUL bytes, and paths outside the `files/` subtree (`NFR-005`).
    pub fn resolve_under_files(&self, path_rel: &str) -> Result<PathBuf, DomainError> {
        if path_rel.is_empty()
            || path_rel.contains('\\')
            || path_rel.contains('\0')
            || path_rel.contains(':')
        {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Invalid relative file path.",
            ));
        }

        let segments: Vec<&str> = path_rel.split('/').collect();
        if segments.len() < 2 || segments[0] != "files" {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Relative file path must target an entry under files/<room_id>/.",
            ));
        }

        for seg in &segments {
            if seg.is_empty() || *seg == "." || *seg == ".." {
                return Err(DomainError::new(
                    ErrorCode::ErrPathTraversal,
                    "Relative file path contains disallowed path segments.",
                ));
            }
        }

        let mut resolved = self.root.clone();
        for seg in segments {
            let mut comps = Path::new(seg).components();
            match (comps.next(), comps.next()) {
                (Some(Component::Normal(normal)), None) => resolved.push(normal),
                _ => {
                    return Err(DomainError::new(
                        ErrorCode::ErrPathTraversal,
                        "Relative file path contains disallowed path components.",
                    ));
                }
            }
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ErrorCode;

    use super::NexusDataDir;

    #[test]
    fn resolve_under_files_accepts_valid_paths_and_blocks_traversal() {
        let dir = NexusDataDir::new(".nexus");

        let ok_file = dir
            .resolve_under_files("files/room-1/att-uuid")
            .expect("valid attachment path");
        assert!(ok_file.ends_with(std::path::Path::new(".nexus/files/room-1/att-uuid")));

        let ok_room = dir
            .resolve_under_files("files/room-1")
            .expect("valid room dir path");
        assert!(ok_room.ends_with(std::path::Path::new(".nexus/files/room-1")));

        for bad in [
            "",
            "files",
            "skills/my-skill/SKILL.md",
            "files/../nexus.db",
            "../etc/passwd",
            "/etc/passwd",
            "files\\room-1\\att-1",
            "files/./room-1",
        ] {
            let err = dir
                .resolve_under_files(bad)
                .expect_err("unsafe path must be rejected");
            assert_eq!(err.code, ErrorCode::ErrPathTraversal, "path: {bad}");
        }
    }
}
