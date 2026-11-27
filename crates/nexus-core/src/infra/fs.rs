//! `.nexus/` local directory layout, path-traversal guards, and symlink/reparse-safe deletion
//! helpers (`data_model.md` §3, `NFR-005`, `REQ-014 R1`).

use std::io::ErrorKind;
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

    /// Validates that a single path segment (`room_id` or `attachment_id`) cannot escape its parent
    /// directory on Windows or POSIX (`NFR-005`).
    pub fn validate_single_segment(raw: &str, field_name: &str) -> Result<(), DomainError> {
        if raw.is_empty()
            || raw == "."
            || raw == ".."
            || raw.contains('/')
            || raw.contains('\\')
            || raw.contains(':')
            || raw.contains('\0')
        {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                format!("{field_name} contains disallowed path segment characters."),
            ));
        }

        let mut comps = Path::new(raw).components();
        match (comps.next(), comps.next()) {
            (Some(Component::Normal(_)), None) => Ok(()),
            _ => Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                format!("{field_name} is not a single normal path segment."),
            )),
        }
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
            Self::validate_single_segment(seg, "path_rel segment")?;
        }

        let mut resolved = self.root.clone();
        for seg in segments {
            resolved.push(seg);
        }
        Ok(resolved)
    }

    /// Deletes a single room attachment file (`files/<room_id>/<attachment_id>`) while refusing
    /// to traverse any symlink or Windows NTFS reparse point along `files/`, `files/<room_id>/`,
    /// or the leaf file itself (`REQ-014 R1`). Never calls `remove_dir_all`.
    pub fn delete_attachment_file(
        &self,
        room_id: &str,
        attachment_id: &str,
    ) -> Result<(), DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;
        Self::validate_single_segment(attachment_id, "attachment_id")?;

        let Some(canonical_room_dir) = self.verified_room_files_dir(room_id)? else {
            return Ok(());
        };

        let file_path = canonical_room_dir.join(attachment_id);
        let meta = match std::fs::symlink_metadata(&file_path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(_) => {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to inspect attachment file metadata.",
                ));
            }
        };

        if is_link_or_reparse(&meta) || !meta.file_type().is_file() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Refused to delete non-regular file or symlink/reparse point for attachment.",
            ));
        }

        match std::fs::remove_file(&file_path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(_) => Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to remove attachment file.",
            )),
        }
    }

    /// Deletes a room's attachment directory (`files/<room_id>`) without using `remove_dir_all`,
    /// refusing symlinks/reparse points at `files/`, `files/<room_id>/`, or any child entry
    /// (`REQ-014 R1`).
    pub fn delete_room_dir(&self, room_id: &str) -> Result<(), DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;

        let Some(canonical_room_dir) = self.verified_room_files_dir(room_id)? else {
            return Ok(());
        };

        let entries = match std::fs::read_dir(&canonical_room_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(_) => {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to enumerate room files directory.",
                ));
            }
        };

        for entry_res in entries {
            let entry = entry_res.map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to read room directory entry.",
                )
            })?;
            let child_path = entry.path();
            let meta = match std::fs::symlink_metadata(&child_path) {
                Ok(meta) => meta,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(_) => {
                    return Err(DomainError::new(
                        ErrorCode::ErrInternal,
                        "Failed to inspect room child metadata.",
                    ));
                }
            };

            // Attachments are stored flat under files/<room_id>/<attachment_id>.
            // Never follow symlinks/reparse points or recursively wipe unexpected directories.
            if is_link_or_reparse(&meta) || !meta.file_type().is_file() {
                return Err(DomainError::new(
                    ErrorCode::ErrPathTraversal,
                    "Refused to traverse symlink/reparse point or unexpected subdirectory inside room files dir.",
                ));
            }

            match std::fs::remove_file(&child_path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(_) => {
                    return Err(DomainError::new(
                        ErrorCode::ErrInternal,
                        "Failed to remove regular file inside room files directory.",
                    ));
                }
            }
        }

        match std::fs::remove_dir(&canonical_room_dir) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(_) => Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to remove room files directory.",
            )),
        }
    }

    /// Verifies that `<root>/files` and `<root>/files/<room_id>` exist as real directories
    /// (never symlinks or Windows NTFS reparse points/junctions) and that the canonical room
    /// directory lies strictly inside the canonical `<root>/files` boundary.
    ///
    /// Returns `Ok(None)` if either `<root>/files` or `<root>/files/<room_id>` does not exist.
    fn verified_room_files_dir(&self, room_id: &str) -> Result<Option<PathBuf>, DomainError> {
        let files_dir = self.files_dir();
        let files_meta = match std::fs::symlink_metadata(&files_dir) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to inspect files root metadata.",
                ));
            }
        };

        if is_link_or_reparse(&files_meta) || !files_meta.file_type().is_dir() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Hub files root is a symlink/reparse point or not a directory.",
            ));
        }

        let canonical_files = std::fs::canonicalize(&files_dir).map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to canonicalize hub files root.",
            )
        })?;

        let room_dir = canonical_files.join(room_id);
        let room_meta = match std::fs::symlink_metadata(&room_dir) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to inspect room directory metadata.",
                ));
            }
        };

        if is_link_or_reparse(&room_meta) || !room_meta.file_type().is_dir() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Room files directory is a symlink/reparse point or not a directory.",
            ));
        }

        let canonical_room = std::fs::canonicalize(&room_dir).map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to canonicalize room files directory.",
            )
        })?;

        if canonical_room.parent() != Some(canonical_files.as_path()) {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Resolved room directory escapes hub files boundary.",
            ));
        }

        Ok(Some(canonical_room))
    }
}

/// Returns `true` for POSIX symlinks, Windows symlinks, and Windows NTFS junctions/reparse points.
fn is_link_or_reparse(meta: &std::fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return true;
        }
    }
    false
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
            "files/C:/room-1",
        ] {
            let err = dir
                .resolve_under_files(bad)
                .expect_err("unsafe path must be rejected");
            assert_eq!(err.code, ErrorCode::ErrPathTraversal, "path: {bad}");
        }
    }
}
