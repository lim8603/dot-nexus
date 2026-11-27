//! `.nexus/` local directory layout, path-traversal guards, and capability-handle-bound
//! (`cap-std`) symlink/reparse/TOCTOU-safe deletion helpers (`data_model.md` §3, `NFR-005`,
//! `REQ-014 R1`, `REQ-015 R1`).

use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use cap_std::ambient_authority;
use cap_std::fs::{Dir, Metadata};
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

    /// Deletes a single room attachment file (`files/<room_id>/<attachment_id>`) using
    /// capability-scoped OS directory handles (`cap_std::fs::Dir`) so every step
    /// (`root -> files -> <room_id> -> <attachment_id>`) is handle-relative, rejects symlinks and
    /// Windows NTFS junctions/reparse points, and eliminates path-re-resolution TOCTOU (`REQ-015 R1`).
    pub fn delete_attachment_file(
        &self,
        room_id: &str,
        attachment_id: &str,
    ) -> Result<(), DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;
        Self::validate_single_segment(attachment_id, "attachment_id")?;

        let Some(files_handle) = self.open_files_dir_handle()? else {
            return Ok(());
        };
        let Some(room_handle) = open_child_dir_no_link(&files_handle, room_id)? else {
            return Ok(());
        };

        delete_attachment_from_room_handle(&room_handle, attachment_id)
    }

    /// Deletes a room's attachment directory (`files/<room_id>`) via handle-relative enumeration
    /// and removal (`cap_std::fs::Dir`) without ever calling `remove_dir_all` (`REQ-015 R1`).
    pub fn delete_room_dir(&self, room_id: &str) -> Result<(), DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;

        let Some(files_handle) = self.open_files_dir_handle()? else {
            return Ok(());
        };
        let Some(room_handle) = open_child_dir_no_link(&files_handle, room_id)? else {
            return Ok(());
        };

        delete_children_from_room_handle(&room_handle)?;
        drop(room_handle);

        // Re-check symlink_metadata relative to the SAME `files_handle` before removing the dir entry.
        match files_handle.symlink_metadata(room_id) {
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_cap_dir_error(err)),
            Ok(meta) => {
                if is_cap_link_or_reparse(&meta) || !meta.file_type().is_dir() {
                    return Err(DomainError::new(
                        ErrorCode::ErrPathTraversal,
                        "Refused to remove symlink/reparse point or non-directory room entry.",
                    ));
                }
            }
        }

        match files_handle.remove_dir(room_id) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(map_cap_dir_error(err)),
        }
    }

    /// Opens `<root>` as a capability handle and then opens the `files` child directory without
    /// following symlinks or Windows NTFS reparse points.
    fn open_files_dir_handle(&self) -> Result<Option<Dir>, DomainError> {
        let root_handle = match Dir::open_ambient_dir(&self.root, ambient_authority()) {
            Ok(dir) => dir,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(map_cap_dir_error(err)),
        };

        open_child_dir_no_link(&root_handle, "files")
    }
}

/// Opens a direct child directory relative to an already-open `parent` handle, rejecting symlinks
/// and Windows reparse points/junctions.
pub(crate) fn open_child_dir_no_link(
    parent: &Dir,
    child_name: &str,
) -> Result<Option<Dir>, DomainError> {
    let meta = match parent.symlink_metadata(child_name) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_cap_dir_error(err)),
    };

    if is_cap_link_or_reparse(&meta) || !meta.file_type().is_dir() {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            "Refused to traverse symlink/reparse point or non-directory entry.",
        ));
    }

    match parent.open_dir(child_name) {
        Ok(dir) => Ok(Some(dir)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(map_cap_dir_error(err)),
    }
}

/// Deletes a single regular file relative to an already-verified open `room_handle`.
///
/// Because every operation executes against the open OS directory handle (`unlinkat` / NT relative
/// handle), swapping the directory path in the parent namespace cannot redirect this deletion
/// (`REQ-015 R1`).
pub(crate) fn delete_attachment_from_room_handle(
    room_handle: &Dir,
    attachment_id: &str,
) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(attachment_id, "attachment_id")?;

    let meta = match room_handle.symlink_metadata(attachment_id) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(map_cap_dir_error(err)),
    };

    if is_cap_link_or_reparse(&meta) || !meta.file_type().is_file() {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            "Refused to delete non-regular file or symlink/reparse point for attachment.",
        ));
    }

    match room_handle.remove_file(attachment_id) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(map_cap_dir_error(err)),
    }
}

/// Removes all regular direct child files from an already-verified open `room_handle`.
pub(crate) fn delete_children_from_room_handle(room_handle: &Dir) -> Result<(), DomainError> {
    let entries = match room_handle.entries() {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(map_cap_dir_error(err)),
    };

    for entry_res in entries {
        let entry = entry_res.map_err(map_cap_dir_error)?;
        let file_name = entry.file_name();
        let name_str = file_name.to_str().ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Room files directory contains non-UTF-8 child entry.",
            )
        })?;
        delete_attachment_from_room_handle(room_handle, name_str)?;
    }
    Ok(())
}

/// Returns `true` for POSIX symlinks, Windows symlinks, and Windows NTFS junctions/reparse points.
fn is_cap_link_or_reparse(meta: &Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use cap_std::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return true;
        }
    }
    false
}

fn map_cap_dir_error(err: std::io::Error) -> DomainError {
    if err.kind() == ErrorKind::PermissionDenied || err.kind() == ErrorKind::InvalidInput {
        return DomainError::new(
            ErrorCode::ErrPathTraversal,
            "Filesystem capability boundary rejected unsafe path or link traversal.",
        );
    }
    DomainError::new(ErrorCode::ErrInternal, "Local filesystem operation failed.")
}

#[cfg(test)]
mod tests {
    use nexus_protocol::{ErrorCode, new_uuid_v7};

    use super::{NexusDataDir, delete_attachment_from_room_handle, open_child_dir_no_link};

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

    #[test]
    fn open_room_handle_deletion_is_immune_to_path_swap_toctou() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-toctou-test-{}", new_uuid_v7()));
        let nexus_root = base_tmp.join("nexus");
        let outside_dir = base_tmp.join("outside_target");
        let data_dir = NexusDataDir::new(&nexus_root);

        let room_path = data_dir.files_dir().join("room-swap");
        let moved_path = base_tmp.join("room-moved");
        std::fs::create_dir_all(&room_path).expect("create room-swap");
        std::fs::create_dir_all(&outside_dir).expect("create outside_target");

        let orig_att = room_path.join("att-1");
        let outside_sentinel = outside_dir.join("att-1");
        std::fs::write(&orig_att, b"original-attachment").expect("write original");
        std::fs::write(&outside_sentinel, b"external-sentinel").expect("write sentinel");

        // Step 1: Open capability handle to `files/room-swap`.
        let files_handle = data_dir
            .open_files_dir_handle()
            .expect("open files handle")
            .expect("files dir exists");
        let room_handle = open_child_dir_no_link(&files_handle, "room-swap")
            .expect("open room-swap handle")
            .expect("room-swap exists");

        // Step 2: Simulate mid-flight TOCTOU swap of the path `files/room-swap` -> link to `outside_dir`.
        // Note: on Windows an open directory handle prevents renaming `room-swap` itself, proving
        // OS-level handle pinning; on Unix renaming succeeds while the open fd stays bound to the
        // original inode! In both cases, handle-relative deletion must never touch `outside_sentinel`.
        let renamed = std::fs::rename(&room_path, &moved_path).is_ok();
        if renamed {
            #[cfg(windows)]
            {
                let _ = std::process::Command::new("cmd")
                    .args([
                        "/C",
                        "mklink",
                        "/J",
                        &room_path.to_string_lossy(),
                        &outside_dir.to_string_lossy(),
                    ])
                    .status();
            }
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(&outside_dir, &room_path).expect("symlink swap");
            }
        }

        // Step 3: Delete via the already-opened `room_handle`.
        delete_attachment_from_room_handle(&room_handle, "att-1")
            .expect("handle-relative deletion must succeed");
        // Idempotent second call when file is already absent.
        delete_attachment_from_room_handle(&room_handle, "att-1")
            .expect("idempotent deletion of missing file must succeed");

        drop(room_handle);
        drop(files_handle);

        assert!(
            outside_sentinel.exists(),
            "external sentinel must never be touched"
        );
        if renamed {
            assert!(!moved_path.join("att-1").exists());
            #[cfg(windows)]
            let _ = std::fs::remove_dir(&room_path);
            #[cfg(unix)]
            let _ = std::fs::remove_file(&room_path);
        } else {
            assert!(!orig_att.exists());
        }

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
