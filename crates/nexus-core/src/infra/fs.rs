//! `.nexus/` local directory layout, path-traversal guards, and capability-handle-bound
//! (`cap-std` + `cap_primitives::fs::open_dir_nofollow`) symlink/reparse/TOCTOU-safe deletion
//! helpers (`data_model.md` §3, `NFR-005`, `REQ-014 R1`, `REQ-015 R1`, `REQ-016 R1`).

use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use cap_primitives::fs::open_dir_nofollow;
use cap_std::ambient_authority;
use cap_std::fs::{Dir, Metadata};
use io_lifetimes::AsFilelike;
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

    /// Path to the OS-level exclusive hub ownership lock file (`.nexus/.nexus.lock`).
    #[must_use]
    pub fn lock_file_path(&self) -> PathBuf {
        self.root.join(".nexus.lock")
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
    /// `open_dir_nofollow` at every directory step (`root -> files -> <room_id>`) and
    /// handle-relative file deletion (`REQ-015 R1`, `REQ-016 R1`, `REQ-018 R1`).
    pub fn delete_attachment_file(
        &self,
        room_id: &str,
        attachment_id: &str,
    ) -> Result<(), DomainError> {
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(());
        };
        delete_attachment_file_from_root(&root_handle, room_id, attachment_id)
    }

    /// Deletes a room's attachment directory (`files/<room_id>`) via `open_dir_nofollow`,
    /// handle-relative child file removal, and `Dir::remove_open_dir(self)` (never calling
    /// `remove_dir_all`, `REQ-015 R1`, `REQ-016 R1`, `REQ-017 R3`, `REQ-018 R1`).
    ///
    /// # Platform guarantee boundary (`REQ-017 R3`)
    /// - **Child file cleanup (POSIX & Windows):** Strictly handle-bound to the verified
    ///   `open_dir_nofollow` directory handle (`room_handle`).
    /// - **Final empty directory removal (`remove_open_dir`):** On POSIX, `cap-primitives`
    ///   verifies directory identity before unlinking. On Windows (under workspace-wide
    ///   `unsafe_code = "forbid"`), `cap-primitives 3.4.6` resolves the handle path, closes the
    ///   handle, and calls `std::fs::remove_dir(path)` without handle-bound disposition; therefore
    ///   `dot-nexus` coordinates directory-name reuse with final removal via DB `INSERT`/`UPDATE`
    ///   reuse-blocking triggers (`ERR_ROOM_DELETION_PENDING`), OS-level exclusive data-directory
    ///   ownership (`.nexus.lock`), and OS-thread sweep serialization until
    ///   `finish_claimed_deletions` commits. Any non-`NotFound` error is returned as `Err` and
    ///   never counted as a succeeded sweep.
    pub fn delete_room_dir(&self, room_id: &str) -> Result<(), DomainError> {
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(());
        };
        delete_room_dir_from_root(&root_handle, room_id)
    }

    /// Opens `<root>` as a capability handle and then opens `files` using `open_dir_nofollow`
    /// so symlinks or Windows NTFS junctions/reparse points are rejected atomically during open.
    #[cfg(test)]
    fn open_files_dir_handle(&self) -> Result<Option<Dir>, DomainError> {
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(None);
        };
        open_child_dir_no_link(&root_handle, "files")
    }
}

/// Opens a data directory root as a capability handle, returning `Ok(None)` if it does not exist.
pub(crate) fn open_root_dir_handle(root: &Path) -> Result<Option<Dir>, DomainError> {
    match Dir::open_ambient_dir(root, ambient_authority()) {
        Ok(dir) => Ok(Some(dir)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(map_cap_dir_error(err)),
    }
}

/// Deletes a single room attachment file (`files/<room_id>/<attachment_id>`) strictly relative to
/// an already-opened data directory `root_handle` (`REQ-018 R1`).
pub(crate) fn delete_attachment_file_from_root(
    root_handle: &Dir,
    room_id: &str,
    attachment_id: &str,
) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(room_id, "room_id")?;
    NexusDataDir::validate_single_segment(attachment_id, "attachment_id")?;

    let Some(files_handle) = open_child_dir_no_link(root_handle, "files")? else {
        return Ok(());
    };
    let Some(room_handle) = open_child_dir_no_link(&files_handle, room_id)? else {
        return Ok(());
    };

    delete_attachment_from_room_handle(&room_handle, attachment_id)
}

/// Deletes a room's attachment directory (`files/<room_id>`) strictly relative to an
/// already-opened data directory `root_handle` (`REQ-018 R1`).
pub(crate) fn delete_room_dir_from_root(
    root_handle: &Dir,
    room_id: &str,
) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(room_id, "room_id")?;

    let Some(files_handle) = open_child_dir_no_link(root_handle, "files")? else {
        return Ok(());
    };
    let Some(room_handle) = open_child_dir_no_link(&files_handle, room_id)? else {
        return Ok(());
    };

    delete_children_from_room_handle(&room_handle)?;

    // Remove the emptied directory handle; any non-NotFound error (e.g. DirectoryNotEmpty if
    // another object occupies the path or a concurrent file appeared) is surfaced as Err.
    match room_handle.remove_open_dir() {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(map_cap_dir_error(err)),
    }
}

/// Opens a direct child directory relative to an already-open `parent` handle using
/// `cap_primitives::fs::open_dir_nofollow` (atomic `O_DIRECTORY | O_NOFOLLOW` on POSIX /
/// `FollowSymlinks::No` on Windows), then verifies the opened handle's own `dir_metadata` is not
/// a symlink or reparse point (`REQ-016 R1`).
pub(crate) fn open_child_dir_no_link(
    parent: &Dir,
    child_name: &str,
) -> Result<Option<Dir>, DomainError> {
    NexusDataDir::validate_single_segment(child_name, "child_name")?;

    let parent_view = parent.as_filelike_view::<std::fs::File>();
    let std_dir = match open_dir_nofollow(&parent_view, Path::new(child_name)) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_cap_dir_error(err)),
    };

    let dir = Dir::from_std_file(std_dir);

    // Defense-in-depth: inspect the opened handle's own metadata (no path re-resolution).
    let meta = dir.dir_metadata().map_err(map_cap_dir_error)?;
    if is_cap_link_or_reparse(&meta) || !meta.file_type().is_dir() {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            "Opened directory handle is a symlink/reparse point or not a directory.",
        ));
    }

    Ok(Some(dir))
}

/// Deletes a single regular file relative to an already-verified open `room_handle`.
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
    let is_loop_or_reparse = matches!(
        err.kind(),
        ErrorKind::PermissionDenied | ErrorKind::InvalidInput | ErrorKind::NotADirectory
    ) || format!("{:?}", err.kind()) == "FilesystemLoop";

    #[cfg(unix)]
    let is_loop_or_reparse = is_loop_or_reparse || matches!(err.raw_os_error(), Some(40 | 62));

    #[cfg(windows)]
    let is_loop_or_reparse = is_loop_or_reparse
        || matches!(
            err.raw_os_error(),
            Some(
                5       // ERROR_ACCESS_DENIED
                | 267   // ERROR_DIRECTORY
                | 336   // ERROR_DIRECTORY_NOT_SUPPORTED
                | 681   // ERROR_STOPPED_ON_SYMLINK (cap-primitives FollowSymlinks::No)
                | 1142  // ERROR_TOO_MANY_LINKS (cap-primitives too_many_symlinks)
                | 1920  // ERROR_CANT_ACCESS_FILE
                | 1921  // ERROR_CANT_RESOLVE_FILENAME
                | 4390  // ERROR_NOT_A_REPARSE_POINT
                | 4392  // ERROR_INVALID_REPARSE_DATA
                | 4393  // ERROR_REPARSE_TAG_INVALID
                | 4394  // ERROR_REPARSE_TAG_MISMATCH
                | 4395 // ERROR_REPARSE_POINT_ENCOUNTERED
            )
        );

    if is_loop_or_reparse {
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
    fn open_dir_nofollow_rejects_sibling_room_link_inside_same_files_dir() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-sibling-link-test-{}", new_uuid_v7()));
        let nexus_root = base_tmp.join("nexus");
        let data_dir = NexusDataDir::new(&nexus_root);

        let room_b = data_dir.files_dir().join("room-b");
        std::fs::create_dir_all(&room_b).expect("create room-b");
        let room_b_file = room_b.join("important.txt");
        std::fs::write(&room_b_file, b"keep-room-b").expect("write room-b file");

        // Create an intra-root link `files/room-a -> files/room-b` (same parent directory!).
        // Ordinary `Dir::open_dir` would follow this into room-b; `open_dir_nofollow` MUST reject it.
        let room_a_link = data_dir.files_dir().join("room-a");
        #[cfg(windows)]
        {
            let status = std::process::Command::new("cmd")
                .args([
                    "/C",
                    "mklink",
                    "/J",
                    &room_a_link.to_string_lossy(),
                    &room_b.to_string_lossy(),
                ])
                .status()
                .expect("run mklink /J");
            assert!(status.success(), "mklink /J must succeed");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&room_b, &room_a_link).expect("create sibling symlink");
        }

        let files_handle = data_dir
            .open_files_dir_handle()
            .expect("open files handle")
            .expect("files dir exists");

        // Atomic open_dir_nofollow must reject the sibling link directly without separate pre-check.
        let err = open_child_dir_no_link(&files_handle, "room-a")
            .expect_err("intra-root link to sibling room must be rejected at open");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);

        assert!(
            data_dir
                .delete_attachment_file("room-a", "important.txt")
                .is_err()
        );
        assert!(data_dir.delete_room_dir("room-a").is_err());
        assert!(
            room_b_file.exists(),
            "sibling room-b file must remain completely untouched"
        );

        drop(files_handle);
        #[cfg(windows)]
        let _ = std::fs::remove_dir(&room_a_link);
        #[cfg(unix)]
        let _ = std::fs::remove_file(&room_a_link);
        let _ = std::fs::remove_dir_all(&base_tmp);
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

        let files_handle = data_dir
            .open_files_dir_handle()
            .expect("open files handle")
            .expect("files dir exists");
        let room_handle = open_child_dir_no_link(&files_handle, "room-swap")
            .expect("open room-swap handle")
            .expect("room-swap exists");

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

        delete_attachment_from_room_handle(&room_handle, "att-1")
            .expect("handle-relative deletion must succeed");
        delete_attachment_from_room_handle(&room_handle, "att-1")
            .expect("idempotent deletion of missing file must succeed");

        // Removing the verified open room handle itself must remove only the original directory
        // (or moved original directory) and NEVER delete the swapped-in link or outside target.
        let remove_res = room_handle.remove_open_dir();
        drop(files_handle);

        assert!(
            outside_dir.exists() && outside_sentinel.exists(),
            "external target directory and sentinel must never be touched"
        );
        if renamed {
            assert!(!moved_path.join("att-1").exists());
            if remove_res.is_ok() {
                assert!(!moved_path.exists());
            }
            assert!(
                room_path.symlink_metadata().is_ok(),
                "swapped-in link entry must not be removed when original handle was moved"
            );
            #[cfg(windows)]
            let _ = std::fs::remove_dir(&room_path);
            #[cfg(unix)]
            let _ = std::fs::remove_file(&room_path);
        } else {
            remove_res.expect("unrenamed empty room handle removal must succeed");
            assert!(!orig_att.exists());
            assert!(!room_path.exists());
        }

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn room_dir_removal_surfaces_error_when_non_empty_or_containing_subdir_and_preserves_siblings()
    {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-nonempty-dir-test-{}", new_uuid_v7()));
        let nexus_root = base_tmp.join("nexus");
        let data_dir = NexusDataDir::new(&nexus_root);

        let room_sub = data_dir.files_dir().join("room-sub");
        let nested = room_sub.join("nested-dir");
        let sibling_room = data_dir.files_dir().join("room-sibling");
        std::fs::create_dir_all(&nested).expect("create nested dir");
        std::fs::create_dir_all(&sibling_room).expect("create sibling room");
        let nested_file = nested.join("keep.txt");
        let sibling_file = sibling_room.join("sibling.txt");
        std::fs::write(&nested_file, b"keep-nested").expect("write nested file");
        std::fs::write(&sibling_file, b"keep-sibling").expect("write sibling file");

        // 1. delete_room_dir refuses nested directories instead of recursing or reporting Ok.
        let err = data_dir
            .delete_room_dir("room-sub")
            .expect_err("room containing subdirectory must fail deletion");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);
        assert!(nested_file.exists(), "nested file must remain untouched");
        assert!(
            sibling_file.exists(),
            "sibling room file must remain untouched"
        );

        // 2. Final remove_open_dir on a non-empty room directory must return Err (never Ok)
        //    and map to ErrInternal rather than NotFound/success.
        let room_busy = data_dir.files_dir().join("room-busy");
        std::fs::create_dir_all(&room_busy).expect("create room-busy");
        let busy_file = room_busy.join("late-file.txt");
        std::fs::write(&busy_file, b"still-present").expect("write late file");

        let files_handle = data_dir
            .open_files_dir_handle()
            .expect("open files handle")
            .expect("files dir exists");
        let busy_handle = open_child_dir_no_link(&files_handle, "room-busy")
            .expect("open room-busy")
            .expect("room-busy exists");
        let raw_err = busy_handle
            .remove_open_dir()
            .expect_err("non-empty directory must fail remove_open_dir");
        let mapped = super::map_cap_dir_error(raw_err);
        assert_eq!(mapped.code, ErrorCode::ErrInternal);
        assert!(
            busy_file.exists(),
            "non-empty room file must survive failed remove_open_dir"
        );
        assert!(sibling_file.exists(), "sibling room file must survive");

        drop(files_handle);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
