//! `.nexus/` local directory layout, path-traversal guards, and capability-handle-bound
//! (`cap-std` + `cap_primitives::fs::open_dir_nofollow`) symlink/reparse/TOCTOU-safe deletion
//! helpers (`data_model.md` §3, `NFR-005`, `REQ-014 R1`, `REQ-015 R1`, `REQ-016 R1`).

use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};

use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
use cap_primitives::fs::open_dir_nofollow;
use cap_std::ambient_authority;
use cap_std::fs::{Dir, Metadata, OpenOptions as CapOpenOptions};
use io_lifetimes::AsFilelike;
use nexus_protocol::{DomainError, ErrorCode, new_uuid_v7};
use serde::{Deserialize, Serialize};

use crate::domain::auth::is_valid_sha256_hex;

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

    /// Ensures `<root>/files/<room_id>` exists as a non-link directory chain and returns the
    /// verified capability handle for `<root>/files/<room_id>` (`FR-003`, `NFR-005`).
    pub fn open_or_create_room_files_dir(&self, room_id: &str) -> Result<Dir, DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;

        ensure_owner_only_dir(&self.root)?;
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Hub data directory disappeared while preparing attachment directory.",
            ));
        };

        match root_handle.create_dir("files") {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }
        let Some(files_handle) = open_child_dir_no_link(&root_handle, "files")? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Hub files directory disappeared while preparing attachment directory.",
            ));
        };

        match files_handle.create_dir(room_id) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }
        open_child_dir_no_link(&files_handle, room_id)?.ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Room attachment directory disappeared immediately after creation.",
            )
        })
    }

    /// Creates a brand-new temporary attachment upload file strictly relative to a verified
    /// `room_dir` capability handle (`create_new`, `FollowSymlinks::No`, non-link check).
    pub fn create_attachment_temp_file(
        room_dir: &Dir,
        tmp_name: &str,
    ) -> Result<std::fs::File, DomainError> {
        Self::validate_single_segment(tmp_name, "tmp_name")?;

        let mut opts = CapOpenOptions::new();
        opts.read(true)
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No);
        let file = room_dir
            .open_with(tmp_name, &opts)
            .map_err(map_cap_dir_error)?
            .into_std();
        if let Err(err) = ensure_opened_file_non_link(&file) {
            drop(file);
            let _ = room_dir.remove_file(tmp_name);
            return Err(err);
        }
        Ok(file)
    }

    /// Atomically publishes a staged upload temp file to `<attachment_id>` inside the same verified
    /// `room_dir` capability handle (`NFR-005`).
    pub fn publish_attachment_temp_file(
        room_dir: &Dir,
        tmp_name: &str,
        attachment_id: &str,
    ) -> Result<(), DomainError> {
        Self::validate_single_segment(tmp_name, "tmp_name")?;
        Self::validate_single_segment(attachment_id, "attachment_id")?;

        // Refuse overwriting an existing entry or symlink/reparse point at the destination.
        match room_dir.symlink_metadata(attachment_id) {
            Ok(_) => {
                return Err(DomainError::new(
                    ErrorCode::ErrPathTraversal,
                    "Attachment destination entry already exists.",
                ));
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }

        room_dir
            .rename(tmp_name, room_dir, attachment_id)
            .map_err(map_cap_dir_error)
    }

    /// Opens an existing attachment (`files/<room_id>/<attachment_id>`) read-only strictly via
    /// capability handles (`open_dir_nofollow` + `FollowSymlinks::No` + single-link regular file
    /// verification), blocking all symlink, NTFS junction, hard-link, and path-traversal escapes.
    pub fn open_attachment_file_no_link(
        &self,
        room_id: &str,
        attachment_id: &str,
    ) -> Result<Option<std::fs::File>, DomainError> {
        Self::validate_single_segment(room_id, "room_id")?;
        Self::validate_single_segment(attachment_id, "attachment_id")?;

        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(None);
        };
        let Some(files_handle) = open_child_dir_no_link(&root_handle, "files")? else {
            return Ok(None);
        };
        let Some(room_handle) = open_child_dir_no_link(&files_handle, room_id)? else {
            return Ok(None);
        };

        let mut opts = CapOpenOptions::new();
        opts.read(true).follow(FollowSymlinks::No);
        let file = match room_handle.open_with(attachment_id, &opts) {
            Ok(f) => f.into_std(),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(map_cap_dir_error(err)),
        };

        ensure_opened_file_non_link(&file)?;
        Ok(Some(file))
    }

    /// Computes and validates the canonical relative summary path
    /// `handoffs/<worker_id>/<handoff_id>.md` (`ADR-005`, `data_model.md` §3).
    pub fn canonical_handoff_rel_path(
        worker_id: &str,
        handoff_id: &str,
    ) -> Result<String, DomainError> {
        Self::validate_single_segment(worker_id, "worker_id")?;
        Self::validate_single_segment(handoff_id, "handoff_id")?;
        if handoff_id.len() > 128 {
            return Err(DomainError::validation(
                "handoff_id exceeds maximum length of 128 bytes.",
            ));
        }
        Ok(format!("handoffs/{worker_id}/{handoff_id}.md"))
    }

    /// Validates that a caller-supplied `summary_rel_path` matches the exact canonical path
    /// `handoffs/<worker_id>/<handoff_id>.md` with zero path traversal.
    pub fn validate_handoff_rel_path(
        worker_id: &str,
        handoff_id: &str,
        summary_rel_path: &str,
    ) -> Result<String, DomainError> {
        let canonical = Self::canonical_handoff_rel_path(worker_id, handoff_id)?;
        let normalized = summary_rel_path
            .strip_prefix(".nexus/")
            .unwrap_or(summary_rel_path);
        if normalized != canonical {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                format!("summary_rel_path must match '{canonical}'."),
            ));
        }
        Ok(canonical)
    }

    /// Atomically persists a Phase 1 handoff summary markdown document under
    /// `<root>/handoffs/<worker_id>/<handoff_id>.md` using `open_dir_nofollow`, temp file +
    /// `sync_all` + handle-relative `rename` (`ADR-005`, `NFR-005`).
    pub fn write_handoff_summary_atomic(
        &self,
        worker_id: &str,
        handoff_id: &str,
        summary_md: &str,
        max_bytes: usize,
    ) -> Result<String, DomainError> {
        let canonical = Self::canonical_handoff_rel_path(worker_id, handoff_id)?;
        if summary_md.len() > max_bytes {
            return Err(DomainError::validation(format!(
                "Handoff summary exceeds maximum size of {max_bytes} bytes."
            )));
        }
        if summary_md.trim().is_empty() {
            return Err(DomainError::validation(
                "Handoff summary markdown cannot be empty.",
            ));
        }

        ensure_owner_only_dir(&self.root)?;
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Hub data directory disappeared while preparing handoff directory.",
            ));
        };

        match root_handle.create_dir("handoffs") {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }
        let Some(handoffs_handle) = open_child_dir_no_link(&root_handle, "handoffs")? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Hub handoffs directory disappeared immediately after creation.",
            ));
        };

        match handoffs_handle.create_dir(worker_id) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }
        let Some(worker_handle) = open_child_dir_no_link(&handoffs_handle, worker_id)? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Worker handoffs directory disappeared immediately after creation.",
            ));
        };

        let file_name = format!("{handoff_id}.md");
        match worker_handle.symlink_metadata(&file_name) {
            Ok(meta) => {
                if !meta.is_file() || meta.file_type().is_symlink() {
                    return Err(DomainError::new(
                        ErrorCode::ErrPathTraversal,
                        "Handoff summary destination is not a regular file.",
                    ));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(map_cap_dir_error(err)),
        }

        let tmp_name = format!(".{handoff_id}.{}.tmp", new_uuid_v7());
        let mut file = Self::create_attachment_temp_file(&worker_handle, &tmp_name)?;
        if let Err(err) = file
            .write_all(summary_md.as_bytes())
            .and_then(|()| file.sync_all())
        {
            drop(file);
            let _ = worker_handle.remove_file(&tmp_name);
            return Err(map_cap_dir_error(err));
        }
        drop(file);

        if let Err(err) = worker_handle.rename(&tmp_name, &worker_handle, &file_name) {
            let _ = worker_handle.remove_file(&tmp_name);
            return Err(map_cap_dir_error(err));
        }

        Ok(canonical)
    }

    /// Reads an existing handoff summary (`handoffs/<worker_id>/<handoff_id>.md`) via
    /// capability handles (`open_dir_nofollow` + `FollowSymlinks::No` + regular non-link check).
    pub fn read_handoff_summary_no_link(
        &self,
        worker_id: &str,
        handoff_id: &str,
        max_bytes: usize,
    ) -> Result<Option<String>, DomainError> {
        Self::canonical_handoff_rel_path(worker_id, handoff_id)?;

        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(None);
        };
        let Some(handoffs_handle) = open_child_dir_no_link(&root_handle, "handoffs")? else {
            return Ok(None);
        };
        let Some(worker_handle) = open_child_dir_no_link(&handoffs_handle, worker_id)? else {
            return Ok(None);
        };

        let file_name = format!("{handoff_id}.md");
        let mut opts = CapOpenOptions::new();
        opts.read(true).follow(FollowSymlinks::No);
        let file = match worker_handle.open_with(&file_name, &opts) {
            Ok(f) => f.into_std(),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(map_cap_dir_error(err)),
        };

        ensure_opened_file_non_link(&file)?;
        let mut buf = Vec::new();
        let limit = u64::try_from(max_bytes.saturating_add(1)).unwrap_or(u64::MAX);
        file.take(limit)
            .read_to_end(&mut buf)
            .map_err(map_cap_dir_error)?;
        if buf.len() > max_bytes {
            return Err(DomainError::validation(format!(
                "Persisted handoff summary exceeds maximum size of {max_bytes} bytes."
            )));
        }
        let text = String::from_utf8(buf).map_err(|_| {
            DomainError::validation("Persisted handoff summary is not valid UTF-8.")
        })?;
        Ok(Some(text))
    }

    /// Best-effort capability-handle-bound removal of a newly written handoff summary file
    /// when its companion SQLite Phase 1 registration transaction rolls back (`ADR-005`).
    pub fn delete_handoff_summary_no_link(
        &self,
        worker_id: &str,
        handoff_id: &str,
    ) -> Result<(), DomainError> {
        Self::canonical_handoff_rel_path(worker_id, handoff_id)?;
        let Some(root_handle) = open_root_dir_handle(&self.root)? else {
            return Ok(());
        };
        let Some(handoffs_handle) = open_child_dir_no_link(&root_handle, "handoffs")? else {
            return Ok(());
        };
        let Some(worker_handle) = open_child_dir_no_link(&handoffs_handle, worker_id)? else {
            return Ok(());
        };
        let file_name = format!("{handoff_id}.md");
        match worker_handle.remove_file(&file_name) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(map_cap_dir_error(err)),
        }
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

/// Opens `dir` as a capability handle while refusing to follow a symlink or Windows reparse point
/// on the final path component (`open_dir_nofollow`, `REQ-086 R6`).
pub(crate) fn open_dir_no_link_handle(dir: &Path) -> Result<Option<Dir>, DomainError> {
    if let Some(file_name) = dir.file_name() {
        let name_str = file_name.to_str().ok_or_else(|| {
            DomainError::validation("Directory path must end with a valid UTF-8 segment.")
        })?;
        let parent = match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let Some(parent_handle) = open_root_dir_handle(parent)? else {
            return Ok(None);
        };
        return open_child_dir_no_link(&parent_handle, name_str);
    }

    let canon = match std::fs::canonicalize(dir) {
        Ok(p) => p,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_cap_dir_error(err)),
    };
    if let Some(file_name) = canon.file_name() {
        let name_str = file_name.to_str().ok_or_else(|| {
            DomainError::validation("Directory path must end with a valid UTF-8 segment.")
        })?;
        let parent = match canon.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let Some(parent_handle) = open_root_dir_handle(parent)? else {
            return Ok(None);
        };
        return open_child_dir_no_link(&parent_handle, name_str);
    }
    open_root_dir_handle(&canon)
}

/// Opens `dir` on Unix as a readable, non-`O_PATH`, no-follow, non-blocking directory descriptor
/// (`O_CLOEXEC | O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_DIRECTORY`) relative to a pinned parent
/// directory handle so the kernel rejects non-directories (including FIFOs/devices) at `open`
/// time without blocking while `fstat`/`fchmod` operate on that exact descriptor without `EBADF`
/// on Linux (`REQ-087 R1`, `REQ-088 R1`).
#[cfg(unix)]
fn open_dir_file_no_link_for_chmod(dir: &Path) -> Result<Option<std::fs::File>, DomainError> {
    use cap_fs_ext::OpenOptionsSyncExt;
    use cap_std::fs::OpenOptionsExt as CapUnixOpenOptionsExt;

    let open_child = |parent: &Path, name: &str| -> Result<Option<std::fs::File>, DomainError> {
        let Some(parent_handle) = open_root_dir_handle(parent)? else {
            return Ok(None);
        };
        let mut cap_opts = CapOpenOptions::new();
        cap_opts
            .read(true)
            .follow(FollowSymlinks::No)
            .nonblock(true)
            .custom_flags(libc::O_DIRECTORY);
        match parent_handle.open_with(name, &cap_opts) {
            Ok(f) => Ok(Some(f.into_std())),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(map_cap_dir_error(err)),
        }
    };

    if let Some(file_name) = dir.file_name() {
        let name_str = file_name.to_str().ok_or_else(|| {
            DomainError::validation("Directory path must end with a valid UTF-8 segment.")
        })?;
        let parent = match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        return open_child(parent, name_str);
    }

    let canon = match std::fs::canonicalize(dir) {
        Ok(p) => p,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_cap_dir_error(err)),
    };
    if let Some(file_name) = canon.file_name() {
        let name_str = file_name.to_str().ok_or_else(|| {
            DomainError::validation("Directory path must end with a valid UTF-8 segment.")
        })?;
        let parent = match canon.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        return open_child(parent, name_str);
    }

    Err(DomainError::new(
        ErrorCode::ErrPathTraversal,
        "Refused to change owner-only permissions on filesystem root directory.",
    ))
}

#[cfg(test)]
type PathHookEntry = (PathBuf, Box<dyn FnOnce(&Path)>);

#[cfg(test)]
thread_local! {
    static BEFORE_DIR_OPEN_HOOK: std::cell::RefCell<Option<PathHookEntry>> =
        std::cell::RefCell::new(None);
    static BEFORE_FILE_OPEN_HOOK: std::cell::RefCell<Option<PathHookEntry>> =
        std::cell::RefCell::new(None);
    static BEFORE_LOCK_OPEN_HOOK: std::cell::RefCell<Option<PathHookEntry>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
fn run_matching_hook(
    cell: &'static std::thread::LocalKey<std::cell::RefCell<Option<PathHookEntry>>>,
    path: &Path,
) {
    let hook = cell.with(|slot| {
        let mut guard = slot.borrow_mut();
        if guard.as_ref().is_some_and(|(expected, _)| expected == path) {
            guard.take().map(|(_, f)| f)
        } else {
            None
        }
    });
    if let Some(f) = hook {
        f(path);
    }
}

#[cfg(test)]
fn run_before_dir_open_hook(path: &Path) {
    run_matching_hook(&BEFORE_DIR_OPEN_HOOK, path);
}

#[cfg(test)]
fn run_before_file_open_hook(path: &Path) {
    run_matching_hook(&BEFORE_FILE_OPEN_HOOK, path);
}

#[cfg(test)]
fn run_before_lock_open_hook(path: &Path) {
    run_matching_hook(&BEFORE_LOCK_OPEN_HOOK, path);
}

#[cfg(test)]
pub(crate) struct LockHookGuard;

#[cfg(test)]
impl Drop for LockHookGuard {
    fn drop(&mut self) {
        BEFORE_LOCK_OPEN_HOOK.with(|slot| {
            let _ = slot.borrow_mut().take();
        });
    }
}

#[cfg(test)]
pub(crate) fn set_before_lock_open_hook(
    expected_path: PathBuf,
    hook: impl FnOnce(&Path) + 'static,
) -> LockHookGuard {
    BEFORE_LOCK_OPEN_HOOK.with(|slot| {
        *slot.borrow_mut() = Some((expected_path, Box::new(hook)));
    });
    LockHookGuard
}

/// Candidate orphaned upload files and scan failures observed while inspecting `files/` during
/// boot recovery or post-boot background rescan (`REQ-028 R1`).
#[derive(Debug, Default)]
pub(crate) struct OrphanScanCandidates {
    /// Regular non-symlink files discovered on disk as `(room_id, filename)`.
    pub(crate) files: Vec<(String, String)>,
    /// `true` when `files/` itself could not be opened or enumerated (requires full rescan).
    pub(crate) rescan_all_rooms: bool,
    /// Specific `room_id`s whose directory could not be opened, enumerated, or stat'd.
    pub(crate) failed_room_scans: Vec<String>,
}

/// Outcome of deleting verified orphaned upload files relative to an open root handle (`REQ-028 R1`).
#[derive(Debug, Default)]
pub(crate) struct OrphanRemovalOutcome {
    /// Number of orphaned files successfully unlinked in this pass.
    pub(crate) removed: usize,
    /// Files that could not be unlinked due to non-`NotFound` OS errors and must be retried.
    pub(crate) failed_files: Vec<(String, String)>,
}

/// Scans `files/` (or a targeted subset of `room_id`s) strictly through capability handles
/// (`open_child_dir_no_link`) to collect regular non-symlink candidate files while preserving
/// every non-`NotFound` directory open, enumeration, or stat error for retry (`REQ-028 R1`).
pub(crate) fn collect_boot_orphan_candidates_from_root(
    root_handle: &Dir,
    target_rooms: Option<&std::collections::HashSet<String>>,
) -> OrphanScanCandidates {
    let mut out = OrphanScanCandidates::default();

    let files_dir = match open_child_dir_no_link(root_handle, "files") {
        Ok(Some(dir)) => dir,
        Ok(None) => return out,
        Err(err) => {
            tracing::error!(
                error = %err,
                "boot orphan sweep failed to open files directory; scheduling full rescan"
            );
            out.rescan_all_rooms = true;
            return out;
        }
    };

    let room_ids_to_scan: Vec<String> = if let Some(targets) = target_rooms {
        targets.iter().cloned().collect()
    } else {
        let entries = match files_dir.entries() {
            Ok(entries) => entries,
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "boot orphan sweep failed to enumerate files directory; scheduling full rescan"
                );
                out.rescan_all_rooms = true;
                return out;
            }
        };
        let mut ids = Vec::new();
        for entry_res in entries {
            match entry_res {
                Ok(entry) => {
                    if let Ok(room_id) = entry.file_name().into_string() {
                        ids.push(room_id);
                    }
                }
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        "boot orphan sweep encountered entry error in files directory; scheduling full rescan"
                    );
                    out.rescan_all_rooms = true;
                }
            }
        }
        ids
    };

    for room_id in room_ids_to_scan {
        if NexusDataDir::validate_single_segment(&room_id, "room_id").is_err() {
            continue;
        }
        let room_dir = match open_child_dir_no_link(&files_dir, &room_id) {
            Ok(Some(dir)) => dir,
            Ok(None) => continue,
            Err(err) => {
                tracing::error!(
                    room_id = %room_id,
                    error = %err,
                    "boot orphan sweep failed to open room files directory; scheduling room rescan"
                );
                out.failed_room_scans.push(room_id);
                continue;
            }
        };

        let file_entries = match room_dir.entries() {
            Ok(entries) => entries,
            Err(err) => {
                tracing::error!(
                    room_id = %room_id,
                    error = %err,
                    "boot orphan sweep failed to enumerate room files directory; scheduling room rescan"
                );
                out.failed_room_scans.push(room_id);
                continue;
            }
        };

        let mut room_scan_failed = false;
        for f_res in file_entries {
            let f_entry = match f_res {
                Ok(entry) => entry,
                Err(err) => {
                    tracing::error!(
                        room_id = %room_id,
                        error = %err,
                        "boot orphan sweep encountered entry error in room directory; scheduling room rescan"
                    );
                    room_scan_failed = true;
                    continue;
                }
            };
            let Ok(name) = f_entry.file_name().into_string() else {
                continue;
            };
            let meta = match room_dir.symlink_metadata(&name) {
                Ok(m) => m,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => {
                    tracing::error!(
                        room_id = %room_id,
                        filename = %name,
                        error = %err,
                        "boot orphan sweep failed to stat room file; scheduling room rescan"
                    );
                    room_scan_failed = true;
                    continue;
                }
            };
            if is_cap_link_or_reparse(&meta) || !meta.file_type().is_file() {
                continue;
            }
            out.files.push((room_id.clone(), name));
        }
        if room_scan_failed {
            out.failed_room_scans.push(room_id);
        }
    }

    out
}

/// Removes verified orphaned upload files relative to `root_handle` strictly via capability
/// handles (`open_child_dir_no_link`) and returns all non-`NotFound` failures for retry
/// (`REQ-028 R1`).
pub(crate) fn remove_boot_orphan_files_from_root(
    root_handle: &Dir,
    targets: &[(String, String)],
    #[cfg(test)] fail_remove_counter: &std::sync::atomic::AtomicU32,
) -> OrphanRemovalOutcome {
    let mut out = OrphanRemovalOutcome::default();
    if targets.is_empty() {
        return out;
    }

    let files_dir = match open_child_dir_no_link(root_handle, "files") {
        Ok(Some(dir)) => dir,
        Ok(None) => return out,
        Err(err) => {
            tracing::error!(
                error = %err,
                "boot orphan removal failed to open files directory; retaining targets for retry"
            );
            out.failed_files.extend(targets.iter().cloned());
            return out;
        }
    };

    let mut by_room: std::collections::HashMap<&str, Vec<&str>> = std::collections::HashMap::new();
    for (room_id, name) in targets {
        by_room
            .entry(room_id.as_str())
            .or_default()
            .push(name.as_str());
    }

    for (room_id, filenames) in by_room {
        let room_dir = match open_child_dir_no_link(&files_dir, room_id) {
            Ok(Some(dir)) => dir,
            Ok(None) => continue,
            Err(err) => {
                tracing::error!(
                    room_id = %room_id,
                    error = %err,
                    "boot orphan removal failed to open room directory; retaining files for retry"
                );
                for name in filenames {
                    out.failed_files.push((room_id.to_owned(), name.to_owned()));
                }
                continue;
            }
        };

        for name in filenames {
            let meta = match room_dir.symlink_metadata(name) {
                Ok(m) => m,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => {
                    tracing::error!(
                        room_id = %room_id,
                        filename = %name,
                        error = %err,
                        "boot orphan removal failed to stat file; retaining for retry"
                    );
                    out.failed_files.push((room_id.to_owned(), name.to_owned()));
                    continue;
                }
            };
            if is_cap_link_or_reparse(&meta) || !meta.file_type().is_file() {
                continue;
            }

            #[cfg(test)]
            {
                use std::sync::atomic::Ordering;
                let mut cur = fail_remove_counter.load(Ordering::Acquire);
                let mut injected = false;
                while cur > 0 {
                    match fail_remove_counter.compare_exchange_weak(
                        cur,
                        cur - 1,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            injected = true;
                            break;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                if injected {
                    tracing::error!(
                        room_id = %room_id,
                        filename = %name,
                        "injected boot orphan remove_file failure; retaining for retry"
                    );
                    out.failed_files.push((room_id.to_owned(), name.to_owned()));
                    continue;
                }
            }

            match room_dir.remove_file(name) {
                Ok(()) => {
                    out.removed += 1;
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => {
                    tracing::error!(
                        room_id = %room_id,
                        filename = %name,
                        error = %err,
                        "boot orphan removal failed to unlink file; retaining for retry"
                    );
                    out.failed_files.push((room_id.to_owned(), name.to_owned()));
                }
            }
        }
    }

    out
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
    #[cfg(windows)]
    {
        use cap_std::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        meta.file_type().is_symlink()
            || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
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

/// Persisted cluster worker token hash file (`.nexus/auth.json`, `ADR-002` §1, `REQ-006 R3`).
///
/// Intentionally stores ONLY `worker_token_hash` — Human token hashes live exclusively in
/// SQLite `humans.token_hash` (`#[serde(deny_unknown_fields)]` rejects accidental schema drift).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthJsonFile {
    /// Lowercase 64-char SHA-256 hex digest of the cluster-wide `dnx_w_` registration token.
    pub worker_token_hash: String,
}

impl AuthJsonFile {
    /// Loads and validates `.nexus/auth.json` without following symlinks, reparse points, or hard
    /// links, and enforces owner-only file permissions/ACL (`REQ-022 R4`).
    pub fn load(data_dir: &NexusDataDir) -> Result<Option<Self>, DomainError> {
        let path = data_dir.auth_json_path();
        let Some(bytes) = read_file_non_link_optional_checked(&path, true)? else {
            return Ok(None);
        };
        let parsed: Self = serde_json::from_slice(&bytes).map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to parse .nexus/auth.json (expected only worker_token_hash).",
            )
        })?;
        if !is_valid_sha256_hex(&parsed.worker_token_hash) {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                ".nexus/auth.json contains an invalid SHA-256 worker_token_hash.",
            ));
        }
        Ok(Some(parsed))
    }

    /// Atomically persists `.nexus/auth.json` with restrictive owner-only permissions (`0600` on
    /// Unix / owner-only protected DACL on Windows, `REQ-022 R4`).
    pub fn save(&self, data_dir: &NexusDataDir) -> Result<(), DomainError> {
        if !is_valid_sha256_hex(&self.worker_token_hash) {
            return Err(DomainError::validation(
                "worker_token_hash must be a 64-character lowercase SHA-256 hex digest.",
            ));
        }
        let mut bytes = serde_json::to_vec_pretty(self).map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to serialize .nexus/auth.json.",
            )
        })?;
        bytes.push(b'\n');
        write_file_atomic_safe(&data_dir.auth_json_path(), &bytes, true)
    }
}

/// Verifies that if `path` exists, it is a regular non-symlink, non-reparse-point file with a
/// single link count (`nlink == 1`) on both POSIX and Windows NTFS (`REQ-019 R2`, `REQ-020 R1`).
pub(crate) fn ensure_regular_non_link_file_path(path: &Path) -> Result<(), DomainError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match std::fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(DomainError::new(
                        ErrorCode::ErrPathTraversal,
                        "Refused to access symlink or non-regular file.",
                    ));
                }
                if meta.nlink() != 1 {
                    return Err(DomainError::new(
                        ErrorCode::ErrPathTraversal,
                        "Refused to access hard-linked file alias.",
                    ));
                }
                Ok(())
            }
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(map_cap_dir_error(err)),
        }
    }

    #[cfg(windows)]
    {
        use cap_fs_ext::MetadataExt as CapFsMetadataExt;
        use cap_std::fs::MetadataExt as CapWinMetadataExt;
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;

        let std_file = match std::fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_cap_dir_error(err)),
        };

        let cap_file = cap_std::fs::File::from_std(std_file);
        let meta = cap_file.metadata().map_err(map_cap_dir_error)?;
        let is_reparse = (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        if meta.file_type().is_symlink() || is_reparse || !meta.file_type().is_file() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Refused to access symlink, reparse point, or non-regular file.",
            ));
        }
        if meta.nlink() != 1 {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Refused to access Windows NTFS hard-linked file alias.",
            ));
        }
        Ok(())
    }
}

/// Reads an optional file atomically without following symlinks (`FollowSymlinks::No` via
/// `cap-primitives`) and rejects Windows reparse points and multi-hard-link aliases (`nlink != 1`).
pub(crate) fn read_file_non_link_optional(path: &Path) -> Result<Option<Vec<u8>>, DomainError> {
    read_file_non_link_optional_checked(path, false)
}

/// Reads an optional file atomically with non-link/reparse/hard-link checks and, when
/// `require_owner_only` is `true`, verifies owner-only permissions/ACL BEFORE returning secrets
/// (`REQ-022 R4`, `data_model.md` §3).
pub(crate) fn read_file_non_link_optional_checked(
    path: &Path,
    require_owner_only: bool,
) -> Result<Option<Vec<u8>>, DomainError> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DomainError::validation("Target file path must have a valid UTF-8 name."))?;
    NexusDataDir::validate_single_segment(file_name, "file_name")?;

    let Some(parent_handle) = open_root_dir_handle(parent)? else {
        return Ok(None);
    };
    ensure_dir_not_link(parent)?;
    ensure_regular_non_link_file_path(path)?;

    let mut cap_opts = CapOpenOptions::new();
    cap_opts.read(true).follow(FollowSymlinks::No);

    let cap_file = match parent_handle.open_with(file_name, &cap_opts) {
        Ok(f) => f,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(map_cap_dir_error(err)),
    };
    let mut file = cap_file.into_std();

    // Re-verify opened handle metadata (no path re-resolution) on both Unix and Windows.
    ensure_opened_file_non_link(&file)?;

    if require_owner_only {
        verify_owner_only_permissions(&file)?;
    }

    let mut buf = Vec::new();
    file.read_to_end(&mut buf).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to read local file contents.",
        )
    })?;
    Ok(Some(buf))
}

fn ensure_opened_file_non_link(file: &std::fs::File) -> Result<(), DomainError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata().map_err(map_cap_dir_error)?;
        if !meta.file_type().is_file() || meta.nlink() != 1 {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Opened file handle is not a single-link regular file.",
            ));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        use cap_fs_ext::MetadataExt as CapFsMetadataExt;
        use cap_std::fs::MetadataExt as CapWinMetadataExt;

        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        let cloned = file.try_clone().map_err(map_cap_dir_error)?;
        let cap_file = cap_std::fs::File::from_std(cloned);
        let meta = cap_file.metadata().map_err(map_cap_dir_error)?;
        let is_reparse = (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        if meta.file_type().is_symlink() || is_reparse || !meta.file_type().is_file() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Opened file handle is a reparse point or non-regular file.",
            ));
        }
        if meta.nlink() != 1 {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Opened file handle has multiple NTFS hard links.",
            ));
        }
        Ok(())
    }
}

/// Atomically writes `bytes` to `path` via a unique temp file (`create_new`), refusing
/// symlink/reparse/hard-link targets and guaranteeing creation-time owner-only permissions BEFORE
/// any secret byte is written (`0600` on Unix; verified owner-only private staging directory +
/// handle-bound `SetSecurityInfo`/`GetSecurityInfo` on Windows, `REQ-022 R4`, `REQ-023 R3`).
pub(crate) fn write_file_atomic_safe(
    path: &Path,
    bytes: &[u8],
    owner_only: bool,
) -> Result<(), DomainError> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DomainError::validation("Target file path must have a valid UTF-8 name."))?;
    NexusDataDir::validate_single_segment(file_name, "file_name")?;

    std::fs::create_dir_all(parent).map_err(map_cap_dir_error)?;
    ensure_dir_not_link(parent)?;
    ensure_regular_non_link_file_path(path)?;

    let tmp_name = format!(".{file_name}.{}.tmp", new_uuid_v7());

    enum StagedTemp {
        #[cfg(windows)]
        WindowsDir {
            parent_dir: Dir,
            staging_dir: Dir,
            name: String,
        },
        Path(PathBuf),
    }

    impl StagedTemp {
        fn remove_best_effort(&self) {
            match self {
                #[cfg(windows)]
                Self::WindowsDir {
                    staging_dir, name, ..
                } => {
                    let _ = staging_dir.remove_file(name);
                }
                Self::Path(tmp_path) => {
                    let _ = std::fs::remove_file(tmp_path);
                }
            }
        }
    }

    #[cfg(windows)]
    let (staged, mut tmp_file) = if owner_only {
        // Open verified parent directory handle, then open/create and verify
        // `<parent>/.nexus-private-staging` (`D:P(A;OICI;FA;;;<SID>)`) relative to it, and create
        // the temporary secret file directly relative to that verified staging directory handle
        // (`CreateFileAtW` / `NtCreateFile(RootDirectory = staging_handle)`) with zero path
        // re-resolution (`REQ-023 R3`, `REQ-024 R2`).
        let Some(parent_dir) = open_root_dir_handle(parent)? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Parent directory disappeared before staging secret file.",
            ));
        };
        let staging_dir = ensure_windows_private_staging_dir(&parent_dir)?;

        use cap_std::fs::OpenOptionsExt as CapWinOpenOptionsExt;
        // Request GENERIC_READ | GENERIC_WRITE | READ_CONTROL | WRITE_DAC | WRITE_OWNER on the
        // single handle used for creation-time ACL verification, SetSecurityInfo, GetSecurityInfo,
        // and secret I/O (WRITE_OWNER normalizes elevated `TokenOwner` to `TokenUser`).
        const GENERIC_READ: u32 = 0x8000_0000;
        const GENERIC_WRITE: u32 = 0x4000_0000;
        const READ_CONTROL: u32 = 0x0002_0000;
        const WRITE_DAC: u32 = 0x0004_0000;
        const WRITE_OWNER: u32 = 0x0008_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

        let mut cap_opts = CapOpenOptions::new();
        cap_opts
            .read(true)
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No)
            .access_mode(GENERIC_READ | GENERIC_WRITE | READ_CONTROL | WRITE_DAC | WRITE_OWNER)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        let mut file = staging_dir
            .open_with(&tmp_name, &cap_opts)
            .map_err(map_cap_dir_error)?
            .into_std();

        if let Err(err) = (|| -> Result<(), DomainError> {
            ensure_opened_file_non_link(&file)?;
            // Verify BEFORE calling `SetSecurityInfo` that the newly created file ALREADY
            // inherited strictly owner-only DACL at kernel object creation time (`REQ-024 R2`).
            verify_windows_owner_only_handle(&file, false)?;
            // Lock Protected DACL (`D:P(A;;FA;;;<SID>)`) on the same handle so protection is
            // preserved after atomic rename out of staging into `parent`.
            apply_and_verify_windows_owner_only_handle(&mut file)?;
            Ok(())
        })() {
            drop(file);
            let _ = staging_dir.remove_file(&tmp_name);
            return Err(err);
        }
        (
            StagedTemp::WindowsDir {
                parent_dir,
                staging_dir,
                name: tmp_name,
            },
            file,
        )
    } else {
        let tmp_path = parent.join(&tmp_name);
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        let file = opts.open(&tmp_path).map_err(map_cap_dir_error)?;
        (StagedTemp::Path(tmp_path), file)
    };

    #[cfg(not(windows))]
    let (staged, mut tmp_file) = {
        let tmp_path = parent.join(&tmp_name);
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(if owner_only { 0o600 } else { 0o644 });
        }
        let file = opts.open(&tmp_path).map_err(map_cap_dir_error)?;
        if owner_only {
            if let Err(err) = verify_owner_only_permissions(&file) {
                drop(file);
                let _ = std::fs::remove_file(&tmp_path);
                return Err(err);
            }
        }
        (StagedTemp::Path(tmp_path), file)
    };

    let write_res = (|| -> std::io::Result<()> {
        tmp_file.write_all(bytes)?;
        tmp_file.sync_all()?;
        Ok(())
    })();
    drop(tmp_file);

    if let Err(err) = write_res {
        staged.remove_best_effort();
        return Err(
            if err.raw_os_error() == Some(28) || err.raw_os_error() == Some(112) {
                DomainError::new(
                    ErrorCode::ErrInsufficientStorage,
                    "Local disk space exhausted while writing file.",
                )
            } else {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to write temporary file safely.",
                )
            },
        );
    }

    // Re-check destination right before atomic rename so a symlink cannot slip in.
    if let Err(err) = ensure_regular_non_link_file_path(path) {
        staged.remove_best_effort();
        return Err(err);
    }

    let publish_res = match &staged {
        #[cfg(windows)]
        StagedTemp::WindowsDir {
            parent_dir,
            staging_dir,
            name,
        } => staging_dir.rename(name, parent_dir, file_name),
        StagedTemp::Path(tmp_path) => std::fs::rename(tmp_path, path),
    };
    if let Err(err) = publish_res {
        staged.remove_best_effort();
        return Err(map_cap_dir_error(err));
    }

    if owner_only {
        // Re-open the published file atomically (`FollowSymlinks::No`) and verify owner-only ACL
        // directly on the opened handle (`REQ-023 R3`, `REQ-024 R2`).
        let mut cap_opts = CapOpenOptions::new();
        cap_opts.read(true).follow(FollowSymlinks::No);
        let opened = match &staged {
            #[cfg(windows)]
            StagedTemp::WindowsDir { parent_dir, .. } => parent_dir
                .open_with(file_name, &cap_opts)
                .map_err(map_cap_dir_error)?
                .into_std(),
            StagedTemp::Path(_) => {
                let Some(parent_handle) = open_root_dir_handle(parent)? else {
                    return Err(DomainError::new(
                        ErrorCode::ErrInternal,
                        "Parent directory disappeared immediately after atomic secret publish.",
                    ));
                };
                parent_handle
                    .open_with(file_name, &cap_opts)
                    .map_err(map_cap_dir_error)?
                    .into_std()
            }
        };
        ensure_opened_file_non_link(&opened)?;
        verify_owner_only_permissions(&opened)?;
    }

    Ok(())
}

/// Ensures `dir` exists as a real non-link directory with owner-only OS permissions
/// (`0700` on Unix, protected owner-only inheriting DACL `D:P(A;OICI;FA;;;<SID>)` on Windows)
/// so Tier 2 separate-OS-user workers receive `EACCES` / `ERROR_ACCESS_DENIED` when attempting
/// direct filesystem reads under `.nexus/` (`NFR-005`, `REQ-003 R7`, `REQ-086 R6`).
pub fn ensure_owner_only_dir(dir: &Path) -> Result<(), DomainError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
        if !dir.exists() {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            match builder.create(dir) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(map_cap_dir_error(err)),
            }
        }
        #[cfg(test)]
        run_before_dir_open_hook(dir);

        // Open the target directory with `O_CLOEXEC | O_RDONLY | O_NOFOLLOW | O_NONBLOCK |
        // O_DIRECTORY` (non-`O_PATH` so Linux `fchmod` never fails with `EBADF`, and kernel-enforced
        // directory type so FIFOs/devices fail immediately without blocking), then verify `is_dir()`
        // and apply/verify `0700` directly on that single file descriptor (`REQ-087 R1`, `REQ-088 R1`).
        let Some(dir_fd) = open_dir_file_no_link_for_chmod(dir)? else {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Hub data directory disappeared before owner-only permissions could be applied.",
            ));
        };
        let pre_meta = dir_fd.metadata().map_err(map_cap_dir_error)?;
        if !pre_meta.file_type().is_dir() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Hub data directory handle is not a directory.",
            ));
        }
        dir_fd
            .set_permissions(std::fs::Permissions::from_mode(0o700))
            .map_err(map_cap_dir_error)?;
        let post_meta = dir_fd.metadata().map_err(map_cap_dir_error)?;
        if (post_meta.mode() & 0o077) != 0 {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to enforce owner-only POSIX permissions (0700) on hub directory.",
            ));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as StdWinOpenOptionsExt;

        const FILE_LIST_DIRECTORY: u32 = 0x0001;
        const FILE_ADD_FILE: u32 = 0x0002;
        const FILE_TRAVERSE: u32 = 0x0020;
        const FILE_DELETE_CHILD: u32 = 0x0040;
        const READ_CONTROL: u32 = 0x0002_0000;
        const WRITE_DAC: u32 = 0x0004_0000;
        const WRITE_OWNER: u32 = 0x0008_0000;
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

        if !dir.exists() {
            std::fs::create_dir_all(dir).map_err(map_cap_dir_error)?;
        }
        #[cfg(test)]
        run_before_dir_open_hook(dir);

        let mut access = FILE_LIST_DIRECTORY
            | FILE_ADD_FILE
            | FILE_TRAVERSE
            | FILE_DELETE_CHILD
            | READ_CONTROL
            | WRITE_DAC
            | SYNCHRONIZE;
        if is_windows_elevated_admin_token() {
            access |= WRITE_OWNER;
        }
        let mut dir_file = std::fs::OpenOptions::new()
            .access_mode(access)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(dir)
            .map_err(map_cap_dir_error)?;

        apply_and_verify_windows_owner_only_dir_handle(&mut dir_file)
    }
}

/// Restricts an existing regular non-link file (e.g., `nexus.db`, `-wal`, `-shm`, `.nexus.lock`)
/// to owner-only OS permissions (`0600` on Unix via `fchmod`, protected owner-only DACL on Windows)
/// strictly on a single no-follow handle opened relative to a pinned parent directory (`NFR-005`,
/// `REQ-003 R7`, `REQ-086 R6`). Missing (`NotFound`) paths are ignored.
pub fn restrict_owner_only_file(path: &Path) -> Result<(), DomainError> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DomainError::validation("Target file path must have a valid UTF-8 name."))?;
    NexusDataDir::validate_single_segment(file_name, "file_name")?;

    let Some(parent_handle) = open_dir_no_link_handle(parent)? else {
        return Ok(());
    };
    #[cfg(test)]
    run_before_file_open_hook(path);

    #[cfg(unix)]
    {
        use cap_fs_ext::OpenOptionsSyncExt;
        use std::os::unix::fs::PermissionsExt;
        let mut cap_opts = CapOpenOptions::new();
        cap_opts
            .read(true)
            .follow(FollowSymlinks::No)
            .nonblock(true);
        let cap_file = match parent_handle.open_with(file_name, &cap_opts) {
            Ok(f) => f,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_cap_dir_error(err)),
        };
        let file = cap_file.into_std();
        ensure_opened_file_non_link(&file)?;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(map_cap_dir_error)?;
        verify_owner_only_permissions(&file)
    }

    #[cfg(windows)]
    {
        use cap_std::fs::OpenOptionsExt as CapWinOpenOptionsExt;

        const READ_CONTROL: u32 = 0x0002_0000;
        const WRITE_DAC: u32 = 0x0004_0000;
        const WRITE_OWNER: u32 = 0x0008_0000;
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

        let mut access = READ_CONTROL | WRITE_DAC | SYNCHRONIZE;
        if is_windows_elevated_admin_token() {
            access |= WRITE_OWNER;
        }
        let mut cap_opts = CapOpenOptions::new();
        cap_opts
            .read(true)
            .follow(FollowSymlinks::No)
            .access_mode(access)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        let mut file = match parent_handle.open_with(file_name, &cap_opts) {
            Ok(f) => f.into_std(),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(map_cap_dir_error(err)),
        };
        ensure_opened_file_non_link(&file)?;
        apply_and_verify_windows_owner_only_handle(&mut file)
    }
}

/// Opens `<canonical_root>/.nexus.lock` relative to a pinned no-follow handle on `canonical_root`
/// without following symlinks or Windows reparse points (`O_NOFOLLOW` / `FollowSymlinks::No`),
/// verifies regular single-link metadata (`nlink == 1`) on that opened handle, and applies `0600`
/// on Unix before returning the handle for `fs4::FileExt::try_lock` (`REQ-086 R6`).
pub(crate) fn open_owner_lock_file_no_link(
    canonical_root: &Path,
) -> Result<std::fs::File, DomainError> {
    let Some(root_handle) = open_dir_no_link_handle(canonical_root)? else {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Hub data directory disappeared before owner lock could be acquired.",
        ));
    };
    #[cfg(test)]
    run_before_lock_open_hook(&canonical_root.join(".nexus.lock"));

    let mut cap_opts = CapOpenOptions::new();
    cap_opts
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .follow(FollowSymlinks::No);

    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt as CapUnixOpenOptionsExt;
        cap_opts.mode(0o600);
    }

    #[cfg(windows)]
    {
        use cap_std::fs::OpenOptionsExt as CapWinOpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        cap_opts.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }

    let file = root_handle
        .open_with(".nexus.lock", &cap_opts)
        .map_err(map_cap_dir_error)?
        .into_std();
    ensure_opened_file_non_link(&file)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(map_cap_dir_error)?;
        verify_owner_only_permissions(&file)?;
    }

    Ok(file)
}

/// Creates an empty owner-only (`0600`) regular file if `path` does not exist yet, without
/// following links. SQLite creates its WAL and shared-memory sidecars with the database file's
/// mode, so pre-creating the database lets them start owner-only without a later descriptor
/// open that would drop SQLite's per-process POSIX locks (`NFR-005`).
#[cfg(unix)]
pub fn create_owner_only_file_if_missing(path: &Path) -> Result<(), DomainError> {
    use cap_std::fs::OpenOptionsExt as CapUnixOpenOptionsExt;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DomainError::validation("Target file path must have a valid UTF-8 name."))?;
    NexusDataDir::validate_single_segment(file_name, "file_name")?;
    let Some(parent_handle) = open_dir_no_link_handle(parent)? else {
        return Ok(());
    };
    let mut cap_opts = CapOpenOptions::new();
    cap_opts
        .write(true)
        .create_new(true)
        .follow(FollowSymlinks::No);
    cap_opts.mode(0o600);
    match parent_handle.open_with(file_name, &cap_opts) {
        Ok(file) => {
            use std::os::unix::fs::PermissionsExt;
            let file = file.into_std();
            ensure_opened_file_non_link(&file)?;
            // The umask may also clear owner bits; nothing holds a lock on the new file yet.
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(map_cap_dir_error)?;
            verify_owner_only_permissions(&file)
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(map_cap_dir_error(err)),
    }
}

/// Verifies that an existing file or directory enforces owner-only OS permissions
/// (`0700`/`0600` on Unix, protected owner-only DACL on Windows) (`NFR-005`).
pub fn verify_owner_only_path(path: &Path) -> Result<(), DomainError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(path).map_err(map_cap_dir_error)?;
        if meta.file_type().is_symlink() {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Path must not be a symbolic link.",
            ));
        }
        if (meta.mode() & 0o077) != 0 {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                format!(
                    "Path '{}' is accessible to group/other (mode {:o}).",
                    path.display(),
                    meta.mode() & 0o777
                ),
            ));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as StdWinOpenOptionsExt;

        const READ_CONTROL: u32 = 0x0002_0000;
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

        let handle = std::fs::OpenOptions::new()
            .access_mode(READ_CONTROL | SYNCHRONIZE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(map_cap_dir_error)?;
        verify_windows_owner_only_handle(&handle, true)
    }
}

/// Verifies owner-only permissions directly on an already-opened file handle (`REQ-022 R4`, `REQ-023 R3`).
fn verify_owner_only_permissions(file: &std::fs::File) -> Result<(), DomainError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata().map_err(map_cap_dir_error)?;
        if (meta.mode() & 0o077) != 0 {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Refused to load secret file: POSIX permissions must be owner-only (0600).",
            ));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        verify_windows_owner_only_handle(file, true)
    }
}

#[cfg(windows)]
fn system32_exe(name: &str) -> PathBuf {
    let sys_root = std::env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into());
    PathBuf::from(sys_root).join("System32").join(name)
}

#[cfg(windows)]
fn current_windows_user_sid() -> Result<&'static str, DomainError> {
    use std::sync::OnceLock;
    static USER_SID: OnceLock<Result<String, String>> = OnceLock::new();
    let cached = USER_SID.get_or_init(|| {
        let output = std::process::Command::new(system32_exe("whoami.exe"))
            .args(["/user", "/fo", "csv", "/nh"])
            .output()
            .map_err(|e| format!("failed to invoke whoami.exe: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "whoami.exe exited with status {:?}",
                output.status.code()
            ));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let line = stdout
            .lines()
            .find(|l| !l.trim().is_empty())
            .ok_or_else(|| "whoami.exe returned empty output".to_owned())?;
        // CSV format: `"DOMAIN\\User","S-1-5-21-..."`
        let sid = line
            .rsplit(',')
            .next()
            .map(|s| s.trim().trim_matches('"').to_owned())
            .ok_or_else(|| "unable to parse SID column from whoami output".to_owned())?;
        if !sid.starts_with("S-1-") {
            return Err(format!("unexpected Windows SID format: '{sid}'"));
        }
        Ok(sid)
    });

    match cached {
        Ok(sid) => Ok(sid.as_str()),
        Err(reason) => Err(DomainError::new(
            ErrorCode::ErrInternal,
            format!("Unable to resolve current Windows owner SID for secret ACL: {reason}"),
        )),
    }
}

/// Locale-independent check for whether the current Windows process runs with an elevated
/// administrator token whose kernel default `TokenOwner` for newly created objects is
/// `BUILTIN\Administrators` (`S-1-5-32-544`) rather than `TokenUser` (`S-1-5-21-...`).
///
/// Inspects only invariant SID strings (`S-1-5-32-544` + High/System Mandatory Level
/// `S-1-16-12288` / `S-1-16-16384`) so non-English Windows locales behave identically.
#[cfg(windows)]
fn is_windows_elevated_admin_token() -> bool {
    use std::sync::OnceLock;
    static IS_ELEVATED: OnceLock<bool> = OnceLock::new();
    *IS_ELEVATED.get_or_init(|| {
        let Ok(output) = std::process::Command::new(system32_exe("whoami.exe"))
            .args(["/groups", "/fo", "csv", "/nh"])
            .output()
        else {
            return false;
        };
        if !output.status.success() {
            return false;
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let has_admin_group = stdout.contains("\"S-1-5-32-544\"");
        let has_high_or_system_il =
            stdout.contains("\"S-1-16-12288\"") || stdout.contains("\"S-1-16-16384\"");
        has_admin_group && has_high_or_system_il
    })
}

/// Ensures `<parent>/.nexus-private-staging` exists relative to the verified `parent_dir` handle
/// as a non-link directory with a handle-verified protected owner-only inheriting DACL
/// (`D:P(A;OICI;FA;;;<SID>)`) and returns that exact verified `Dir` handle for handle-relative
/// secret temp file creation (`REQ-023 R3`, `REQ-024 R2`).
#[cfg(windows)]
fn ensure_windows_private_staging_dir(parent_dir: &Dir) -> Result<Dir, DomainError> {
    use cap_std::fs::OpenOptionsExt as CapWinOpenOptionsExt;

    const STAGING_DIR_NAME: &str = ".nexus-private-staging";
    const FILE_LIST_DIRECTORY: u32 = 0x0001;
    const FILE_ADD_FILE: u32 = 0x0002;
    const FILE_TRAVERSE: u32 = 0x0020;
    const FILE_DELETE_CHILD: u32 = 0x0040;
    const READ_CONTROL: u32 = 0x0002_0000;
    const WRITE_DAC: u32 = 0x0004_0000;
    const WRITE_OWNER: u32 = 0x0008_0000;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

    match parent_dir.create_dir(STAGING_DIR_NAME) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
        Err(err) => return Err(map_cap_dir_error(err)),
    }

    let mut dir_opts = CapOpenOptions::new();
    dir_opts
        .read(true)
        .follow(FollowSymlinks::No)
        .access_mode(
            FILE_LIST_DIRECTORY
                | FILE_ADD_FILE
                | FILE_TRAVERSE
                | FILE_DELETE_CHILD
                | READ_CONTROL
                | WRITE_DAC
                | WRITE_OWNER
                | SYNCHRONIZE,
        )
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    let mut dir_file = parent_dir
        .open_with(STAGING_DIR_NAME, &dir_opts)
        .map_err(map_cap_dir_error)?
        .into_std();

    apply_and_verify_windows_owner_only_dir_handle(&mut dir_file)?;
    Ok(Dir::from_std_file(dir_file))
}

/// Applies and immediately verifies a protected owner-only inheriting DACL
/// (`D:P(A;OICI;FA;;;<SID>)`) directly on an open Windows directory handle.
#[cfg(windows)]
fn apply_and_verify_windows_owner_only_dir_handle(
    dir_file: &mut std::fs::File,
) -> Result<(), DomainError> {
    use windows_permissions::constants::{SeObjectType, SecurityInformation};
    use windows_permissions::{LocalBox, SecurityDescriptor, Sid, wrappers};

    // Verify opened directory handle is a real non-link directory (not a junction/reparse point).
    {
        use cap_std::fs::MetadataExt as CapWinMetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        let cloned = dir_file.try_clone().map_err(map_cap_dir_error)?;
        let meta = cap_std::fs::File::from_std(cloned)
            .metadata()
            .map_err(map_cap_dir_error)?;
        if meta.file_type().is_symlink()
            || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
            || !meta.file_type().is_dir()
        {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Private hub directory handle is a symlink, reparse point, or non-directory.",
            ));
        }
    }

    let sid_str = current_windows_user_sid()?;
    let expected_sid: LocalBox<Sid> = sid_str.parse().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse current Windows owner SID into binary Sid.",
        )
    })?;

    // Before touching Owner/DACL on an existing directory, refuse directories owned by
    // any unrelated principal (only allow `TokenUser`, or `BUILTIN\Administrators` when running
    // elevated where Windows assigns `TokenOwner = S-1-5-32-544` at creation time).
    let pre_sd = wrappers::GetSecurityInfo(
        &*dir_file,
        SeObjectType::SE_FILE_OBJECT,
        SecurityInformation::Owner,
    )
    .map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "GetSecurityInfo failed while inspecting private hub directory owner.",
        )
    })?;
    let pre_owner = pre_sd.owner().ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Private hub directory security descriptor does not contain an Owner SID.",
        )
    })?;
    let elevated_admin_owner = is_windows_elevated_admin_token()
        && "S-1-5-32-544"
            .parse::<LocalBox<Sid>>()
            .is_ok_and(|admin_sid| pre_owner == admin_sid.as_ref());
    if pre_owner != expected_sid.as_ref() && !elevated_admin_owner {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Refused private hub directory whose Owner SID does not match the current process owner.",
        ));
    }

    let sddl_str = format!("D:P(A;OICI;FA;;;{sid_str})");
    let sd: LocalBox<SecurityDescriptor> = sddl_str.parse().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to build owner-only SDDL for private hub directory.",
        )
    })?;
    let dacl = sd.dacl().ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Parsed owner-only directory SDDL did not produce a DACL.",
        )
    })?;

    let mut sec_info = SecurityInformation::Dacl | SecurityInformation::ProtectedDacl;
    let owner_arg = if pre_owner != expected_sid.as_ref() {
        sec_info |= SecurityInformation::Owner;
        Some(expected_sid.as_ref())
    } else {
        None
    };

    wrappers::SetSecurityInfo(
        dir_file,
        SeObjectType::SE_FILE_OBJECT,
        sec_info,
        owner_arg,
        None,
        Some(dacl),
        None,
    )
    .map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "SetSecurityInfo failed while restricting private hub directory DACL.",
        )
    })?;

    verify_windows_owner_only_handle(dir_file, true)
}

/// Applies and immediately verifies a protected owner-only DACL (`D:P(A;;FA;;;<SID>)`) and
/// explicit `TokenUser` Owner SID directly on the open file handle (`SetSecurityInfo` +
/// `GetSecurityInfo`, `REQ-023 R3`).
#[cfg(windows)]
fn apply_and_verify_windows_owner_only_handle(file: &mut std::fs::File) -> Result<(), DomainError> {
    use windows_permissions::constants::{SeObjectType, SecurityInformation};
    use windows_permissions::{LocalBox, SecurityDescriptor, Sid, wrappers};

    let sid_str = current_windows_user_sid()?;
    let expected_sid: LocalBox<Sid> = sid_str.parse().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse current Windows owner SID into binary Sid.",
        )
    })?;
    let sddl_str = format!("D:P(A;;FA;;;{sid_str})");
    let sd: LocalBox<SecurityDescriptor> = sddl_str.parse().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to build owner-only file SDDL.",
        )
    })?;
    let dacl = sd.dacl().ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Parsed owner-only file SDDL did not produce a DACL.",
        )
    })?;

    let mut sec_info = SecurityInformation::Dacl | SecurityInformation::ProtectedDacl;
    let owner_arg = if is_windows_elevated_admin_token() {
        sec_info |= SecurityInformation::Owner;
        Some(expected_sid.as_ref())
    } else {
        None
    };

    wrappers::SetSecurityInfo(
        file,
        SeObjectType::SE_FILE_OBJECT,
        sec_info,
        owner_arg,
        None,
        Some(dacl),
        None,
    )
    .map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "SetSecurityInfo failed while applying protected owner-only DACL to open file handle.",
        )
    })?;

    verify_windows_owner_only_handle(file, true)
}

/// Inspects Owner SID and DACL directly on an open Windows file/directory handle via Win32
/// `GetSecurityInfo` (`SE_FILE_OBJECT`, `Owner | Dacl`) without any path re-resolution and
/// validates principals via binary `Sid` equality (`EqualSid`, `REQ-023 R3`, `REQ-024 R2/R3`).
#[cfg(windows)]
fn verify_windows_owner_only_handle(
    file: &std::fs::File,
    require_protected_dacl: bool,
) -> Result<(), DomainError> {
    use windows_permissions::constants::{SeObjectType, SecurityInformation};
    use windows_permissions::{LocalBox, Sid, wrappers};

    let expected_sid: LocalBox<Sid> = current_windows_user_sid()?.parse().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse current Windows owner SID into binary Sid.",
        )
    })?;
    let sec_info = SecurityInformation::Owner | SecurityInformation::Dacl;
    let sd =
        wrappers::GetSecurityInfo(file, SeObjectType::SE_FILE_OBJECT, sec_info).map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "GetSecurityInfo failed while inspecting open secret file handle ACL.",
            )
        })?;
    if require_protected_dacl {
        validate_owner_only_security_descriptor(&sd, &expected_sid, true)
    } else {
        validate_owner_only_security_descriptor_inner(
            &sd,
            &expected_sid,
            false,
            is_windows_elevated_admin_token(),
        )
    }
}

/// Validates a Windows `SecurityDescriptor` using binary `Sid` equality (`EqualSid`) on both
/// `sd.owner()` and every DACL ACE (`Ace::sid()`), so well-known SDDL aliases (`SY` == `S-1-5-18`,
/// `LS` == `S-1-5-19`, `NS` == `S-1-5-20`, etc.) normalize identically to their numeric SIDs
/// (`REQ-024 R3`). When `require_protected_dacl` is `true`, also enforces `SE_DACL_PROTECTED`
/// (`D:P...`) so broader parent ACLs cannot inherit onto the object.
#[cfg(windows)]
pub(crate) fn validate_owner_only_security_descriptor(
    sd: &windows_permissions::SecurityDescriptor,
    expected_owner_sid: &windows_permissions::Sid,
    require_protected_dacl: bool,
) -> Result<(), DomainError> {
    validate_owner_only_security_descriptor_inner(
        sd,
        expected_owner_sid,
        require_protected_dacl,
        false,
    )
}

#[cfg(windows)]
fn validate_owner_only_security_descriptor_inner(
    sd: &windows_permissions::SecurityDescriptor,
    expected_owner_sid: &windows_permissions::Sid,
    require_protected_dacl: bool,
    allow_elevated_birth_owner: bool,
) -> Result<(), DomainError> {
    use windows_permissions::constants::{AceType, SecurityInformation};
    use windows_permissions::{LocalBox, Sid, wrappers};

    let owner_sid = sd.owner().ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Secret file security descriptor does not contain an Owner SID.",
        )
    })?;
    let birth_admin_owner_ok = allow_elevated_birth_owner
        && "S-1-5-32-544"
            .parse::<LocalBox<Sid>>()
            .is_ok_and(|admin_sid| owner_sid == admin_sid.as_ref());
    if owner_sid != expected_owner_sid && !birth_admin_owner_ok {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Refused secret file whose Owner SID does not match the current process owner.",
        ));
    }

    if require_protected_dacl {
        let dacl_sddl_os = wrappers::ConvertSecurityDescriptorToStringSecurityDescriptor(
            sd,
            SecurityInformation::Dacl,
        )
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to inspect DACL protection flags from security descriptor.",
            )
        })?;
        let dacl_sddl = dacl_sddl_os.to_str().ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Open file handle DACL SDDL contains non-UTF-8 characters.",
            )
        })?;
        let dacl_start = dacl_sddl.find("D:").ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Secret file security descriptor does not contain a DACL (`D:`).",
            )
        })?;
        let after_d = &dacl_sddl[dacl_start + 2..];
        let first_paren = after_d.find('(').ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Secret file DACL contains no ACE entries.",
            )
        })?;
        let dacl_flags = &after_d[..first_paren];
        if !dacl_flags.contains('P') {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Secret file DACL must disable inheritance (`D:P...`) so broader parent ACLs cannot leak access.",
            ));
        }
    }

    let dacl = sd.dacl().ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Secret file security descriptor does not contain a DACL.",
        )
    })?;
    let ace_count = dacl.len();
    if ace_count == 0 {
        return Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Secret file DACL contains zero owner ACE entries.",
        ));
    }
    for idx in 0..ace_count {
        let ace = dacl.get_ace(idx).ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to read ACE entry from secret file DACL.",
            )
        })?;
        if ace.ace_type() != AceType::ACCESS_ALLOWED_ACE_TYPE {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Refused secret file with disallowed non-ACCESS_ALLOWED ACL entry.",
            ));
        }
        let ace_sid = ace.sid().ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Secret file ACE does not expose a principal SID.",
            )
        })?;
        if ace_sid != expected_owner_sid {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "Refused secret file with non-owner ACL entry.",
            ));
        }
    }

    Ok(())
}

/// Verifies that an existing directory path is a real directory and not a symlink or Windows reparse point.
pub(crate) fn ensure_dir_not_link(dir: &Path) -> Result<(), DomainError> {
    let meta = std::fs::symlink_metadata(dir).map_err(map_cap_dir_error)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            "Directory path must not be a symlink or non-directory.",
        ));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(DomainError::new(
                ErrorCode::ErrPathTraversal,
                "Directory path must not be a Windows reparse point/junction.",
            ));
        }
    }
    Ok(())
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

    #[test]
    fn auth_json_rejects_hard_link_and_unknown_fields() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-auth-json-fs-test-{}", new_uuid_v7()));
        let nexus_root = base_tmp.join("nexus");
        let data_dir = NexusDataDir::new(&nexus_root);
        let valid_hash = "a".repeat(64);

        let auth = super::AuthJsonFile {
            worker_token_hash: valid_hash.clone(),
        };
        auth.save(&data_dir).expect("save auth.json");
        assert_eq!(
            super::AuthJsonFile::load(&data_dir).expect("load auth.json"),
            Some(auth)
        );

        // Hard-linked auth.json alias must be rejected on both POSIX and Windows NTFS.
        let alias = base_tmp.join("auth-alias.json");
        std::fs::hard_link(data_dir.auth_json_path(), &alias).expect("create hard link");
        let err = super::AuthJsonFile::load(&data_dir)
            .expect_err("hard-linked auth.json must be rejected");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);
        std::fs::remove_file(&alias).expect("remove hard link");

        // Unknown fields (e.g. accidental human_token_hash) must be rejected (`REQ-006 R3`).
        let poisoned =
            format!(r#"{{"worker_token_hash":"{valid_hash}","human_token_hash":"{valid_hash}"}}"#);
        super::write_file_atomic_safe(&data_dir.auth_json_path(), poisoned.as_bytes(), true)
            .expect("write poisoned auth.json with valid owner ACL");
        let parse_err = super::AuthJsonFile::load(&data_dir)
            .expect_err("unknown human_token_hash field must fail");
        assert_eq!(parse_err.code, ErrorCode::ErrInternal);

        // Binary SID + handle-bound Windows ACL regression checks (`REQ-023 R3`, `REQ-024 R2/R3`).
        #[cfg(windows)]
        {
            use windows_permissions::{LocalBox, SecurityDescriptor, Sid};

            // 1. R3: Well-known Windows service SIDs serialize to SDDL aliases (`SY`, `LS`, `NS`);
            //    binary `Sid` comparison (`EqualSid`) must accept numeric/alias equivalents identically
            //    while still rejecting non-owner ACEs, Deny ACEs, and unprotected DACLs.
            for (numeric_sid, alias) in [
                ("S-1-5-18", "SY"),
                ("S-1-5-19", "LS"),
                ("S-1-5-20", "NS"),
                ("S-1-5-21-100-200-300-1001", "S-1-5-21-100-200-300-1001"),
            ] {
                let expected: LocalBox<Sid> = numeric_sid.parse().expect("parse numeric SID");
                let alias_sd: LocalBox<SecurityDescriptor> =
                    format!("O:{alias}D:PAI(A;;FA;;;{alias})")
                        .parse()
                        .expect("parse alias SD");
                super::validate_owner_only_security_descriptor(&alias_sd, &expected, true)
                    .expect("equivalent SDDL alias and numeric SID must match identically");

                // Unprotected inherited DACL (no `P`) accepted for birth-time inheritance check
                // (`require_protected_dacl = false`), rejected for finalized secret files (`true`).
                let inherited_sd: LocalBox<SecurityDescriptor> =
                    format!("O:{alias}D:AI(A;ID;FA;;;{alias})")
                        .parse()
                        .expect("parse inherited SD");
                super::validate_owner_only_security_descriptor(&inherited_sd, &expected, false)
                    .expect("owner-only inherited DACL must pass birth-time check");
                assert!(
                    super::validate_owner_only_security_descriptor(&inherited_sd, &expected, true)
                        .is_err(),
                    "unprotected DACL must fail finalized protected-DACL check"
                );

                // Broader principal (`WD` Everyone) or mismatched owner must be rejected.
                let broad_sd: LocalBox<SecurityDescriptor> =
                    format!("O:{alias}D:PAI(A;;FA;;;{alias})(A;;FR;;;WD)")
                        .parse()
                        .expect("parse broad SD");
                assert!(
                    super::validate_owner_only_security_descriptor(&broad_sd, &expected, true)
                        .is_err(),
                    "Everyone (WD) read ACE must be rejected"
                );
                let deny_sd: LocalBox<SecurityDescriptor> =
                    format!("O:{alias}D:PAI(D;;FA;;;{alias})")
                        .parse()
                        .expect("parse deny SD");
                assert!(
                    super::validate_owner_only_security_descriptor(&deny_sd, &expected, true)
                        .is_err(),
                    "non-ACCESS_ALLOWED (Deny) ACE must be rejected"
                );
            }

            let wrong_owner_expected: LocalBox<Sid> = "S-1-5-18".parse().expect("parse S-1-5-18");
            let wrong_owner_sd: LocalBox<SecurityDescriptor> = "O:LSD:PAI(A;;FA;;;SY)"
                .parse()
                .expect("parse mismatched owner SD");
            assert!(
                super::validate_owner_only_security_descriptor(
                    &wrong_owner_sd,
                    &wrong_owner_expected,
                    true
                )
                .is_err(),
                "mismatched Owner SID must be rejected"
            );

            // 2. R2: Verify staging directory handle-bound creation (`CreateFileAtW` / `NtCreateFile`
            //    with `RootDirectory = staging_dir_handle`) creates the temp file inside the verified
            //    directory object even if the staging path entry is renamed/swapped after verification,
            //    and that the newly created file ALREADY has owner-only DACL at birth BEFORE `SetSecurityInfo`.
            let parent_handle = super::open_root_dir_handle(data_dir.root())
                .expect("open root handle")
                .expect("root exists");
            let staging_handle =
                super::ensure_windows_private_staging_dir(&parent_handle).expect("staging handle");
            let staging_path = data_dir.root().join(".nexus-private-staging");
            let moved_staging = base_tmp.join("moved-private-staging");
            let decoy_staging = base_tmp.join("decoy-world-dir");
            std::fs::create_dir_all(&decoy_staging).expect("create decoy dir");

            let swapped = std::fs::rename(&staging_path, &moved_staging).is_ok();
            if swapped {
                let _ = std::process::Command::new("cmd")
                    .args([
                        "/C",
                        "mklink",
                        "/J",
                        &staging_path.to_string_lossy(),
                        &decoy_staging.to_string_lossy(),
                    ])
                    .status();
            }

            use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
            use cap_std::fs::OpenOptionsExt as CapWinOpenOptionsExt;
            let mut probe_opts = cap_std::fs::OpenOptions::new();
            probe_opts
                .read(true)
                .write(true)
                .create_new(true)
                .follow(FollowSymlinks::No)
                .access_mode(0x8000_0000 | 0x4000_0000 | 0x0002_0000 | 0x0004_0000)
                .custom_flags(0x0020_0000);
            let probe_file = staging_handle
                .open_with("handle-bound-probe.tmp", &probe_opts)
                .expect("handle-relative create inside verified staging dir must succeed")
                .into_std();
            // Must pass birth-time inherited owner-only check BEFORE any SetSecurityInfo call!
            super::verify_windows_owner_only_handle(&probe_file, false)
                .expect("newly created file must inherit strictly owner-only DACL at birth");
            drop(probe_file);
            assert!(
                !decoy_staging.join("handle-bound-probe.tmp").exists(),
                "handle-relative temp creation must NEVER land in swapped-in decoy directory"
            );
            staging_handle
                .remove_file("handle-bound-probe.tmp")
                .expect("handle-relative cleanup");
            drop(staging_handle);
            drop(parent_handle);

            if swapped {
                let _ = std::fs::remove_dir(&staging_path);
                let _ = std::fs::remove_dir_all(&moved_staging);
            }
        }

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn r6_toctou_link_swap_is_rejected_for_dir_and_file_owner_only_helpers() {
        use std::path::Path;

        let base_tmp = std::env::temp_dir().join(format!("dot-nexus-r6-toctou-{}", new_uuid_v7()));
        let target_dir = base_tmp.join("hub-root");
        let unrelated_dir = base_tmp.join("unrelated-hub");
        let outside_dir = base_tmp.join("outside-dir");
        let outside_file = outside_dir.join("victim.txt");
        std::fs::create_dir_all(&target_dir).expect("create target dir");
        std::fs::create_dir_all(&unrelated_dir).expect("create unrelated dir");
        std::fs::create_dir_all(&outside_dir).expect("create outside dir");
        std::fs::write(&outside_file, b"untouched").expect("write outside file");
        let unrelated_file = unrelated_dir.join("other.db");
        std::fs::write(&unrelated_file, b"other").expect("write unrelated file");

        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            std::fs::set_permissions(&outside_dir, std::fs::Permissions::from_mode(0o755))
                .expect("set outside dir 0755");
            std::fs::set_permissions(&outside_file, std::fs::Permissions::from_mode(0o644))
                .expect("set outside file 0644");

            // Normal directory creation + existing permissive directory chmod must both work (`REQ-087 R1`).
            let fresh_dir = base_tmp.join("fresh-hub");
            super::ensure_owner_only_dir(&fresh_dir).expect("fresh dir must succeed");
            assert_eq!(
                std::fs::metadata(&fresh_dir).expect("stat fresh").mode() & 0o777,
                0o700
            );
            std::fs::set_permissions(&unrelated_dir, std::fs::Permissions::from_mode(0o755))
                .expect("set unrelated 0755");

            let outside_dir_clone = outside_dir.clone();
            super::BEFORE_DIR_OPEN_HOOK.with(|slot| {
                *slot.borrow_mut() = Some((
                    target_dir.clone(),
                    Box::new(move |dir_path: &Path| {
                        std::fs::remove_dir(dir_path).expect("remove real target dir");
                        std::os::unix::fs::symlink(&outside_dir_clone, dir_path)
                            .expect("swap target dir with symlink");
                    }),
                ));
            });
            // Unrelated directory call MUST NOT consume the hook registered for `target_dir` (`REQ-087 R2`).
            super::ensure_owner_only_dir(&unrelated_dir)
                .expect("unrelated dir must succeed without consuming target hook");
            assert_eq!(
                std::fs::metadata(&unrelated_dir)
                    .expect("stat unrelated")
                    .mode()
                    & 0o777,
                0o700
            );
            let dir_err = super::ensure_owner_only_dir(&target_dir)
                .expect_err("swapped symlink dir must be rejected by O_NOFOLLOW");
            assert_eq!(dir_err.code, ErrorCode::ErrPathTraversal);
            let outside_dir_mode = std::fs::metadata(&outside_dir).expect("stat").mode() & 0o777;
            assert_eq!(
                outside_dir_mode, 0o755,
                "outside symlink target dir permissions must remain untouched"
            );

            // Non-directory inputs (regular file and FIFO) MUST be rejected promptly by the kernel
            // (`O_DIRECTORY | O_NONBLOCK`) without blocking (`REQ-088 R1`).
            let regular_file_as_dir = base_tmp.join("not-a-dir.txt");
            std::fs::write(&regular_file_as_dir, b"regular").expect("write non-dir file");
            let non_dir_err = super::ensure_owner_only_dir(&regular_file_as_dir)
                .expect_err("regular file path must be rejected by O_DIRECTORY");
            assert_eq!(non_dir_err.code, ErrorCode::ErrPathTraversal);

            let fifo_path = base_tmp.join("blocking-fifo");
            let mkfifo_status = std::process::Command::new("mkfifo")
                .arg(&fifo_path)
                .status()
                .expect("run mkfifo");
            assert!(mkfifo_status.success(), "mkfifo must create test FIFO");
            let (tx, rx) = std::sync::mpsc::channel();
            let fifo_for_dir = fifo_path.clone();
            std::thread::spawn(move || {
                let res = super::ensure_owner_only_dir(&fifo_for_dir);
                let _ = tx.send(res);
            });
            let fifo_dir_err = rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("ensure_owner_only_dir on FIFO must return immediately without blocking")
                .expect_err("FIFO path must be rejected by O_DIRECTORY | O_NONBLOCK");
            assert_eq!(fifo_dir_err.code, ErrorCode::ErrPathTraversal);

            let (tx_file, rx_file) = std::sync::mpsc::channel();
            let fifo_for_file = fifo_path.clone();
            std::thread::spawn(move || {
                let res = super::restrict_owner_only_file(&fifo_for_file);
                let _ = tx_file.send(res);
            });
            let fifo_file_err = rx_file
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("restrict_owner_only_file on FIFO must return immediately without blocking")
                .expect_err("FIFO path must be rejected as non-regular file");
            assert_eq!(fifo_file_err.code, ErrorCode::ErrPathTraversal);

            // File swap TOCTOU: real directory + target file swapped to symlink before open.
            let real_dir = base_tmp.join("real-hub");
            std::fs::create_dir_all(&real_dir).expect("create real-hub");
            let secret_file = real_dir.join("nexus.db");
            std::fs::write(&secret_file, b"db").expect("write secret file");
            let outside_file_clone = outside_file.clone();
            super::BEFORE_FILE_OPEN_HOOK.with(|slot| {
                *slot.borrow_mut() = Some((
                    secret_file.clone(),
                    Box::new(move |file_path: &Path| {
                        std::fs::remove_file(file_path).expect("remove real file");
                        std::os::unix::fs::symlink(&outside_file_clone, file_path)
                            .expect("swap file with symlink");
                    }),
                ));
            });
            super::restrict_owner_only_file(&unrelated_file)
                .expect("unrelated file must succeed without consuming target hook");
            let file_err = super::restrict_owner_only_file(&secret_file)
                .expect_err("swapped symlink file must be rejected by FollowSymlinks::No");
            assert_eq!(file_err.code, ErrorCode::ErrPathTraversal);
            let outside_file_mode = std::fs::metadata(&outside_file).expect("stat").mode() & 0o777;
            assert_eq!(
                outside_file_mode, 0o644,
                "outside symlink target file permissions must remain untouched"
            );
        }

        #[cfg(windows)]
        {
            // Directory swap TOCTOU via NTFS junction before open, verifying unrelated path isolation (`REQ-087 R2`).
            let outside_dir_clone = outside_dir.clone();
            super::BEFORE_DIR_OPEN_HOOK.with(|slot| {
                *slot.borrow_mut() = Some((
                    target_dir.clone(),
                    Box::new(move |dir_path: &Path| {
                        std::fs::remove_dir(dir_path).expect("remove real target dir");
                        let status = std::process::Command::new("cmd")
                            .args([
                                "/C",
                                "mklink",
                                "/J",
                                &dir_path.to_string_lossy(),
                                &outside_dir_clone.to_string_lossy(),
                            ])
                            .status()
                            .expect("mklink /J");
                        assert!(status.success(), "mklink /J must succeed");
                    }),
                ));
            });
            super::ensure_owner_only_dir(&unrelated_dir)
                .expect("unrelated dir must succeed without consuming target hook");
            let dir_err = super::ensure_owner_only_dir(&target_dir)
                .expect_err("swapped junction dir must be rejected");
            assert_eq!(dir_err.code, ErrorCode::ErrPathTraversal);
            let _ = std::fs::remove_dir(&target_dir);

            // File swap TOCTOU via hard link (`nlink == 2`) before open, verifying unrelated path isolation.
            let real_dir = base_tmp.join("real-hub");
            std::fs::create_dir_all(&real_dir).expect("create real-hub");
            let secret_file = real_dir.join("nexus.db");
            std::fs::write(&secret_file, b"db").expect("write secret file");
            let outside_file_clone = outside_file.clone();
            super::BEFORE_FILE_OPEN_HOOK.with(|slot| {
                *slot.borrow_mut() = Some((
                    secret_file.clone(),
                    Box::new(move |file_path: &Path| {
                        std::fs::remove_file(file_path).expect("remove real file");
                        std::fs::hard_link(&outside_file_clone, file_path)
                            .expect("swap file with hard link");
                    }),
                ));
            });
            super::restrict_owner_only_file(&unrelated_file)
                .expect("unrelated file must succeed without consuming target hook");
            let file_err = super::restrict_owner_only_file(&secret_file)
                .expect_err("swapped hard-link file must be rejected");
            assert_eq!(file_err.code, ErrorCode::ErrPathTraversal);
        }

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
