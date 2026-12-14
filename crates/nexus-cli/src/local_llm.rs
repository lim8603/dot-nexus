//! Admin-only model setup and lifecycle for the loopback `up` host.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Path};
use axum::http::header::{HOST, HeaderMap, ORIGIN};
use axum::http::uri::Authority;
use axum::routing::post;
use axum::{Extension, Json, Router};
use nexus_agent::adapters::openai_compatible::{
    DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS, OpenAiCompatibleAdapter, OpenAiCompatibleConfig,
    managed_base_url,
};
use nexus_agent::daemon::{DaemonStateSnapshot, validate_and_canonicalize_worktree};
use nexus_agent::{AgentDaemon, AgentDaemonConfig};
use nexus_core::AppState;
use nexus_core::domain::auth::{
    is_loopback_host, is_origin_matching_host, is_same_origin_fetch_site, validate_worker_id,
};
use nexus_core::domain::model::ActorContext;
use nexus_core::infra::fs::ensure_owner_only_dir;
use nexus_core::infra::store::{format_utc_ts, map_sqlite_error};
use nexus_core::service::auth::new_local_worker_credential;
use nexus_core::transport::http::{AdminActor, ApiError};
use nexus_protocol::{AdapterKind, DomainError, ErrorCode, SecretToken};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;

const PROFILE_COLUMNS: &str = "worker_id, display_name, base_url, model_id, context_window_tokens,
    requires_api_key, revision, verified_at";

#[derive(Clone, Serialize)]
struct Profile {
    worker_id: String,
    display_name: String,
    base_url: String,
    model_id: String,
    context_window_tokens: u64,
    requires_api_key: bool,
    verified_at: String,
    #[serde(skip)]
    revision: u64,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'static str>,
}

impl Profile {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            worker_id: row.get(0)?,
            display_name: row.get(1)?,
            base_url: row.get(2)?,
            model_id: row.get(3)?,
            context_window_tokens: row.get(4)?,
            requires_api_key: row.get(5)?,
            revision: row.get(6)?,
            verified_at: row.get(7)?,
            status: "stopped",
            error_message: None,
        })
    }

    fn adapter(&self, key: Option<SecretToken>) -> OpenAiCompatibleConfig {
        let mut config = OpenAiCompatibleConfig::new(&self.base_url, &self.model_id);
        config.context_window_tokens = self.context_window_tokens;
        config.api_key = key;
        config
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelServer {
    base_url: String,
    api_key: Option<SecretToken>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelSelection {
    base_url: String,
    model_id: String,
    api_key: Option<SecretToken>,
    context_window_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StartProfile {
    worker_id: String,
    display_name: String,
    base_url: String,
    model_id: String,
    api_key: Option<SecretToken>,
    context_window_tokens: Option<u64>,
}

#[derive(Serialize)]
struct ModelList {
    models: Vec<String>,
}

#[derive(Serialize)]
struct Outcome {
    ok: bool,
}

const REGISTRATION_FAILED: &str =
    "The model replied, but the worker could not register with the hub.";

struct Run {
    cancel: CancellationToken,
    state: watch::Receiver<DaemonStateSnapshot>,
    done: watch::Receiver<Option<RunExit>>,
    start_failed: bool,
}

#[derive(Clone, Copy)]
enum RunExit {
    Stopped,
    Failed,
    CleanupFailed,
}

impl Run {
    fn status(&self) -> &'static str {
        if self.start_failed {
            return "failed";
        }
        match *self.done.borrow() {
            Some(RunExit::Stopped) => "stopped",
            Some(RunExit::Failed | RunExit::CleanupFailed) => "failed",
            None if self.state.borrow().connected => "registered",
            None => "connecting",
        }
    }

    async fn stop(&mut self) -> Result<(), DomainError> {
        self.cancel.cancel();
        let exit = *self
            .done
            .wait_for(Option::is_some)
            .await
            .map_err(|_| task_failed())?;
        if matches!(exit, Some(RunExit::CleanupFailed)) {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                "The worker stopped, but the hub could not finalize its registration.",
            ));
        }
        Ok(())
    }
}

type WorkerSlot = Arc<Mutex<Option<Run>>>;

/// Owns managed daemons and shares their lifetime with the hub process.
pub(crate) struct LocalLlm {
    hub: Arc<AppState>,
    addr: OnceLock<SocketAddr>,
    shutdown: CancellationToken,
    slots: Mutex<HashMap<String, WorkerSlot>>,
}

impl LocalLlm {
    pub(crate) fn new(hub: Arc<AppState>, shutdown: CancellationToken) -> Self {
        Self {
            hub,
            addr: OnceLock::new(),
            shutdown,
            slots: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn set_addr(&self, addr: SocketAddr) {
        let _ = self.addr.set(addr);
    }

    pub(crate) fn routes(self: &Arc<Self>) -> Router<Arc<AppState>> {
        Router::new()
            .route("/api/v1/admin/llm", axum::routing::get(list))
            .route("/api/v1/admin/llm/models", post(models))
            .route("/api/v1/admin/llm/check", post(check))
            .route("/api/v1/admin/llm/start", post(start))
            .route("/api/v1/admin/llm/{worker_id}/stop", post(stop))
            .route(
                "/api/v1/admin/llm/{worker_id}",
                axum::routing::delete(delete_profile),
            )
            .layer(DefaultBodyLimit::max(16 * 1024))
            .layer(Extension(Arc::clone(self)))
    }

    fn authorize(&self, headers: &HeaderMap) -> Result<SocketAddr, DomainError> {
        let addr = self
            .addr
            .get()
            .copied()
            .filter(|addr| addr.ip().is_loopback())
            .filter(|_| self.hub.config.auth_enabled && self.hub.config.is_up_mode)
            .filter(|_| !self.shutdown.is_cancelled())
            .ok_or_else(|| DomainError::not_found("Local model setup is unavailable."))?;
        let host = headers.get(HOST).and_then(|value| value.to_str().ok());
        let local_host = host
            .filter(|host| !host.contains('@'))
            .and_then(|value| value.parse::<Authority>().ok())
            .is_some_and(|host| {
                is_loopback_host(host.host()) && host.port_u16().unwrap_or(80) == addr.port()
            });
        let same_origin = headers.get(ORIGIN).is_none_or(|origin| {
            origin
                .to_str()
                .ok()
                .zip(host)
                .is_some_and(|(origin, host)| {
                    origin.starts_with("http://") && is_origin_matching_host(origin, host, false)
                })
        });
        let same_site = headers
            .get("sec-fetch-site")
            .is_none_or(|value| value.to_str().is_ok_and(is_same_origin_fetch_site));
        if !local_host || !same_origin || !same_site {
            return Err(DomainError::new(
                ErrorCode::ErrAdminPrivilegeRequired,
                "Open model setup on the hub computer.",
            ));
        }
        Ok(addr)
    }

    async fn slot(&self, worker_id: &str) -> WorkerSlot {
        self.slots
            .lock()
            .await
            .entry(worker_id.to_owned())
            .or_default()
            .clone()
    }

    async fn profiles(&self) -> Result<Vec<Profile>, DomainError> {
        let mut profiles: Vec<Profile> = self.hub.store.read(move |conn| {
            let sql = format!("SELECT {PROFILE_COLUMNS} FROM llm_profiles WHERE deleted = 0 ORDER BY worker_id");
            let mut stmt = conn.prepare(&sql).map_err(map_sqlite_error)?;
            let rows = stmt.query_map([], Profile::read).map_err(map_sqlite_error)?;
            rows.collect::<Result<_, _>>().map_err(map_sqlite_error)
        }).await?;
        let slots = self.slots.lock().await;
        for profile in &mut profiles {
            if let Some(slot) = slots.get(&profile.worker_id) {
                profile.status = match slot.try_lock() {
                    Ok(run) => {
                        if let Some(run) = run.as_ref() {
                            let status = run.status();
                            if status == "failed" {
                                profile.error_message = Some(if run.start_failed {
                                    REGISTRATION_FAILED
                                } else {
                                    "The local worker stopped unexpectedly."
                                });
                            }
                            status
                        } else {
                            "stopped"
                        }
                    }
                    Err(_) => "working",
                };
            }
        }
        Ok(profiles)
    }

    async fn start_profile(
        self: Arc<Self>,
        actor: ActorContext,
        addr: SocketAddr,
        mut profile: Profile,
        key: Option<SecretToken>,
    ) -> Result<Profile, DomainError> {
        let slot = self.slot(&profile.worker_id).await;
        let mut run = slot.try_lock().map_err(|_| busy())?;
        if run.as_ref().is_some_and(|run| run.done.borrow().is_none()) {
            return Err(busy());
        }

        let id = profile.worker_id.clone();
        let previous = self
            .hub
            .store
            .read(move |conn| {
                check_worker_id(conn, &id)?;
                let sql = format!(
                    "SELECT {PROFILE_COLUMNS}, deleted FROM llm_profiles WHERE worker_id = ?1"
                );
                conn.query_row(&sql, [&id], |row| {
                    Ok((Profile::read(row)?, row.get::<_, bool>(8)?))
                })
                .optional()
                .map_err(map_sqlite_error)
            })
            .await?;
        let same_server = previous.as_ref().is_some_and(|(old, _)| {
            managed_base_url(&old.base_url).is_ok_and(|base| base == profile.base_url)
        });
        if same_server
            && key.is_none()
            && previous
                .as_ref()
                .is_some_and(|(old, deleted)| !deleted && old.requires_api_key)
        {
            return Err(DomainError::validation(
                "Enter the API key for this saved model server.",
            ));
        }
        let changed = previous.as_ref().is_some_and(|(old, deleted)| {
            *deleted || !same_server || old.model_id != profile.model_id
        });
        profile.revision = previous
            .as_ref()
            .map_or(1, |(old, _)| old.revision + u64::from(changed));
        let (worktree, sessions) = managed_dirs(
            &self.hub.config.data_dir,
            &profile.worker_id,
            profile.revision,
        )?;
        let mut adapter_config = profile.adapter(key);
        adapter_config.session_store_dir = Some(sessions);
        let adapter = tokio::select! {
            () = self.shutdown.cancelled() => return Err(shutting_down()),
            result = async {
                let adapter = OpenAiCompatibleAdapter::try_new_managed(adapter_config).await?;
                adapter.check_connection().await?;
                Ok::<_, DomainError>(adapter)
            } => result?,
        };

        profile.verified_at = format_utc_ts(self.hub.clock.now_utc());
        let (token, digest) = new_local_worker_credential(&profile.worker_id);
        self.reserve(&profile, &actor, digest.clone(), changed)
            .await?;
        let mut config = AgentDaemonConfig::with_defaults(
            format!("http://{addr}"),
            &profile.worker_id,
            AdapterKind::OpenAiCompatible,
            worktree,
        );
        config.display_name = Some(profile.display_name.clone());
        config.worker_token = Some(token);
        let daemon = AgentDaemon::with_adapter(config, Arc::new(adapter));
        let mut state = daemon.subscribe_state();
        let cancel = self.shutdown.child_token();
        let child = cancel.clone();
        let (done_tx, mut done) = watch::channel(None);
        let owner = Arc::clone(&self);
        let worker_id = profile.worker_id.clone();
        tokio::spawn(async move {
            let result = tokio::spawn(async move { daemon.run_until(child).await }).await;
            let cleaned = owner
                .hub
                .dispatch
                .stop_local_worker(&owner.hub.auth, &actor, &worker_id, digest)
                .await;
            let exit = if cleaned.is_err() {
                tracing::error!(
                    worker_id,
                    "Could not finalize the local worker registration"
                );
                RunExit::CleanupFailed
            } else if matches!(result, Ok(Ok(()))) {
                RunExit::Stopped
            } else {
                RunExit::Failed
            };
            done_tx.send_replace(Some(exit));
        });
        *run = Some(Run {
            cancel,
            state: state.clone(),
            done: done.clone(),
            start_failed: false,
        });
        let ready = tokio::time::timeout(Duration::from_secs(12), async {
            tokio::select! {
                connected = state.wait_for(|state| state.connected) => connected.is_ok(),
                _ = done.wait_for(Option::is_some) => false,
                () = self.shutdown.cancelled() => false,
            }
        })
        .await
        .unwrap_or(false);
        if !ready {
            if let Some(run) = run.as_mut() {
                run.start_failed = true;
                run.stop().await?;
            }
            return Err(DomainError::validation(REGISTRATION_FAILED));
        }
        profile.status = "registered";
        Ok(profile)
    }

    async fn reserve(
        &self,
        profile: &Profile,
        actor: &ActorContext,
        digest: String,
        changed: bool,
    ) -> Result<(), DomainError> {
        let profile = profile.clone();
        let human = actor.human_identity()?.human_id;
        let timestamp = format_utc_ts(self.hub.clock.now_utc());
        self.hub.store.write(move |tx| {
            let id = &profile.worker_id;
            check_worker_id(tx, id)?;
            tx.execute(
                "INSERT INTO llm_profiles (worker_id, display_name, base_url, model_id, context_window_tokens, requires_api_key, revision, created_by, updated_by, verified_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9)
                 ON CONFLICT(worker_id) DO UPDATE SET display_name = excluded.display_name, base_url = excluded.base_url,
                 model_id = excluded.model_id, context_window_tokens = excluded.context_window_tokens,
                 requires_api_key = excluded.requires_api_key, revision = excluded.revision, updated_by = excluded.updated_by,
                 verified_at = excluded.verified_at, deleted = 0",
                params![id, profile.display_name, profile.base_url, profile.model_id, profile.context_window_tokens, profile.requires_api_key, profile.revision, human, profile.verified_at],
            ).map_err(map_sqlite_error)?;
            tx.execute(
                "INSERT INTO workers (worker_id, display_name, mode, adapter_kind, model_id, host_name, os_arch, status,
                 worker_token_hash, last_heartbeat_at, updated_at)
                 VALUES (?1, ?2, 'daemon', 'openai_compatible', ?3, 'local', ?4, 'offline', ?5, ?6, ?6)
                 ON CONFLICT(worker_id) DO UPDATE SET display_name = excluded.display_name, model_id = excluded.model_id,
                 worker_token_hash = excluded.worker_token_hash, updated_at = excluded.updated_at,
                 active_generation = active_generation + ?7,
                 active_session_handle = CASE WHEN ?7 THEN NULL ELSE active_session_handle END,
                 turn_count_in_gen = CASE WHEN ?7 THEN 0 ELSE turn_count_in_gen END,
                 context_pct = CASE WHEN ?7 THEN 0 ELSE context_pct END,
                 context_metric_kind = CASE WHEN ?7 THEN 'estimated' ELSE context_metric_kind END,
                 handoff_requested = CASE WHEN ?7 THEN 0 ELSE handoff_requested END,
                 handoff_requested_id = CASE WHEN ?7 THEN NULL ELSE handoff_requested_id END,
                 handoff_requested_kind = CASE WHEN ?7 THEN NULL ELSE handoff_requested_kind END,
                 handoff_requested_room_id = CASE WHEN ?7 THEN NULL ELSE handoff_requested_room_id END,
                 handoff_requested_note = CASE WHEN ?7 THEN NULL ELSE handoff_requested_note END",
                params![id, profile.display_name, profile.model_id, std::env::consts::ARCH, digest, timestamp, changed],
            ).map_err(map_sqlite_error)?;
            Ok(())
        }).await
    }

    async fn remove(&self, actor: &ActorContext, id: String) -> Result<(), DomainError> {
        let slot = self.slot(&id).await;
        let run = slot.try_lock().map_err(|_| busy())?;
        if run.as_ref().is_some_and(|run| run.done.borrow().is_none()) {
            return Err(busy());
        }
        let human = actor.human_identity()?.human_id;
        let updated = self.hub.store.write(move |tx| {
            tx.execute("UPDATE llm_profiles SET deleted = 1, requires_api_key = 0, updated_by = ?2 WHERE worker_id = ?1 AND deleted = 0", params![id, human]).map_err(map_sqlite_error)
        }).await?;
        if updated == 0 {
            return Err(DomainError::not_found("The model profile was not found."));
        }
        Ok(())
    }

    pub(crate) async fn finish(&self) {
        let slots: Vec<_> = self.slots.lock().await.values().cloned().collect();
        for slot in slots {
            if let Some(run) = slot.lock().await.as_mut() {
                let _ = run.stop().await;
            }
        }
    }
}

fn check_worker_id(conn: &rusqlite::Connection, id: &str) -> Result<(), DomainError> {
    let conflict: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workers w LEFT JOIN llm_profiles p USING (worker_id)
         WHERE w.worker_id = ?1 AND (p.worker_id IS NULL OR w.status <> 'offline'))",
            [id],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    if conflict {
        return Err(DomainError::new(
            ErrorCode::ErrWorkerIdConflict,
            "That worker ID is already in use.",
        ));
    }
    Ok(())
}

fn managed_dirs(
    data_dir: &FsPath,
    worker_id: &str,
    revision: u64,
) -> Result<(PathBuf, PathBuf), DomainError> {
    let data = std::fs::canonicalize(data_dir)
        .map_err(|_| DomainError::validation("Could not locate the hub data directory."))?;
    let name = data
        .file_name()
        .ok_or_else(|| DomainError::validation("The hub data directory has no parent."))?;
    let mut sibling = name.to_os_string();
    sibling.push(".llm-workers");
    let root = data.with_file_name(sibling);
    let profile_dir = root.join(worker_id);
    let worktree = profile_dir.join(format!("worktree-{revision}"));
    let sessions = profile_dir.join(format!("sessions-{revision}"));
    for dir in [&root, &profile_dir, &worktree, &sessions] {
        ensure_owner_only_dir(dir)?;
    }
    Ok((validate_and_canonicalize_worktree(&worktree)?, sessions))
}

fn validate_key(key: Option<SecretToken>) -> Result<Option<SecretToken>, DomainError> {
    let key = key.filter(|key| !key.is_empty());
    if key.as_ref().is_some_and(|key| {
        key.expose().len() > 4096 || key.expose().bytes().any(|byte| !byte.is_ascii_graphic())
    }) {
        return Err(DomainError::validation(
            "Enter a valid API key without spaces or control characters.",
        ));
    }
    Ok(key)
}

fn field(input: &str, label: &str, max: usize) -> Result<String, DomainError> {
    let input = input.trim();
    if input.is_empty() || input.len() > max || input.chars().any(char::is_control) {
        return Err(DomainError::validation(format!("Enter a valid {label}.")));
    }
    Ok(input.to_owned())
}

fn context_window(value: Option<u64>) -> Result<u64, DomainError> {
    let value = value.unwrap_or(DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS);
    if !(1..=i32::MAX as u64).contains(&value) {
        return Err(DomainError::validation(
            "Enter a positive context window size.",
        ));
    }
    Ok(value)
}

fn busy() -> DomainError {
    DomainError::new(
        ErrorCode::ErrWorkerIdConflict,
        "This worker is active. Stop it before editing or starting it again.",
    )
}

fn shutting_down() -> DomainError {
    DomainError::validation("The hub is shutting down.")
}

fn task_failed() -> DomainError {
    DomainError::new(ErrorCode::ErrInternal, "The local model operation failed.")
}

async fn list(
    AdminActor(_): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
) -> Result<Json<Vec<Profile>>, ApiError> {
    runtime.authorize(&headers)?;
    Ok(Json(runtime.profiles().await?))
}

async fn models(
    AdminActor(_): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
    Json(input): Json<ModelServer>,
) -> Result<Json<ModelList>, ApiError> {
    runtime.authorize(&headers)?;
    let url = field(&input.base_url, "model server URL", 2048)?;
    let key = validate_key(input.api_key)?;
    let models = tokio::select! {
        () = runtime.shutdown.cancelled() => return Err(shutting_down().into()),
        result = OpenAiCompatibleAdapter::managed_models(&url, key.as_ref()) => result?,
    };
    Ok(Json(ModelList { models }))
}

async fn check(
    AdminActor(_): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
    Json(input): Json<ModelSelection>,
) -> Result<Json<Outcome>, ApiError> {
    runtime.authorize(&headers)?;
    let mut config = OpenAiCompatibleConfig::new(
        field(&input.base_url, "model server URL", 2048)?,
        field(&input.model_id, "model ID", 256)?,
    );
    config.api_key = validate_key(input.api_key)?;
    config.context_window_tokens = context_window(input.context_window_tokens)?;
    tokio::select! {
        () = runtime.shutdown.cancelled() => return Err(shutting_down().into()),
        result = async {
            let adapter = OpenAiCompatibleAdapter::try_new_managed(config).await?;
            adapter.check_connection().await
        } => result?,
    }
    Ok(Json(Outcome { ok: true }))
}

async fn start(
    AdminActor(auth): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
    Json(input): Json<StartProfile>,
) -> Result<Json<Profile>, ApiError> {
    let addr = runtime.authorize(&headers)?;
    validate_worker_id(&input.worker_id)?;
    let key = validate_key(input.api_key)?;
    let profile = Profile {
        worker_id: input.worker_id,
        display_name: field(&input.display_name, "worker name", 128)?,
        base_url: managed_base_url(&field(&input.base_url, "model server URL", 2048)?)?,
        model_id: field(&input.model_id, "model ID", 256)?,
        context_window_tokens: context_window(input.context_window_tokens)?,
        requires_api_key: key.is_some(),
        verified_at: String::new(),
        revision: 1,
        status: "stopped",
        error_message: None,
    };
    let profile = tokio::spawn(runtime.start_profile(auth.actor, addr, profile, key))
        .await
        .map_err(|_| task_failed())??;
    Ok(Json(profile))
}

async fn stop(
    AdminActor(_): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Outcome>, ApiError> {
    runtime.authorize(&headers)?;
    validate_worker_id(&id)?;
    let slot = runtime.slot(&id).await;
    let mut run = slot.try_lock().map_err(|_| busy())?;
    if let Some(active) = run.as_mut() {
        active.stop().await?;
        *run = None;
    }
    Ok(Json(Outcome { ok: true }))
}

async fn delete_profile(
    AdminActor(auth): AdminActor,
    Extension(runtime): Extension<Arc<LocalLlm>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Outcome>, ApiError> {
    runtime.authorize(&headers)?;
    validate_worker_id(&id)?;
    runtime.remove(&auth.actor, id).await?;
    Ok(Json(Outcome { ok: true }))
}
