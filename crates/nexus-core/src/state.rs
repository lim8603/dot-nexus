//! Top-level composition root (`AppState`) assembling `HubStore`, ports, and services (`ADR-001`).

use std::sync::Arc;

use crate::domain::model::HubConfig;
use crate::infra::store::HubStore;
use crate::ports::{BroadcastEventPublisher, Clock, EventPublisher, SystemClock};
use crate::service::ambient::AmbientService;
use crate::service::auth::AuthService;
use crate::service::dispatch::DispatchService;
use crate::service::eval::EvalService;
use crate::service::handoff::HandoffService;
use crate::service::lock::LockService;
use crate::service::orchestrator::OrchestratorService;
use crate::service::room::RoomService;
use crate::service::worker::WorkerService;

/// Top-level dependency injection container owned by the hub transport layer.
#[derive(Clone)]
pub struct AppState {
    /// Hub runtime configuration.
    pub config: HubConfig,
    /// Concrete SQLite Unit-of-Work store.
    pub store: Arc<HubStore>,
    /// Injected clock port.
    pub clock: Arc<dyn Clock>,
    /// Injected event publisher port.
    pub events: Arc<dyn EventPublisher>,
    /// Authentication and RBAC service.
    pub auth: AuthService,
    /// Room and messaging service.
    pub room: RoomService,
    /// Thread orchestration service.
    pub orchestrator: OrchestratorService,
    /// Shared resource lock and FIFO service.
    pub lock: LockService,
    /// Dispatch serialization (`DispatchFence` + `WorkerOutboundGate`) and Kill Switch service.
    pub dispatch: DispatchService,
    /// Worker WebSocket lifecycle and dispatch payload assembly service (`TASK-009`).
    pub worker: WorkerService,
    /// Ambient listener service.
    pub ambient: AmbientService,
    /// Two-phase context handoff service.
    pub handoff: HandoffService,
    /// Evaluation and leaderboard service.
    pub eval: EvalService,
}

impl AppState {
    /// Assembles `AppState` with explicit `HubStore`, `Clock`, and `EventPublisher` instances.
    #[must_use]
    pub fn new(
        config: HubConfig,
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        store.publish_parallel_ask_changes_to(Arc::clone(&events));
        let lock = LockService::with_publishing_grace_sec(
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::clone(&events),
            config.lock_publishing_grace_sec,
        );
        let dispatch =
            DispatchService::new(Arc::clone(&store), Arc::clone(&clock), Arc::clone(&events));
        let auth = AuthService::with_lock_notifiers(
            config.clone(),
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::clone(&events),
            lock.notifier_registry(),
        );
        let room = RoomService::with_data_dir(
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::clone(&events),
            config.data_dir.clone(),
        );
        let worker = WorkerService::new(
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::clone(&events),
            auth.clone(),
            dispatch.clone(),
            config.data_dir.clone(),
        );
        let orchestrator =
            OrchestratorService::new(Arc::clone(&store), Arc::clone(&clock), Arc::clone(&events));
        let ambient =
            AmbientService::new(Arc::clone(&store), Arc::clone(&clock), Arc::clone(&events));
        let handoff = HandoffService::new(
            Arc::clone(&store),
            Arc::clone(&clock),
            Arc::clone(&events),
            dispatch.clone(),
            config.data_dir.clone(),
        );
        let eval = EvalService::new(Arc::clone(&store), Arc::clone(&clock), Arc::clone(&events));

        Self {
            config,
            store,
            clock,
            events,
            auth,
            room,
            orchestrator,
            lock,
            dispatch,
            worker,
            ambient,
            handoff,
            eval,
        }
    }

    /// Assembles `AppState` with production defaults (`SystemClock` and `BroadcastEventPublisher`).
    #[must_use]
    pub fn with_defaults(config: HubConfig, store: HubStore) -> (Self, BroadcastEventPublisher) {
        let publisher = BroadcastEventPublisher::new(256);
        let state = Self::new(
            config,
            Arc::new(store),
            Arc::new(SystemClock),
            Arc::new(publisher.clone()),
        );
        (state, publisher)
    }
}
