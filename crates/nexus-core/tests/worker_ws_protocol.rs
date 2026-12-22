//! Hub-side `WS /ws/worker` protocol, authentication, conflict/takeover, generation guard,
//! cancellation guard, and lock promotion integration tests (`TASK-009`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    RunCompletedPayload, UiServerFrame, WorkerClientFrame, WorkerHeartbeatPayload,
    WorkerRegisterPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AcquireLockRequest, AdapterKind, ContextMetricKind, ErrorCode, HumanRole, KillSwitchRequest,
    KillSwitchScope, PostMessageRequest, ReleaseLockRequest, SecretToken, ThreadDetailResponse,
    ThreadResponseStatus, ThreadStatus, WorkerListResponse, WorkerMode, WorkerRunStatus,
    WorkerStatus, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()))
}

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

async fn start_test_hub(
    data_dir: std::path::PathBuf,
    auth_enabled: bool,
) -> (
    Arc<AppState>,
    String,
    String,
    Option<SecretToken>,
    Option<SecretToken>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let store = HubStore::in_memory().expect("open in-memory store");
    let config = HubConfig {
        data_dir,
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _publisher) = AppState::with_defaults(config, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap auth");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let addr = server.local_addr();
    let shutdown = CancellationToken::new();
    let shutdown_task = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_task).await;
    });
    let http_base = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/ws/worker");
    (
        state,
        http_base,
        ws_url,
        boot.initial_admin_token,
        boot.initial_worker_token,
        shutdown,
        handle,
    )
}

async fn next_worker_frame<S>(ws: &mut S) -> WorkerServerFrame
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(txt))) => {
                    return serde_json::from_str::<WorkerServerFrame>(&txt)
                        .expect("decode WorkerServerFrame");
                }
                Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => continue,
                other => panic!("expected text WorkerServerFrame, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for WorkerServerFrame")
}

async fn send_worker_frame<S>(ws: &mut S, frame: &WorkerClientFrame)
where
    S: SinkExt<WsMessage> + Unpin,
    S::Error: std::fmt::Debug,
{
    let json = serde_json::to_string(frame).expect("encode WorkerClientFrame");
    ws.send(WsMessage::Text(json.into()))
        .await
        .expect("send worker frame");
}

fn sample_register(worker_id: &str, instance_id: &str) -> WorkerRegisterPayload {
    WorkerRegisterPayload {
        worker_id: worker_id.to_owned(),
        display_name: format!("Worker {worker_id}"),
        mode: WorkerMode::Daemon,
        adapter_kind: AdapterKind::ClaudeCode,
        model_id: "claude-sonnet-4-6".to_owned(),
        supports_readonly_plan: true,
        host_name: "test-host".to_owned(),
        os_arch: "windows/x86_64".to_owned(),
        worktree_path: Some("/tmp/wt".to_owned()),
        instance_id: instance_id.to_owned(),
        takeover_ticket: None,
        active_run_ids: Vec::new(),
    }
}

mod mission_planning {
    use super::*;
    use nexus_protocol::ws::{DispatchRequestPayload, WorkerRegisteredPayload};
    use nexus_protocol::{
        CreateThreadResponse, ErrorEnvelope, ExecutionMode, HumanWithTokenResponse, MissionPhase,
        MissionTaskDto, MissionTaskStatus, RoomSummary, RunTriggerKind, ThreadSummary,
    };
    use reqwest::{Method, Response, StatusCode};
    use rusqlite::OptionalExtension;
    use serde_json::{Value, json};
    use tokio::net::TcpStream;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

    type WorkerSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

    struct MissionHub {
        state: Arc<AppState>,
        client: reqwest::Client,
        base: String,
        ws_url: String,
        admin: SecretToken,
        worker: SecretToken,
        shutdown: CancellationToken,
        server: tokio::task::JoinHandle<()>,
    }

    impl MissionHub {
        async fn start() -> Self {
            let (state, base, ws_url, admin, worker, shutdown, server) =
                start_test_hub(make_temp_nexus_dir("dot-nexus-mission-planning"), true).await;
            Self {
                state,
                client: reqwest::Client::new(),
                base: format!("{base}/api/v1"),
                ws_url,
                admin: admin.unwrap(),
                worker: worker.unwrap(),
                shutdown,
                server,
            }
        }

        async fn connect(
            &self,
            id: &str,
            supports_readonly_plan: bool,
        ) -> (WorkerSocket, WorkerRegisteredPayload) {
            self.connect_mode(id, WorkerMode::Daemon, supports_readonly_plan)
                .await
        }

        async fn connect_mode(
            &self,
            id: &str,
            mode: WorkerMode,
            supports_readonly_plan: bool,
        ) -> (WorkerSocket, WorkerRegisteredPayload) {
            let mut request = self.ws_url.as_str().into_client_request().unwrap();
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", self.worker.expose()).parse().unwrap(),
            );
            let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
            let mut registration = sample_register(id, id);
            registration.mode = mode;
            registration.supports_readonly_plan = supports_readonly_plan;
            send_worker_frame(&mut socket, &WorkerClientFrame::Register(registration)).await;
            let WorkerServerFrame::Registered(registration) = next_worker_frame(&mut socket).await
            else {
                panic!("expected worker registration");
            };
            (socket, registration)
        }

        async fn request(
            &self,
            method: Method,
            path: &str,
            token: &SecretToken,
            payload: Value,
        ) -> Response {
            self.client
                .request(method, format!("{}{path}", self.base))
                .bearer_auth(token.expose())
                .json(&payload)
                .send()
                .await
                .unwrap()
        }

        async fn create(&self, moderator: &str, turns: u32, approval: bool) -> Response {
            self.create_with_time_limit(moderator, turns, approval, 120)
                .await
        }

        async fn create_with_time_limit(
            &self,
            moderator: &str,
            turns: u32,
            approval: bool,
            seconds: u32,
        ) -> Response {
            self.request(
                Method::POST,
                "/rooms/general/threads",
                &self.admin,
                json!({
                    "kind": "mission",
                    "prompt_md": "Audit the proposed process",
                    "completion_criteria": "List risks",
                    "moderator_id": moderator,
                    "moderator_type": "worker",
                    "participant_worker_ids": [moderator, "peer"],
                    "max_turns": turns,
                    "time_limit_sec": seconds,
                    "require_plan_approval": approval,
                }),
            )
            .await
        }

        async fn other_member(&self) -> SecretToken {
            let member: HumanWithTokenResponse = self
                .request(
                    Method::POST,
                    "/admin/humans",
                    &self.admin,
                    json!({"human_id":"other-member","display_name":"Other member","role":"member"}),
                )
                .await
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            member.token
        }

        async fn detail(&self, thread: &str) -> ThreadDetailResponse {
            self.client
                .get(format!("{}/threads/{thread}", self.base))
                .bearer_auth(self.admin.expose())
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap()
        }

        async fn timer(&self, thread: &str) -> (Option<String>, Option<u32>) {
            let thread = thread.to_owned();
            self.state
                .store
                .read(move |db| {
                    db.query_row(
                        "SELECT deadline_at, remaining_time_sec FROM threads WHERE thread_id = ?1",
                        [thread],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(nexus_core::infra::store::map_sqlite_error)
                })
                .await
                .unwrap()
        }

        async fn finish(self) {
            self.shutdown.cancel();
            self.server.await.unwrap();
        }
    }

    async fn expect_error(response: Response, status: StatusCode, code: ErrorCode) {
        let actual = response.status();
        let error: ErrorEnvelope = response.json().await.unwrap();
        assert_eq!(actual, status, "{error:?}");
        assert_eq!(error.error.code, code, "{error:?}");
    }

    async fn expect_create(response: Response) -> CreateThreadResponse {
        assert_eq!(response.status(), StatusCode::CREATED);
        response.json().await.unwrap()
    }

    async fn expect_planning(socket: &mut WorkerSocket, thread: &str) -> DispatchRequestPayload {
        let frame = next_worker_frame(socket).await;
        let WorkerServerFrame::DispatchRequest(run) = frame else {
            panic!("expected planning run, got {frame:?}");
        };
        assert_eq!(run.thread_id.as_deref(), Some(thread));
        assert_eq!(run.trigger_kind, RunTriggerKind::Mission);
        assert_eq!(run.mission_phase, Some(MissionPhase::Planning));
        assert_eq!(run.execution_mode, ExecutionMode::ReadOnlyPlan);
        assert!(run.mission_task_id.is_none());
        assert!(run.mission_task_revision.is_none());
        assert!(run.prompt_md.contains("nexus-plan"));
        assert!(run.prompt_md.contains("List risks"));
        run
    }

    fn planning_result(
        registration: &WorkerRegisteredPayload,
        run: &DispatchRequestPayload,
        output: &str,
        request_handoff: bool,
    ) -> WorkerClientFrame {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id.clone(),
            conn_epoch: registration.conn_epoch,
            generation: run.generation,
            final_text: output.into(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff,
        })
    }

    async fn finish_plan(
        socket: &mut WorkerSocket,
        registration: &WorkerRegisteredPayload,
        run: &DispatchRequestPayload,
        output: &str,
    ) {
        send_worker_frame(socket, &planning_result(registration, run, output, false)).await;
        expect_plan_acknowledgement(socket, run).await;
    }

    async fn expect_plan_acknowledgement(socket: &mut WorkerSocket, run: &DispatchRequestPayload) {
        let frame = next_worker_frame(socket).await;
        let WorkerServerFrame::RunAcked(acknowledgement) = frame else {
            panic!("expected planning acknowledgement, got {frame:?}");
        };
        assert_eq!(acknowledgement.run_id, run.run_id);
    }

    fn valid_plan(expected_plan_version: Option<u32>) -> String {
        let mut plan = json!({
            "tasks": [{
                "title":"Check inputs",
                "description":"Review supplied facts",
                "assignee_worker_id":"peer",
            }],
        });
        if let Some(version) = expected_plan_version {
            plan["expected_plan_version"] = json!(version);
        }
        format!("Planning notes\n```nexus-plan\n{plan}\n```")
    }

    async fn approve_execution(
        hub: &MissionHub,
        thread: &str,
        version: u32,
    ) -> ThreadDetailResponse {
        hub.request(
            Method::POST,
            &format!("/threads/{thread}/approve"),
            &hub.admin,
            json!({"action": "approve", "expected_plan_version": version}),
        )
        .await
        .error_for_status()
        .unwrap();
        let approved = hub.detail(thread).await;
        assert_eq!(approved.thread.summary.status, ThreadStatus::Executing);
        assert_eq!(approved.thread.summary.approved_plan_version, Some(version));
        approved
    }

    async fn plan_approved_task(
        hub: &MissionHub,
        moderator: &mut WorkerSocket,
        registration: &WorkerRegisteredPayload,
        turns: u32,
    ) -> (String, MissionTaskDto) {
        let (thread, planned) =
            submit_prepared_plan(hub, moderator, registration, turns, &valid_plan(None)).await;
        approve_execution(hub, &thread, planned.thread.summary.plan_version).await;
        (thread, planned.tasks.into_iter().next().unwrap())
    }

    async fn submit_prepared_plan(
        hub: &MissionHub,
        moderator: &mut WorkerSocket,
        registration: &WorkerRegisteredPayload,
        turns: u32,
        output: &str,
    ) -> (String, ThreadDetailResponse) {
        let created = expect_create(hub.create("planner", turns, true).await).await;
        let thread = created.thread.summary.thread_id;
        let planning = expect_planning(moderator, &thread).await;
        finish_plan(moderator, registration, &planning, output).await;
        let planned = hub.detail(&thread).await;
        assert_eq!(
            planned.thread.summary.status,
            ThreadStatus::AwaitingApproval
        );
        let id = thread.clone();
        let premature: u32 = hub.state.store.read(move |db| {
            db.query_row("SELECT COUNT(*) FROM worker_runs WHERE thread_id=?1 AND mission_phase='executing'", [&id], |row| row.get(0))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        assert_eq!(premature, 0);
        (thread, planned)
    }

    async fn expect_assignment(
        socket: &mut WorkerSocket,
        task: &MissionTaskDto,
    ) -> DispatchRequestPayload {
        let frame = next_worker_frame(socket).await;
        let WorkerServerFrame::DispatchRequest(run) = frame else {
            panic!("expected mission assignment, got {frame:?}");
        };
        assert_assignment(&run, task);
        run
    }

    fn assert_assignment(run: &DispatchRequestPayload, task: &MissionTaskDto) {
        assert_eq!(run.thread_id.as_deref(), Some(task.thread_id.as_str()));
        assert_eq!(run.trigger_kind, RunTriggerKind::Mission);
        assert_eq!(run.mission_phase, Some(MissionPhase::Executing));
        assert_eq!(run.execution_mode, ExecutionMode::Normal);
        assert_eq!(run.mission_task_id.as_deref(), Some(task.task_id.as_str()));
        assert_eq!(run.mission_task_revision, Some(task.task_revision));
        assert!(run.prompt_md.contains("nexus-task-result"));
        assert!(run.prompt_md.contains(&task.description));
    }

    fn task_result(task: &MissionTaskDto, revision: u32, outcome: &str) -> String {
        let data = json!({
            "task_id": task.task_id,
            "task_revision": revision,
            "outcome": outcome,
            "summary_md": "Checked supplied facts",
        });
        format!("Execution notes\n```nexus-task-result\n{data}\n```")
    }

    async fn finish_assignment(
        socket: &mut WorkerSocket,
        registration: &WorkerRegisteredPayload,
        run: &DispatchRequestPayload,
        output: &str,
    ) {
        send_worker_frame(socket, &planning_result(registration, run, output, false)).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match next_worker_frame(socket).await {
                    WorkerServerFrame::RunAcked(ack) if ack.run_id == run.run_id => {
                        assert_eq!(ack.status, WorkerRunStatus::Succeeded);
                        break;
                    }
                    WorkerServerFrame::Error(error) => {
                        panic!("mission result was rejected: {error:?}")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("mission run acknowledgement");
    }

    async fn evidence_patch(
        hub: &MissionHub,
        task: &MissionTaskDto,
        token: &SecretToken,
        run: &str,
    ) -> Response {
        hub.request(
            Method::PATCH,
            &format!("/threads/{}/tasks", task.thread_id),
            token,
            json!({"task_id": task.task_id, "status":"done", "completed_run_id":run}),
        )
        .await
    }

    async fn recorded_outcome(hub: &MissionHub, run: &str) -> (String, String, u32) {
        let run = run.to_owned();
        hub.state.store.read(move |db| {
            db.query_row("SELECT status, mission_task_outcome, mission_task_revision FROM worker_runs WHERE run_id=?1", [&run], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap()
    }

    async fn change_task_scope(hub: &MissionHub, task: &MissionTaskDto) -> MissionTaskDto {
        let patch: Value = hub
            .request(
                Method::PATCH,
                &format!("/threads/{}/tasks", task.thread_id),
                &hub.admin,
                json!({"task_id": task.task_id,"description":"Review only independently verified facts"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        serde_json::from_value(patch["task"].clone()).unwrap()
    }

    async fn wait_for_mission_status(
        hub: &MissionHub,
        thread: &str,
        status: ThreadStatus,
    ) -> ThreadDetailResponse {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let detail = hub.detail(thread).await;
                if detail.thread.summary.status == status {
                    return detail;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("mission did not reach {status:?}"))
    }

    async fn task_completion_snapshot(
        hub: &MissionHub,
        task: &MissionTaskDto,
    ) -> [Option<String>; 5] {
        let id = task.task_id.clone();
        hub.state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT completed_run_id,completed_by_worker_id,completed_adapter_kind,
                completed_model_id,completed_at FROM mission_tasks WHERE task_id=?1",
                    [&id],
                    |row| {
                        Ok([
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ])
                    },
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn mission_manual_completion_has_no_run_attribution_and_reopening_clears_the_snapshot() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        let run = expect_assignment(&mut peer, &task).await;
        let before = hub.detail(&thread).await;
        let note = &before.messages[0].message_id;
        let path = format!("/threads/{thread}/tasks");
        hub.request(
            Method::PATCH,
            &path,
            &hub.admin,
            json!({
                "task_id":task.task_id,"status":"done","result_message_id":note,
            }),
        )
        .await
        .error_for_status()
        .unwrap();
        let manual = hub.detail(&thread).await;
        assert_eq!(
            manual.thread.summary.plan_version,
            before.thread.summary.plan_version
        );
        assert_eq!(manual.tasks[0].status, MissionTaskStatus::Done);
        assert_eq!(manual.tasks[0].task_revision, task.task_revision);
        assert_eq!(manual.tasks[0].result_message_id.as_ref(), Some(note));
        let [run_id, worker_id, adapter, model, completed_at] =
            task_completion_snapshot(&hub, &task).await;
        assert_eq!(
            [run_id, worker_id, adapter, model],
            [None, None, None, None]
        );
        assert!(completed_at.is_some());

        hub.request(
            Method::PATCH,
            &path,
            &hub.admin,
            json!({"task_id":task.task_id,"status":"blocked"}),
        )
        .await
        .error_for_status()
        .unwrap();
        let reopened = hub.detail(&thread).await;
        assert_eq!(reopened.tasks[0].status, MissionTaskStatus::Blocked);
        assert_eq!(reopened.tasks[0].task_revision, task.task_revision + 1);
        assert!(reopened.tasks[0].result_message_id.is_none());
        assert_eq!(
            task_completion_snapshot(&hub, &task).await,
            [None, None, None, None, None]
        );
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        assert_eq!(hub.detail(&thread).await.tasks, reopened.tasks);
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_result_messages_must_match_the_evidence_and_belong_to_the_task_thread() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (_, other_thread) =
            submit_prepared_plan(&hub, &mut chair, &moderator, 10, &valid_plan(None)).await;
        let other_room: RoomSummary = hub
            .request(
                Method::POST,
                "/rooms",
                &hub.admin,
                json!({"name":"other-messages"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let other_room_message: nexus_protocol::MessageDto = hub
            .request(
                Method::POST,
                &format!("/rooms/{}/messages", other_room.room_id),
                &hub.admin,
                json!({"body_md":"Outside the mission room"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let plan = json!({"tasks":[
            {"title":"First task","description":"Check records","assignee_worker_id":"peer"},
            {"title":"Second task","description":"Write report","assignee_worker_id":"peer"}
        ]});
        let (thread, planned) = submit_prepared_plan(
            &hub,
            &mut chair,
            &moderator,
            10,
            &format!("```nexus-plan\n{plan}\n```"),
        )
        .await;
        approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
        let first = &planned.tasks[0];
        let run = expect_assignment(&mut peer, first).await;
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(first, first.task_revision, "done"),
        )
        .await;
        let path = format!("/threads/{thread}/tasks");
        let same_thread_wrong_message = &planned.messages[0].message_id;
        expect_error(
            hub.request(
                Method::PATCH,
                &path,
                &moderator.conn_token,
                json!({
                    "task_id":first.task_id,"status":"done","completed_run_id":run.run_id,
                    "result_message_id":same_thread_wrong_message,
                }),
            )
            .await,
            StatusCode::BAD_REQUEST,
            ErrorCode::ErrValidation,
        )
        .await;
        for foreign_message in [
            &other_thread.messages[0].message_id,
            &other_room_message.message_id,
        ] {
            expect_error(
                hub.request(
                    Method::PATCH,
                    &path,
                    &moderator.conn_token,
                    json!({
                        "task_id":planned.tasks[1].task_id,"result_message_id":foreign_message,
                    }),
                )
                .await,
                StatusCode::BAD_REQUEST,
                ErrorCode::ErrCrossRoomReference,
            )
            .await;
        }
        let checked = hub.detail(&thread).await;
        assert_eq!(
            checked.tasks[0].completed_run_id.as_deref(),
            Some(run.run_id.as_str())
        );
        assert_ne!(
            checked.tasks[0].result_message_id.as_ref(),
            Some(same_thread_wrong_message)
        );
        assert!(checked.tasks[1].result_message_id.is_none());
        assert!(
            task_completion_snapshot(&hub, first)
                .await
                .iter()
                .all(Option::is_some)
        );
        let patched: Value = hub
            .request(
                Method::PATCH,
                &path,
                &hub.admin,
                json!({"task_id":first.task_id,"status":"blocked"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(patched["task"]["completed_by_worker_id"].is_null());
        assert!(patched["task"]["completed_model_id"].is_null());
        let reopened = hub.detail(&thread).await;
        assert_eq!(reopened.tasks[0].status, MissionTaskStatus::Blocked);
        assert_eq!(reopened.tasks[0].task_revision, first.task_revision + 1);
        assert!(reopened.tasks[0].result_message_id.is_none());
        assert_eq!(
            task_completion_snapshot(&hub, first).await,
            [None, None, None, None, None]
        );
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_execution_moderator_disconnect_requires_current_approval_to_resume_or_replace()
    {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, _) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        expect_assignment(&mut peer, &task).await;
        chair.close(None).await.unwrap();
        drop(chair);
        let paused = wait_for_mission_status(&hub, &thread, ThreadStatus::Paused)
            .await
            .thread
            .summary;
        let (deadline, remaining) = hub.timer(&thread).await;
        assert!(deadline.is_none());
        assert!(remaining.is_some_and(|value| value > 0));
        let wire = raw_get(&hub, &format!("/threads/{thread}")).await;
        assert_eq!(wire["thread"]["paused_from_status"], "executing");
        assert_eq!(wire["thread"]["pause_reason"], "moderator_unavailable");
        let approved_version = paused.approved_plan_version.unwrap();
        let resume_path = format!("/threads/{thread}/resume");
        let moderator_path = format!("/threads/{thread}/moderator");
        let replacement = json!({"moderator_id":"peer","resume":true});
        expect_error(
            hub.request(Method::POST, &resume_path, &hub.admin, json!({}))
                .await,
            StatusCode::BAD_REQUEST,
            ErrorCode::ErrValidation,
        )
        .await;
        let id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET plan_version=plan_version+1 WHERE thread_id=?1",
                    [&id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        expect_error(
            hub.request(Method::POST, &resume_path, &hub.admin, json!({}))
                .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanVersionMismatch,
        )
        .await;
        expect_error(
            hub.request(
                Method::PUT,
                &moderator_path,
                &hub.admin,
                replacement.clone(),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanVersionMismatch,
        )
        .await;
        let id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET plan_version=?2 WHERE thread_id=?1",
                    rusqlite::params![id, approved_version],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        let (mut chair, _) = hub.connect("planner", true).await;
        hub.request(Method::POST, &resume_path, &hub.admin, json!({}))
            .await
            .error_for_status()
            .unwrap();
        assert!(hub.timer(&thread).await.0.is_some());
        assert_eq!(
            hub.detail(&thread).await.thread.summary.status,
            ThreadStatus::Executing
        );

        chair.close(None).await.unwrap();
        drop(chair);
        wait_for_mission_status(&hub, &thread, ThreadStatus::Paused).await;
        hub.request(Method::PUT, &moderator_path, &hub.admin, replacement)
            .await
            .error_for_status()
            .unwrap();
        let resumed = hub.detail(&thread).await.thread.summary;
        assert_eq!(resumed.status, ThreadStatus::Executing);
        assert_eq!(resumed.moderator_id.as_deref(), Some("peer"));
        assert_eq!(resumed.approved_plan_version, paused.approved_plan_version);
        assert_eq!(resumed.approved_by_human_id, paused.approved_by_human_id);
        assert_eq!(resumed.approved_at, paused.approved_at);
        assert!(hub.timer(&thread).await.0.is_some());
        drop(peer);
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_responses_report_the_pause_phase_and_who_completed_each_task() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 8, true).await).await;
        let thread = created.thread.summary.thread_id;
        let first = expect_planning(&mut chair, &thread).await;
        let bad_plan = "```nexus-plan\n{invalid}\n```";
        finish_plan(&mut chair, &moderator, &first, bad_plan).await;

        let paused = raw_get(&hub, &format!("/threads/{thread}")).await;
        assert_eq!(paused["thread"]["paused_from_status"], "planning");
        assert_eq!(paused["thread"]["pause_reason"], "ERR_PLAN_PARSE_FAILED");
        let listed = raw_get(&hub, "/rooms/general/threads").await;
        assert_eq!(listed["threads"][0]["paused_from_status"], "planning");

        hub.request(
            Method::POST,
            &format!("/threads/{thread}/resume"),
            &hub.admin,
            json!({}),
        )
        .await
        .error_for_status()
        .unwrap();
        let retry = expect_planning(&mut chair, &thread).await;
        finish_plan(&mut chair, &moderator, &retry, &valid_plan(Some(0))).await;
        let planned = raw_get(&hub, &format!("/threads/{thread}")).await;
        assert!(planned["thread"]["paused_from_status"].is_null());
        assert!(planned["thread"]["pause_reason"].is_null());
        assert!(planned["tasks"][0]["completed_by_worker_id"].is_null());

        let detail = hub.detail(&thread).await;
        approve_execution(&hub, &thread, detail.thread.summary.plan_version).await;
        let task = detail.tasks[0].clone();
        let run = expect_assignment(&mut peer, &task).await;
        let output = task_result(&task, task.task_revision, "done");
        finish_assignment(&mut peer, &worker, &run, &output).await;
        wait_for_mission_status(&hub, &thread, ThreadStatus::Summarizing).await;
        let done = raw_get(&hub, &format!("/threads/{thread}")).await;
        assert_eq!(done["tasks"][0]["completed_by_worker_id"], "peer");
        assert_eq!(done["tasks"][0]["completed_adapter_kind"], "claude_code");
        assert_eq!(done["tasks"][0]["completed_model_id"], "claude-sonnet-4-6");
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn a_mission_cancelled_while_paused_reports_no_pause() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 8, true).await).await;
        let thread = created.thread.summary.thread_id;
        let first = expect_planning(&mut chair, &thread).await;
        finish_plan(
            &mut chair,
            &moderator,
            &first,
            "```nexus-plan\n{invalid}\n```",
        )
        .await;
        wait_for_mission_status(&hub, &thread, ThreadStatus::Paused).await;

        hub.request(
            Method::POST,
            "/admin/kill-switch",
            &hub.admin,
            json!({"scope":"global"}),
        )
        .await
        .error_for_status()
        .unwrap();

        let detail = raw_get(&hub, &format!("/threads/{thread}")).await;
        assert_eq!(detail["thread"]["status"], "cancelled");
        assert!(detail["thread"]["paused_from_status"].is_null());
        assert!(detail["thread"]["pause_reason"].is_null());
        drop((chair, peer));
        hub.finish().await;
    }

    async fn raw_get(hub: &MissionHub, path: &str) -> Value {
        hub.request(Method::GET, path, &hub.admin, json!({}))
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn mission_unassigned_task_prefers_daemon_moderator_and_falls_back_for_mcp_moderator() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, _) = hub.connect("peer", false).await;
        let (mcp, _) = hub
            .connect_mode("mcp-chair", WorkerMode::McpOnly, false)
            .await;
        let plan = r#"```nexus-plan
{"tasks":[{"title":"Unassigned task","description":"Find a suitable worker"}]}
```"#;
        let (thread, planned) = submit_prepared_plan(&hub, &mut chair, &moderator, 10, plan).await;
        let task = &planned.tasks[0];
        assert!(task.assignee_worker_id.is_none());
        approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
        let first = expect_assignment(&mut chair, task).await;
        hub.request(
            Method::PUT,
            &format!("/threads/{thread}/moderator"),
            &hub.admin,
            json!({"moderator_id":"mcp-chair","resume":false}),
        )
        .await
        .error_for_status()
        .unwrap();
        finish_assignment(
            &mut chair,
            &moderator,
            &first,
            &task_result(task, task.task_revision, "in_progress"),
        )
        .await;
        let fallback = expect_assignment(&mut peer, task).await;
        assert_ne!(fallback.run_id, first.run_id);
        let detail = hub.detail(&thread).await;
        assert_eq!(
            detail.thread.summary.moderator_id.as_deref(),
            Some("mcp-chair")
        );
        assert_eq!(
            detail.thread.summary.approved_plan_version,
            Some(planned.thread.summary.plan_version)
        );
        assert!(detail.tasks[0].assignee_worker_id.is_none());
        drop((chair, peer, mcp));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_approval_dispatches_an_immutable_assignment_and_records_one_verified_completion()
     {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        hub.request(
            Method::POST,
            "/rooms/general/messages",
            &hub.admin,
            json!({"body_md":"@peer Hold this slot for ordinary work"}),
        )
        .await
        .error_for_status()
        .unwrap();
        let frame = next_worker_frame(&mut peer).await;
        let WorkerServerFrame::DispatchRequest(ordinary) = frame else {
            panic!("expected an ordinary dispatch, got {frame:?}");
        };
        assert_eq!(ordinary.trigger_kind, RunTriggerKind::Mention);
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 3).await;
        let (queued_id, queued_adapter, queued_model): (String, String, String) =
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let thread_id = thread.clone();
                    let queued = hub
                        .state
                        .store
                        .read(move |db| {
                            db.query_row(
                                "SELECT run_id, adapter_kind, model_id FROM worker_runs
                            WHERE thread_id=?1 AND mission_phase='executing' AND status='queued'",
                                [&thread_id],
                                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                            )
                            .optional()
                            .map_err(nexus_core::infra::store::map_sqlite_error)
                        })
                        .await
                        .unwrap();
                    if let Some(queued) = queued {
                        break queued;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("assignment must wait behind the ordinary run");
        assert_eq!(queued_adapter, "claude_code");
        assert_eq!(queued_model, "claude-sonnet-4-6");
        hub.state.store.write(|db| {
            db.execute("UPDATE workers SET adapter_kind='codex', model_id='model-at-dispatch' WHERE worker_id='peer'", [])
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
            Ok(())
        }).await.unwrap();
        send_worker_frame(
            &mut peer,
            &planning_result(&worker, &ordinary, "Ordinary work finished", false),
        )
        .await;
        let run = tokio::time::timeout(Duration::from_secs(5), async {
            let mut acknowledged = false;
            let mut assignment = None;
            while !acknowledged || assignment.is_none() {
                match next_worker_frame(&mut peer).await {
                    WorkerServerFrame::RunAcked(ack) if ack.run_id == ordinary.run_id => {
                        assert_eq!(ack.status, WorkerRunStatus::Succeeded);
                        acknowledged = true;
                    }
                    WorkerServerFrame::DispatchRequest(run) if run.run_id == queued_id => {
                        assignment = Some(run);
                    }
                    frame => panic!("unexpected worker frame: {frame:?}"),
                }
            }
            assignment.unwrap()
        })
        .await
        .expect("ordinary acknowledgement and queued assignment dispatch");
        assert_assignment(&run, &task);
        let id = run.run_id.clone();
        let runtime_attribution: (String, String) = hub.state.store.read(move |db| {
            db.query_row("SELECT adapter_kind, model_id FROM worker_runs WHERE run_id=?1 AND status='running'", [&id], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        assert_eq!(
            runtime_attribution,
            ("codex".into(), "model-at-dispatch".into())
        );
        expect_error(
            evidence_patch(&hub, &task, &moderator.conn_token, &run.run_id).await,
            StatusCode::CONFLICT,
            ErrorCode::ErrRunNotSucceeded,
        )
        .await;
        hub.state
            .store
            .write(|db| {
                db.execute(
                    "UPDATE workers SET adapter_kind='gemini', model_id='model-after-dispatch' WHERE worker_id='peer'",
                    [],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();

        let output = task_result(&task, task.task_revision, "done");
        finish_assignment(&mut peer, &worker, &run, &output).await;
        let confirmed = wait_for_mission_status(&hub, &thread, ThreadStatus::Summarizing).await;
        // Planning, the assignment and the reserved conclusion run.
        assert_eq!(confirmed.thread.summary.used_turns, 3);
        let completed = &confirmed.tasks[0];
        assert_eq!(completed.status, MissionTaskStatus::Done);
        assert_eq!(completed.task_revision, task.task_revision);
        assert_eq!(
            completed.completed_run_id.as_deref(),
            Some(run.run_id.as_str())
        );
        let message = confirmed
            .messages
            .iter()
            .find(|message| message.body_md == output)
            .unwrap();
        assert_eq!(
            completed.result_message_id.as_deref(),
            Some(message.message_id.as_str())
        );
        let id = run.run_id.clone();
        let evidence: (String, String, String, String, String, String) = hub.state.store.read(move |db| {
            db.query_row("SELECT r.status, r.mission_task_outcome, t.completed_by_worker_id,
                 t.completed_adapter_kind, t.completed_model_id, t.completed_at
                 FROM worker_runs r JOIN mission_tasks t ON t.completed_run_id=r.run_id WHERE r.run_id=?1", [&id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        let (status, outcome, worker_id, adapter, model, completed_at) = evidence;
        assert_eq!(
            (status.as_str(), outcome.as_str(), worker_id.as_str()),
            ("succeeded", "done", "peer")
        );
        assert_eq!(adapter, "codex");
        assert_eq!(model, "model-at-dispatch");
        assert!(!completed_at.is_empty());

        finish_assignment(&mut peer, &worker, &run, &output).await;
        let duplicate = hub.detail(&thread).await;
        assert_eq!(duplicate.tasks, confirmed.tasks);
        assert_eq!(
            duplicate
                .messages
                .iter()
                .filter(|message| message.body_md == output)
                .count(),
            1
        );
        let replay: Value = evidence_patch(&hub, &task, &moderator.conn_token, &run.run_id)
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            replay["plan_version"],
            confirmed.thread.summary.plan_version
        );
        assert_eq!(replay["task"]["completed_run_id"], run.run_id);
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_result_requires_a_done_outcome_and_the_assigned_revision() {
        for case in ["blocked", "in_progress", "invalid", "wrong_revision"] {
            let hub = MissionHub::start().await;
            let (mut chair, moderator) = hub.connect("planner", true).await;
            let (mut peer, worker) = hub.connect("peer", false).await;
            let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
            let run = expect_assignment(&mut peer, &task).await;
            let (output, expected) = match case {
                "invalid" => ("No structured result was returned".to_owned(), "invalid"),
                "wrong_revision" => (
                    task_result(&task, task.task_revision + 1, "done"),
                    "invalid",
                ),
                outcome => (task_result(&task, task.task_revision, outcome), outcome),
            };
            finish_assignment(&mut peer, &worker, &run, &output).await;
            assert_eq!(
                recorded_outcome(&hub, &run.run_id).await,
                ("succeeded".into(), expected.into(), task.task_revision)
            );
            let detail = hub.detail(&thread).await;
            let current = &detail.tasks[0];
            assert_ne!(current.status, MissionTaskStatus::Done);
            assert!(current.completed_run_id.is_none());
            match expected {
                "blocked" => assert_eq!(current.status, MissionTaskStatus::Blocked),
                "in_progress" => assert_eq!(current.status, MissionTaskStatus::InProgress),
                _ => assert!(
                    detail
                        .messages
                        .iter()
                        .any(|message| message.sender_type == nexus_protocol::SenderType::System)
                ),
            }
            expect_error(
                evidence_patch(&hub, &task, &moderator.conn_token, &run.run_id).await,
                StatusCode::CONFLICT,
                ErrorCode::ErrRunOutcomeNotDone,
            )
            .await;
            drop((chair, peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn mission_scope_edit_keeps_approval_history_and_rejects_the_old_run_as_evidence() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        let original = hub.detail(&thread).await.thread.summary;
        let run = expect_assignment(&mut peer, &task).await;
        let changed = change_task_scope(&hub, &task).await;
        assert_eq!(changed.task_revision, task.task_revision + 1);
        let awaiting = hub.detail(&thread).await.thread.summary;
        assert_eq!(awaiting.status, ThreadStatus::AwaitingApproval);
        assert_eq!(
            awaiting.approved_plan_version,
            original.approved_plan_version
        );
        assert_eq!(awaiting.approved_by_human_id, original.approved_by_human_id);
        assert_eq!(awaiting.approved_at, original.approved_at);
        assert_eq!(awaiting.plan_version, original.plan_version + 1);
        assert!(hub.timer(&thread).await.0.is_none());

        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        assert_eq!(
            recorded_outcome(&hub, &run.run_id).await,
            ("succeeded".into(), "done".into(), task.task_revision)
        );
        assert_eq!(hub.detail(&thread).await.tasks, vec![changed.clone()]);

        approve_execution(&hub, &thread, awaiting.plan_version).await;
        let replacement = expect_assignment(&mut peer, &changed).await;
        assert_ne!(replacement.run_id, run.run_id);
        expect_error(
            evidence_patch(&hub, &changed, &moderator.conn_token, &run.run_id).await,
            StatusCode::CONFLICT,
            ErrorCode::ErrStaleTaskRevision,
        )
        .await;
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_incomplete_last_regular_turn_exhausts_budget_without_a_retry() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 3).await;
        let run = expect_assignment(&mut peer, &task).await;
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "in_progress"),
        )
        .await;
        let exhausted = wait_for_mission_status(&hub, &thread, ThreadStatus::BudgetExhausted).await;
        assert_eq!(exhausted.thread.summary.used_turns, 2);
        assert_eq!(exhausted.tasks[0].status, MissionTaskStatus::InProgress);
        let executions: u32 = hub.state.store.read(move |db| {
            db.query_row("SELECT COUNT(*) FROM worker_runs WHERE thread_id=?1 AND mission_phase='executing'", [&thread], |row| row.get(0))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        assert_eq!(executions, 1);
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_execution_deadline_archives_the_active_turn_without_marking_done() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 5).await;
        let run = expect_assignment(&mut peer, &task).await;
        let thread_id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET deadline_at='2000-01-01T00:00:00.000Z' WHERE thread_id=?1",
                    [&thread_id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            hub.detail(&thread).await.thread.summary.status,
            ThreadStatus::Executing
        );
        let output = task_result(&task, task.task_revision, "done");
        finish_assignment(&mut peer, &worker, &run, &output).await;
        let timed_out = wait_for_mission_status(&hub, &thread, ThreadStatus::TimedOut).await;
        assert_eq!(timed_out.thread.summary.used_turns, 2);
        assert_ne!(timed_out.tasks[0].status, MissionTaskStatus::Done);
        assert!(timed_out.tasks[0].completed_run_id.is_none());
        assert!(
            timed_out
                .messages
                .iter()
                .any(|message| message.body_md == output)
        );
        assert_eq!(
            recorded_outcome(&hub, &run.run_id).await,
            ("succeeded".into(), "done".into(), task.task_revision)
        );
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn reapproval_revise_or_budget_exhaustion_cancels_the_previous_assignment() {
        for (turns, action, next) in [
            (5, "revise", ThreadStatus::Planning),
            (3, "approve", ThreadStatus::BudgetExhausted),
            (3, "revise", ThreadStatus::BudgetExhausted),
        ] {
            let hub = MissionHub::start().await;
            let (mut chair, moderator) = hub.connect("planner", true).await;
            let (peer, _) = hub.connect("peer", false).await;
            let output = format!(
                "```nexus-plan\n{}\n```",
                json!({"tasks":[{
                    "title":"Check inputs", "description":"Review supplied facts", "assignee_worker_id":"planner"
                }]})
            );
            let (thread, planned) =
                submit_prepared_plan(&hub, &mut chair, &moderator, turns, &output).await;
            let task = &planned.tasks[0];
            approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
            let old_run = expect_assignment(&mut chair, task).await;
            let changed = change_task_scope(&hub, task).await;
            let awaiting = hub.detail(&thread).await.thread.summary;
            assert_eq!(awaiting.status, ThreadStatus::AwaitingApproval);
            hub.request(
                Method::POST,
                &format!("/threads/{thread}/approve"),
                &hub.admin,
                json!({"action":action,"expected_plan_version":awaiting.plan_version}),
            )
            .await
            .error_for_status()
            .unwrap();

            let WorkerServerFrame::DispatchCancel(cancel) = next_worker_frame(&mut chair).await
            else {
                panic!("{action} must cancel the normal execution before sending another plan");
            };
            assert_eq!(cancel.run_id, old_run.run_id);
            assert_eq!(
                cancel.reason,
                nexus_protocol::ws::CancelReason::ThreadCancelled
            );
            let transitioned = hub.detail(&thread).await;
            assert_eq!(transitioned.thread.summary.status, next);
            assert_eq!(
                transitioned.thread.summary.approved_plan_version,
                awaiting.approved_plan_version
            );
            assert_eq!(transitioned.tasks, vec![changed]);
            if next == ThreadStatus::Planning {
                let planning = expect_planning(&mut chair, &thread).await;
                assert_ne!(planning.run_id, old_run.run_id);
            } else {
                assert_eq!(transitioned.thread.summary.used_turns, 2);
                let id = thread.clone();
                let run_count: u32 = hub
                    .state
                    .store
                    .read(move |db| {
                        db.query_row(
                            "SELECT COUNT(*) FROM worker_runs WHERE thread_id=?1",
                            [&id],
                            |row| row.get(0),
                        )
                        .map_err(nexus_core::infra::store::map_sqlite_error)
                    })
                    .await
                    .unwrap();
                assert_eq!(run_count, 2);
            }
            let late = task_result(task, task.task_revision, "done");
            send_worker_frame(
                &mut chair,
                &planning_result(&moderator, &old_run, &late, false),
            )
            .await;
            let WorkerServerFrame::Error(error) = next_worker_frame(&mut chair).await else {
                panic!("expected cancelled run to reject a late result");
            };
            assert_eq!(error.code, ErrorCode::ErrRunCancelled);
            assert!(
                !hub.detail(&thread)
                    .await
                    .messages
                    .iter()
                    .any(|message| message.body_md == late)
            );
            drop((chair, peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn mission_reapproval_rejects_an_empty_checklist() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, _) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        expect_assignment(&mut peer, &task).await;
        hub.request(
            Method::DELETE,
            &format!("/threads/{thread}/tasks"),
            &hub.admin,
            json!({"task_id":task.task_id}),
        )
        .await
        .error_for_status()
        .unwrap();
        let frozen = hub.detail(&thread).await;
        assert_eq!(frozen.thread.summary.status, ThreadStatus::AwaitingApproval);
        assert!(frozen.tasks.is_empty());
        expect_error(hub.request(Method::POST, &format!("/threads/{thread}/approve"), &hub.admin,
            json!({"action":"approve","expected_plan_version":frozen.thread.summary.plan_version})).await,
            StatusCode::BAD_REQUEST, ErrorCode::ErrValidation).await;
        let unchanged = hub.detail(&thread).await;
        assert_eq!(unchanged.thread.summary, frozen.thread.summary);
        assert!(unchanged.tasks.is_empty());
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn autonomous_mission_keeps_its_last_task() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 10, false).await).await;
        let thread = created.thread.summary.thread_id;
        let planning = expect_planning(&mut chair, &thread).await;
        finish_plan(&mut chair, &moderator, &planning, &valid_plan(None)).await;
        let task = hub.detail(&thread).await.tasks.remove(0);
        expect_assignment(&mut peer, &task).await;
        let before = hub.detail(&thread).await;
        expect_error(
            hub.request(
                Method::DELETE,
                &format!("/threads/{thread}/tasks"),
                &hub.admin,
                json!({"task_id":task.task_id}),
            )
            .await,
            StatusCode::BAD_REQUEST,
            ErrorCode::ErrValidation,
        )
        .await;
        let after = hub.detail(&thread).await;
        assert_eq!(after.thread.summary, before.thread.summary);
        assert_eq!(after.tasks, before.tasks);
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn an_existing_empty_execution_pauses_for_plan_repair() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect_mode("peer", WorkerMode::McpOnly, false).await;
        let created = expect_create(hub.create("planner", 10, false).await).await;
        let thread = created.thread.summary.thread_id;
        let planning = expect_planning(&mut chair, &thread).await;
        finish_plan(&mut chair, &moderator, &planning, &valid_plan(None)).await;
        let id = thread.clone();
        hub.state
            .store
            .write(move |tx| {
                tx.execute("DELETE FROM mission_tasks WHERE thread_id=?1", [&id])
                    .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        let paused = wait_for_mission_status(&hub, &thread, ThreadStatus::Paused).await;
        assert!(paused.tasks.is_empty());
        assert!(hub.timer(&thread).await.0.is_none());
        assert_eq!(
            hub.request(
                Method::POST,
                &format!("/threads/{thread}/tasks"),
                &hub.admin,
                json!({"title":"Recover the checklist"})
            )
            .await
            .status(),
            StatusCode::CREATED
        );
        let repaired = hub.detail(&thread).await;
        assert_eq!(repaired.thread.summary.status, ThreadStatus::Paused);
        assert_eq!(repaired.tasks[0].title, "Recover the checklist");
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn cancelled_checklist_entries_do_not_prevent_mission_summary() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, registration) = hub.connect("peer", false).await;
        let output = format!(
            "```nexus-plan\n{}\n```",
            json!({"tasks":[
                {"title":"Check inputs","description":"Review supplied facts","assignee_worker_id":"peer"},
                {"title":"Optional follow-up","assignee_worker_id":"peer"}
            ]})
        );
        let (thread, planned) =
            submit_prepared_plan(&hub, &mut chair, &moderator, 10, &output).await;
        approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
        let run = expect_assignment(&mut peer, &planned.tasks[0]).await;
        for status in ["blocked", "cancelled"] {
            hub.request(
                Method::PATCH,
                &format!("/threads/{thread}/tasks"),
                &hub.admin,
                json!({"task_id":planned.tasks[1].task_id,"status":status}),
            )
            .await
            .error_for_status()
            .unwrap();
            if status == "blocked" {
                finish_assignment(
                    &mut peer,
                    &registration,
                    &run,
                    &task_result(&planned.tasks[0], planned.tasks[0].task_revision, "done"),
                )
                .await;
                assert_eq!(
                    hub.detail(&thread).await.thread.summary.status,
                    ThreadStatus::Executing
                );
            }
        }
        let ready = hub.detail(&thread).await;
        assert_eq!(ready.thread.summary.status, ThreadStatus::Summarizing);
        // Planning, the assignment and the reserved conclusion run.
        assert_eq!(ready.thread.summary.used_turns, 3);
        assert_eq!(ready.tasks[0].status, MissionTaskStatus::Done);
        assert_eq!(ready.tasks[1].status, MissionTaskStatus::Cancelled);
        assert!(ready.tasks[1].completed_run_id.is_none());
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn an_all_cancelled_checklist_reaches_summary_without_completion_evidence() {
        for (mode, queue_behind_ordinary_run) in [
            (WorkerMode::McpOnly, false),
            (WorkerMode::Daemon, true),
            (WorkerMode::Daemon, false),
        ] {
            let hub = MissionHub::start().await;
            let (mut chair, moderator) = hub.connect("planner", true).await;
            let (mut peer, registration) = hub.connect_mode("peer", mode, false).await;
            let ordinary_run = if queue_behind_ordinary_run {
                hub.request(
                    Method::POST,
                    "/rooms/general/messages",
                    &hub.admin,
                    json!({"body_md":"@peer Keep this worker busy"}),
                )
                .await
                .error_for_status()
                .unwrap();
                let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(&mut peer).await
                else {
                    panic!("expected ordinary dispatch");
                };
                Some(run)
            } else {
                None
            };
            let (thread, planned) =
                submit_prepared_plan(&hub, &mut chair, &moderator, 10, &valid_plan(None)).await;
            approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
            let task = &planned.tasks[0];
            let running = if queue_behind_ordinary_run {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let id = thread.clone();
                        let queued: bool = hub.state.store.read(move |db| {
                            db.query_row("SELECT EXISTS(SELECT 1 FROM worker_runs WHERE thread_id=?1 AND mission_phase='executing' AND status='queued')", [&id], |row| row.get(0))
                                .map_err(nexus_core::infra::store::map_sqlite_error)
                        }).await.unwrap();
                        if queued { break; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }).await.expect("mission execution must queue behind the ordinary run");
                None
            } else if mode == WorkerMode::Daemon {
                Some(expect_assignment(&mut peer, task).await)
            } else {
                None
            };
            hub.request(
                Method::PATCH,
                &format!("/threads/{thread}/tasks"),
                &hub.admin,
                json!({"task_id":task.task_id,"status":"cancelled"}),
            )
            .await
            .error_for_status()
            .unwrap();
            if let Some(run) = running {
                assert_eq!(
                    hub.detail(&thread).await.thread.summary.status,
                    ThreadStatus::Executing
                );
                finish_assignment(
                    &mut peer,
                    &registration,
                    &run,
                    &task_result(task, task.task_revision, "done"),
                )
                .await;
                assert_eq!(
                    recorded_outcome(&hub, &run.run_id).await,
                    ("succeeded".into(), "done".into(), task.task_revision)
                );
            }
            let ready = hub.detail(&thread).await;
            assert_eq!(ready.thread.summary.status, ThreadStatus::Summarizing);
            assert_eq!(
                ready.thread.summary.used_turns,
                // The reserved conclusion run counts; an MCP peer never receives an assignment.
                if mode == WorkerMode::Daemon { 3 } else { 2 }
            );
            assert_eq!(ready.tasks[0].status, MissionTaskStatus::Cancelled);
            assert!(ready.tasks[0].completed_run_id.is_none());
            if let Some(run) = ordinary_run {
                finish_assignment(&mut peer, &registration, &run, "Ordinary work is done.").await;
            }
            drop((chair, peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn mission_cancel_during_reapproval_cancels_the_previous_assignment() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        let run = expect_assignment(&mut peer, &task).await;
        let changed = change_task_scope(&hub, &task).await;
        let awaiting = hub.detail(&thread).await.thread.summary;
        assert_eq!(awaiting.status, ThreadStatus::AwaitingApproval);
        hub.request(
            Method::POST,
            &format!("/threads/{thread}/approve"),
            &hub.admin,
            json!({"action":"cancel","expected_plan_version":awaiting.plan_version}),
        )
        .await
        .error_for_status()
        .unwrap();
        let frame = next_worker_frame(&mut peer).await;
        let WorkerServerFrame::DispatchCancel(cancel) = frame else {
            panic!("expected reapproval cancellation of the existing run, got {frame:?}");
        };
        assert_eq!(cancel.run_id, run.run_id);
        assert_eq!(
            cancel.reason,
            nexus_protocol::ws::CancelReason::ThreadCancelled
        );
        let output = task_result(&task, task.task_revision, "done");
        send_worker_frame(&mut peer, &planning_result(&worker, &run, &output, false)).await;
        let frame = next_worker_frame(&mut peer).await;
        let WorkerServerFrame::Error(error) = frame else {
            panic!("expected late result rejection after cancellation, got {frame:?}");
        };
        assert_eq!(error.code, ErrorCode::ErrRunCancelled);
        let cancelled = hub.detail(&thread).await;
        assert_eq!(cancelled.thread.summary.status, ThreadStatus::Cancelled);
        assert_eq!(cancelled.tasks, vec![changed]);
        assert!(
            !cancelled
                .messages
                .iter()
                .any(|message| message.body_md == output)
        );
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_deadline_retires_the_disconnected_assignment_without_dispatching_another() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 10, true).await).await;
        let thread = created.thread.summary.thread_id;
        let planning = expect_planning(&mut chair, &thread).await;
        let plan = json!({"tasks":[
            {"title":"First task","description":"Check the records","assignee_worker_id":"peer"},
            {"title":"Second task","description":"Write the report","assignee_worker_id":"planner"}
        ]});
        finish_plan(
            &mut chair,
            &moderator,
            &planning,
            &format!("```nexus-plan\n{plan}\n```"),
        )
        .await;
        let planned = hub.detail(&thread).await;
        approve_execution(&hub, &thread, planned.thread.summary.plan_version).await;
        let active = expect_assignment(&mut peer, &planned.tasks[0]).await;
        let thread_id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET deadline_at='2000-01-01T00:00:00.000Z' WHERE thread_id=?1",
                    [&thread_id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        peer.close(None).await.unwrap();
        drop(peer);
        let timed_out = wait_for_mission_status(&hub, &thread, ThreadStatus::TimedOut).await;
        assert_eq!(timed_out.thread.summary.used_turns, 2);
        assert_eq!(timed_out.tasks[1].status, MissionTaskStatus::Todo);
        let run_id = active.run_id;
        let status: (String, bool, u32) = hub.state.store.read(move |db| {
            db.query_row("SELECT r.status,
                EXISTS(SELECT 1 FROM workers WHERE worker_id='planner' AND connection_id IS NOT NULL AND status!='offline'),
                (SELECT COUNT(*) FROM worker_runs WHERE thread_id=r.thread_id AND mission_phase='executing')
                FROM worker_runs r WHERE r.run_id=?1", [&run_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        assert!(matches!(status.0.as_str(), "cancelled" | "failed"));
        assert!(status.1, "the moderator must remain connected");
        assert_eq!(status.2, 1);
        drop(chair);
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_creation_enforces_readonly_and_records_plan_approval() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        for require_approval in [false, true] {
            expect_error(
                hub.create("planner", 2, require_approval).await,
                StatusCode::BAD_REQUEST,
                ErrorCode::ErrValidation,
            )
            .await;
        }
        expect_error(
            hub.create("peer", 3, true).await,
            StatusCode::BAD_REQUEST,
            ErrorCode::ErrReadonlyPlanUnsupported,
        )
        .await;

        let created = expect_create(hub.create("planner", 3, true).await).await;
        let thread = created.thread.summary.thread_id;
        assert_eq!(created.thread.summary.status, ThreadStatus::Planning);
        assert_eq!(created.thread.summary.max_turns, 3);
        let run = expect_planning(&mut chair, &thread).await;
        let output = valid_plan(None)
            .replace("```nexus-plan\n", "```nexus-plan \t\n")
            .replace('\n', "\r\n");
        assert!(hub.timer(&thread).await.0.is_some());
        expect_error(
            hub.request(
                Method::POST,
                "/locks/mission-planning/acquire",
                &registration.conn_token,
                json!({}),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanLocked,
        )
        .await;
        send_worker_frame(
            &mut chair,
            &planning_result(&registration, &run, &output, true),
        )
        .await;
        expect_plan_acknowledgement(&mut chair, &run).await;
        let handoff_requested: bool = hub
            .state
            .store
            .read(|db| {
                db.query_row(
                    "SELECT handoff_requested FROM workers WHERE worker_id='planner'",
                    [],
                    |row| row.get(0),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap();
        assert!(!handoff_requested);
        let confirmed = hub.detail(&thread).await;
        finish_plan(&mut chair, &registration, &run, &output).await;
        let detail = hub.detail(&thread).await;
        assert_eq!(
            confirmed.thread.summary.plan_version,
            detail.thread.summary.plan_version
        );
        assert_eq!(confirmed.tasks, detail.tasks);
        assert_eq!(confirmed.messages, detail.messages);
        let summary = detail.thread.summary;
        assert_eq!(summary.status, ThreadStatus::AwaitingApproval);
        assert_eq!(summary.used_turns, 1);
        assert!(summary.approved_plan_version.is_none());
        assert_eq!(detail.tasks.len(), 1);
        assert_eq!(detail.tasks[0].title, "Check inputs");
        assert_eq!(detail.tasks[0].assignee_worker_id.as_deref(), Some("peer"));
        assert_eq!(detail.tasks[0].task_revision, 1);
        let (deadline, remaining) = hub.timer(&thread).await;
        assert!(deadline.is_none());
        assert!(remaining.is_some_and(|seconds| seconds > 0 && seconds <= 120));

        let approve_path = format!("/threads/{thread}/approve");
        let payload = json!({"action": "approve", "expected_plan_version": summary.plan_version});
        expect_error(
            hub.request(
                Method::POST,
                &approve_path,
                &registration.conn_token,
                payload.clone(),
            )
            .await,
            StatusCode::FORBIDDEN,
            ErrorCode::ErrHumanPrivilegeRequired,
        )
        .await;
        let member = hub.other_member().await;
        expect_error(
            hub.request(Method::POST, &approve_path, &member, payload.clone())
                .await,
            StatusCode::FORBIDDEN,
            ErrorCode::ErrForbiddenNotOwnerOrAdmin,
        )
        .await;
        expect_error(
            hub.request(
                Method::POST,
                &approve_path,
                &hub.admin,
                json!({"action":"approve","expected_plan_version":summary.plan_version + 1}),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanVersionMismatch,
        )
        .await;
        let approved: Value = hub
            .request(Method::POST, &approve_path, &hub.admin, payload)
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(approved["thread"]["status"], "executing");
        let summary = hub.detail(&thread).await.thread.summary;
        assert_eq!(summary.status, ThreadStatus::Executing);
        assert_eq!(summary.approved_by_human_id.as_deref(), Some("admin"));
        assert_eq!(summary.approved_plan_version, Some(summary.plan_version));
        assert!(summary.approved_at.is_some());
        assert!(hub.timer(&thread).await.0.is_some());

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn malformed_mission_plan_can_be_repaired_and_frozen_before_approval() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 5, true).await).await;
        let thread = created.thread.summary.thread_id;
        let run = expect_planning(&mut chair, &thread).await;
        let bad_plan = "Planning notes\n```nexus-plan\n{invalid}\n```";
        finish_plan(&mut chair, &registration, &run, bad_plan).await;
        let detail = hub.detail(&thread).await;
        assert_eq!(detail.thread.summary.status, ThreadStatus::Paused);
        assert!(detail.tasks.is_empty());
        assert!(
            detail
                .messages
                .iter()
                .any(|message| message.body_md == bad_plan)
        );
        let timer = hub.timer(&thread).await;
        assert!(timer.0.is_none());
        assert!(timer.1.is_some());

        let tasks_path = format!("/threads/{thread}/tasks");
        expect_error(
            hub.request(
                Method::POST,
                &tasks_path,
                &registration.conn_token,
                json!({"title":"Cannot edit a paused plan"}),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanLocked,
        )
        .await;
        let initial_version = detail.thread.summary.plan_version;
        let added: Value = hub
            .request(
                Method::POST,
                &tasks_path,
                &hub.admin,
                json!({"title":"  Check records  ","assignee_worker_id":"peer","seq":1}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let task: MissionTaskDto = serde_json::from_value(added["task"].clone()).unwrap();
        assert_eq!(added["plan_version"], initial_version + 1);
        assert_eq!(task.task_revision, 1);
        assert_eq!(task.title, "Check records");
        let revised: Value = hub
            .request(
                Method::PATCH,
                &tasks_path,
                &hub.admin,
                json!({"task_id":task.task_id,"description":"Compare with notes","assignee_worker_id":null}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(revised["plan_version"], initial_version + 2);
        let revised: MissionTaskDto = serde_json::from_value(revised["task"].clone()).unwrap();
        assert_eq!(revised.task_revision, 2);
        assert!(revised.assignee_worker_id.is_none());
        let unchanged: Value = hub
            .request(
                Method::PATCH,
                &tasks_path,
                &hub.admin,
                json!({"task_id":task.task_id,"title":"  Check records  ","description":"Compare with notes","assignee_worker_id":null,"seq":1}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(unchanged["plan_version"], initial_version + 2);
        assert_eq!(unchanged["task"], serde_json::to_value(&revised).unwrap());
        let disposable: Value = hub
            .request(
                Method::POST,
                &tasks_path,
                &hub.admin,
                json!({"title":"Draft item"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let removed: Value = hub
            .request(
                Method::DELETE,
                &tasks_path,
                &hub.admin,
                json!({"task_id": disposable["task"]["task_id"]}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let current_version = initial_version + 4;
        assert_eq!(removed["plan_version"], current_version);
        assert_eq!(hub.timer(&thread).await, timer);

        let ready_path = format!("/threads/{thread}/ready-for-approval");
        let member = hub.other_member().await;
        let resume_path = format!("/threads/{thread}/resume");
        let moderator_path = format!("/threads/{thread}/moderator");
        for (method, path, payload) in [
            (Method::POST, &tasks_path, json!({"title":"Not the owner"})),
            (
                Method::PATCH,
                &tasks_path,
                json!({"task_id":task.task_id,"seq":2}),
            ),
            (Method::DELETE, &tasks_path, json!({"task_id":task.task_id})),
            (
                Method::POST,
                &ready_path,
                json!({"expected_plan_version":current_version}),
            ),
            (Method::POST, &resume_path, json!({})),
            (
                Method::PUT,
                &moderator_path,
                json!({"moderator_id":"planner","resume":true}),
            ),
        ] {
            expect_error(
                hub.request(method, path, &member, payload).await,
                StatusCode::FORBIDDEN,
                ErrorCode::ErrForbiddenNotOwnerOrAdmin,
            )
            .await;
        }
        assert_eq!(
            hub.detail(&thread).await.thread.summary.plan_version,
            current_version
        );
        assert_eq!(hub.timer(&thread).await, timer);
        expect_error(
            hub.request(
                Method::POST,
                &ready_path,
                &hub.admin,
                json!({"expected_plan_version": current_version - 1}),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanVersionMismatch,
        )
        .await;
        hub.request(
            Method::POST,
            &ready_path,
            &hub.admin,
            json!({"expected_plan_version": current_version}),
        )
        .await
        .error_for_status()
        .unwrap();
        assert_eq!(hub.timer(&thread).await, timer);
        expect_error(
            hub.request(
                Method::DELETE,
                &tasks_path,
                &hub.admin,
                json!({"task_id":task.task_id}),
            )
            .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrPlanLocked,
        )
        .await;
        let detail = hub.detail(&thread).await;
        assert_eq!(detail.thread.summary.status, ThreadStatus::AwaitingApproval);
        assert_eq!(detail.tasks, vec![revised]);

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_time_limit_boundaries_and_failed_plan_notice() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;

        for seconds in [59, 14_401] {
            expect_error(
                hub.create_with_time_limit("planner", 5, true, seconds)
                    .await,
                StatusCode::BAD_REQUEST,
                ErrorCode::ErrValidation,
            )
            .await;
        }
        for seconds in [60, 14_400] {
            let created = expect_create(
                hub.create_with_time_limit("planner", 5, true, seconds)
                    .await,
            )
            .await;
            let thread = created.thread.summary.thread_id;
            let run = expect_planning(&mut chair, &thread).await;
            let detail = "Planner adapter failed to start";
            send_worker_frame(
                &mut chair,
                &WorkerClientFrame::RunFailed {
                    run_id: run.run_id.clone(),
                    conn_epoch: registration.conn_epoch,
                    generation: run.generation,
                    error_message: detail.to_owned(),
                },
            )
            .await;
            assert!(matches!(
                next_worker_frame(&mut chair).await,
                WorkerServerFrame::RunAcked(ack)
                    if ack.run_id == run.run_id && ack.status == WorkerRunStatus::Failed
            ));
            let paused = hub.detail(&thread).await;
            assert_eq!(paused.thread.summary.status, ThreadStatus::Paused);
            assert_eq!(paused.messages.len(), 1);
            assert_eq!(
                paused.messages[0].sender_type,
                nexus_protocol::SenderType::System
            );
            assert!(paused.messages[0].body_md.contains(detail));
        }

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn only_moderator_worker_may_edit_a_plan_in_progress() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (peer, participant) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 5, true).await).await;
        let thread = created.thread.summary.thread_id;
        let run = expect_planning(&mut chair, &thread).await;
        let path = format!("/threads/{thread}/tasks");

        let added: Value = hub
            .request(
                Method::POST,
                &path,
                &moderator.conn_token,
                json!({"title":"Task"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let task = &added["task"]["task_id"];
        for (method, payload) in [
            (Method::POST, json!({"title":"Not the moderator"})),
            (Method::PATCH, json!({"task_id":task,"seq":2})),
            (Method::DELETE, json!({"task_id":task})),
        ] {
            expect_error(
                hub.request(method, &path, &participant.conn_token, payload)
                    .await,
                StatusCode::FORBIDDEN,
                ErrorCode::ErrNotLeader,
            )
            .await;
        }
        assert_eq!(hub.detail(&thread).await.thread.summary.plan_version, 1);
        let edited: Value = hub
            .request(
                Method::PATCH,
                &path,
                &moderator.conn_token,
                json!({"task_id":task,"title":" New title "}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(edited["plan_version"], 2);
        assert_eq!(edited["task"]["title"], "New title");
        assert_eq!(edited["task"]["task_revision"], 2);
        let removed: Value = hub
            .request(
                Method::DELETE,
                &path,
                &moderator.conn_token,
                json!({"task_id":task}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(removed["plan_version"], 3);
        assert!(hub.detail(&thread).await.tasks.is_empty());
        finish_plan(&mut chair, &moderator, &run, &valid_plan(Some(3))).await;
        assert_eq!(
            hub.detail(&thread).await.thread.summary.status,
            ThreadStatus::AwaitingApproval
        );

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_revision_replans_without_spending_the_reserved_conclusion_turn() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 3, true).await).await;
        let thread = created.thread.summary.thread_id;
        let first = expect_planning(&mut chair, &thread).await;
        let first_id = first.run_id.clone();
        finish_plan(&mut chair, &registration, &first, &valid_plan(None)).await;
        let version = hub.detail(&thread).await.thread.summary.plan_version;
        hub.request(
            Method::POST,
            &format!("/threads/{thread}/approve"),
            &hub.admin,
            json!({"expected_plan_version":version,"action":"revise","note":"Check new records"}),
        )
        .await
        .error_for_status()
        .unwrap();
        let second = expect_planning(&mut chair, &thread).await;
        assert_ne!(first_id, second.run_id);
        assert!(
            second.prompt_md.contains("Check new records")
                || second
                    .recent_context
                    .iter()
                    .any(|message| message.to_string().contains("Check new records"))
        );
        finish_plan(
            &mut chair,
            &registration,
            &second,
            &valid_plan(Some(version)),
        )
        .await;
        let summary = hub.detail(&thread).await.thread.summary;
        assert_eq!(summary.status, ThreadStatus::BudgetExhausted);
        assert_eq!(summary.used_turns, 2);
        assert!(summary.approved_plan_version.is_none());

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn reapproval_preserves_previous_approval_and_completed_tasks() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 5, true).await).await;
        let thread = created.thread.summary.thread_id;
        let first = expect_planning(&mut chair, &thread).await;
        finish_plan(&mut chair, &registration, &first, &valid_plan(None)).await;
        let version = hub.detail(&thread).await.thread.summary.plan_version;
        let approve_path = format!("/threads/{thread}/approve");
        hub.request(
            Method::POST,
            &approve_path,
            &hub.admin,
            json!({"expected_plan_version":version,"action":"approve"}),
        )
        .await
        .error_for_status()
        .unwrap();
        let approved = hub.detail(&thread).await.thread.summary;
        assert_eq!(approved.approved_plan_version, Some(version));
        assert_eq!(approved.approved_by_human_id.as_deref(), Some("admin"));
        assert!(approved.approved_at.is_some());

        // Seed the reapproval checkpoint and completed work that execution will persist.
        let id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET status='awaiting_approval', plan_version=plan_version+1,
                        deadline_at=NULL, remaining_time_sec=120 WHERE thread_id=?1",
                    [&id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                db.execute(
                    "UPDATE mission_tasks SET seq=3, task_revision=7, status='done',
                        completed_by_worker_id='peer', completed_adapter_kind='codex',
                        completed_model_id='seeded-model',
                        completed_at='2026-12-19T03:00:00.000Z' WHERE thread_id=?1",
                    [&id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();

        let completed = hub.detail(&thread).await.tasks.remove(0);
        for (iteration, (action, status)) in [
            ("revise", ThreadStatus::Planning),
            ("revise", ThreadStatus::Planning),
            ("cancel", ThreadStatus::Cancelled),
        ]
        .into_iter()
        .enumerate()
        {
            let version = hub.detail(&thread).await.thread.summary.plan_version;
            hub.request(
                Method::POST,
                &approve_path,
                &hub.admin,
                json!({"expected_plan_version":version,"action":action}),
            )
            .await
            .error_for_status()
            .unwrap();
            let summary = hub.detail(&thread).await.thread.summary;
            assert_eq!(summary.status, status);
            assert_eq!(
                summary.approved_plan_version,
                approved.approved_plan_version
            );
            assert_eq!(summary.approved_by_human_id, approved.approved_by_human_id);
            assert_eq!(summary.approved_at, approved.approved_at);
            if action == "revise" {
                let retry = expect_planning(&mut chair, &thread).await;
                assert!(!retry.prompt_md.contains("seeded-model"));
                let mut tasks = vec![json!({"title":"Check follow-up"})];
                if iteration == 0 {
                    tasks.push(json!({
                        "task_id":completed.task_id,
                        "title":completed.title,
                        "description":completed.description,
                        "assignee_worker_id":completed.assignee_worker_id,
                    }));
                }
                let plan = json!({"expected_plan_version":version,"tasks":tasks});
                let output = format!("```nexus-plan\n{plan}\n```");
                finish_plan(&mut chair, &registration, &retry, &output).await;
                let updated = hub.detail(&thread).await;
                assert_eq!(
                    updated.thread.summary.status,
                    ThreadStatus::AwaitingApproval
                );
                assert_eq!(updated.tasks.len(), 2);
                assert_eq!(updated.tasks[0], completed);
                assert_eq!(updated.tasks[1].title, "Check follow-up");
                assert_eq!(updated.tasks[1].seq, 4);
            }
        }

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn failed_last_regular_plan_turn_exhausts_budget_on_submit_or_resume() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        for action in ["ready-for-approval", "resume"] {
            let created = expect_create(hub.create("planner", 3, true).await).await;
            let thread = created.thread.summary.thread_id;
            let first = expect_planning(&mut chair, &thread).await;
            finish_plan(&mut chair, &registration, &first, &valid_plan(None)).await;
            let version = hub.detail(&thread).await.thread.summary.plan_version;
            hub.request(
                Method::POST,
                &format!("/threads/{thread}/approve"),
                &hub.admin,
                json!({"expected_plan_version":version,"action":"revise"}),
            )
            .await
            .error_for_status()
            .unwrap();
            let second = expect_planning(&mut chair, &thread).await;
            finish_plan(&mut chair, &registration, &second, "Invalid second plan").await;
            let detail = hub.detail(&thread).await;
            assert_eq!(detail.thread.summary.status, ThreadStatus::Paused);
            assert_eq!(detail.thread.summary.used_turns, 2);
            let payload = if action == "ready-for-approval" {
                json!({"expected_plan_version":version})
            } else {
                json!({})
            };
            hub.request(
                Method::POST,
                &format!("/threads/{thread}/{action}"),
                &hub.admin,
                payload,
            )
            .await
            .error_for_status()
            .unwrap();
            let exhausted = hub.detail(&thread).await;
            assert_eq!(
                exhausted.thread.summary.status,
                ThreadStatus::BudgetExhausted
            );
            assert_eq!(exhausted.thread.summary.used_turns, 2);
            assert_eq!(hub.timer(&thread).await, (None, None));
        }

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn autonomous_plan_skips_approval_and_pending_plan_can_be_cancelled() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        for approval in [false, true] {
            let created = expect_create(hub.create("planner", 5, approval).await).await;
            let thread = created.thread.summary.thread_id;
            let run = expect_planning(&mut chair, &thread).await;
            finish_plan(&mut chair, &registration, &run, &valid_plan(None)).await;
            let mut summary = hub.detail(&thread).await.thread.summary;
            if approval {
                assert_eq!(summary.status, ThreadStatus::AwaitingApproval);
                hub.request(
                    Method::POST,
                    &format!("/threads/{thread}/approve"),
                    &hub.admin,
                    json!({"expected_plan_version":summary.plan_version,"action":"cancel"}),
                )
                .await
                .error_for_status()
                .unwrap();
                summary = hub.detail(&thread).await.thread.summary;
                assert_eq!(summary.status, ThreadStatus::Cancelled);
                assert!(hub.timer(&thread).await.0.is_none());
            } else {
                assert_eq!(summary.status, ThreadStatus::Executing);
                assert!(hub.timer(&thread).await.0.is_some());
            }
            assert!(summary.approved_plan_version.is_none());
            assert!(summary.approved_by_human_id.is_none());
        }
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn disconnected_mission_moderator_can_be_replaced_and_planning_resumes() {
        let hub = MissionHub::start().await;
        let (mut chair, _) = hub.connect("planner", true).await;
        let (mut peer, registration) = hub.connect("peer", true).await;
        let created = expect_create(hub.create("planner", 5, true).await).await;
        let thread = created.thread.summary.thread_id;
        let abandoned = expect_planning(&mut chair, &thread).await;
        chair.close(None).await.unwrap();
        drop(chair);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if hub.detail(&thread).await.thread.summary.status == ThreadStatus::Paused {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("disconnected moderator's mission should pause");
        assert!(hub.timer(&thread).await.0.is_none());

        hub.request(
            Method::PUT,
            &format!("/threads/{thread}/moderator"),
            &hub.admin,
            json!({"moderator_id":"peer","resume":true}),
        )
        .await
        .error_for_status()
        .unwrap();
        let retry = expect_planning(&mut peer, &thread).await;
        assert_ne!(retry.run_id, abandoned.run_id);
        assert!(hub.timer(&thread).await.0.is_some());
        finish_plan(&mut peer, &registration, &retry, &valid_plan(None)).await;
        let summary = hub.detail(&thread).await.thread.summary;
        assert_eq!(summary.status, ThreadStatus::AwaitingApproval);
        assert_eq!(summary.moderator_id.as_deref(), Some("peer"));
        assert_eq!(summary.used_turns, 2);

        drop(peer);
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_planning_deadline_cancels_the_run_and_discards_a_late_plan() {
        use nexus_protocol::ws::CancelReason;

        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create_with_time_limit("planner", 5, true, 60).await).await;
        let thread = created.thread.summary.thread_id;
        let run = expect_planning(&mut chair, &thread).await;
        let id = thread.clone();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    "UPDATE threads SET deadline_at='2000-01-01T00:00:00.000Z' WHERE thread_id=?1",
                    [id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        let frame = next_worker_frame(&mut chair).await;
        let WorkerServerFrame::DispatchCancel(cancel) = frame else {
            panic!("expected timed-out planning cancellation, got {frame:?}");
        };
        assert_eq!(cancel.run_id, run.run_id);
        assert_eq!(cancel.reason, CancelReason::Timeout);
        let output = valid_plan(None);
        send_worker_frame(
            &mut chair,
            &planning_result(&registration, &run, &output, false),
        )
        .await;
        let frame = next_worker_frame(&mut chair).await;
        let WorkerServerFrame::Error(error) = frame else {
            panic!("expected late planning result rejection, got {frame:?}");
        };
        assert_eq!(error.code, ErrorCode::ErrRunCancelled);
        let detail = hub.detail(&thread).await;
        assert_eq!(detail.thread.summary.status, ThreadStatus::TimedOut);
        assert!(detail.tasks.is_empty());
        assert!(
            detail
                .messages
                .iter()
                .all(|message| message.body_md != output)
        );

        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn stale_worker_plan_cannot_replace_a_concurrent_human_edit() {
        let hub = MissionHub::start().await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let (peer, _) = hub.connect("peer", false).await;
        let created = expect_create(hub.create("planner", 5, true).await).await;
        let initial_version = created.thread.summary.plan_version;
        let thread = created.thread.summary.thread_id;
        let run = expect_planning(&mut chair, &thread).await;
        let added: Value = hub
            .request(
                Method::POST,
                &format!("/threads/{thread}/tasks"),
                &hub.admin,
                json!({"title":"Keep the owner's manual task"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let task: MissionTaskDto = serde_json::from_value(added["task"].clone()).unwrap();
        finish_plan(
            &mut chair,
            &registration,
            &run,
            &valid_plan(Some(initial_version)),
        )
        .await;
        let detail = hub.detail(&thread).await;
        assert_eq!(detail.thread.summary.status, ThreadStatus::Paused);
        assert_eq!(detail.thread.summary.plan_version, initial_version + 1);
        assert_eq!(detail.tasks, vec![task]);

        drop((chair, peer));
        hub.finish().await;
    }

    struct Summarizing {
        thread: String,
        chair: WorkerSocket,
        moderator: WorkerRegisteredPayload,
        peer: WorkerSocket,
        run: DispatchRequestPayload,
    }

    async fn expect_summary(socket: &mut WorkerSocket, thread: &str) -> DispatchRequestPayload {
        let frame = next_worker_frame(socket).await;
        let WorkerServerFrame::DispatchRequest(run) = frame else {
            panic!("expected the conclusion run, got {frame:?}");
        };
        assert_eq!(run.thread_id.as_deref(), Some(thread));
        assert_eq!(run.trigger_kind, RunTriggerKind::Mission);
        assert_eq!(run.mission_phase, Some(MissionPhase::Summarizing));
        assert_eq!(run.execution_mode, ExecutionMode::Normal);
        assert!(run.mission_task_id.is_none());
        assert!(run.mission_task_revision.is_none());
        assert!(run.prompt_md.contains("nexus-conclude"));
        assert!(run.prompt_md.contains("Check inputs"));
        run
    }

    fn conclusion_output() -> String {
        let data = json!({
            "summary_md": "Checked the facts",
            "consensus_md": "No disagreement",
            "conclusion_md": "Process approved",
        });
        format!("Final notes\n```nexus-conclude\n{data}\n```")
    }

    /// Completes the only checklist task so the chair holds the reserved conclusion run.
    async fn reach_summary(hub: &MissionHub, turns: u32) -> Summarizing {
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, peer_registration) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(hub, &mut chair, &moderator, turns).await;
        let run = expect_assignment(&mut peer, &task).await;
        finish_assignment(
            &mut peer,
            &peer_registration,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        let run = expect_summary(&mut chair, &thread).await;
        Summarizing {
            thread,
            chair,
            moderator,
            peer,
            run,
        }
    }

    struct Conclusion {
        pin: Option<String>,
        pin_kind: Option<String>,
        fallback: bool,
        /// `(status, result_message_id, error_message)` of every conclusion run.
        runs: Vec<(String, Option<String>, Option<String>)>,
        conclusion_messages: u32,
    }

    async fn conclusion(hub: &MissionHub, thread: &str) -> Conclusion {
        let id = thread.to_owned();
        hub.state
            .store
            .read(move |db| {
                let map = nexus_core::infra::store::map_sqlite_error;
                let (pin, fallback): (Option<String>, bool) = db
                    .query_row(
                        "SELECT conclusion_message_id, conclusion_fallback FROM threads WHERE thread_id=?1",
                        [&id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(map)?;
                let pin_kind = match &pin {
                    Some(pin) => db
                        .query_row("SELECT kind FROM messages WHERE message_id=?1", [pin], |row| {
                            row.get::<_, String>(0)
                        })
                        .optional()
                        .map_err(map)?,
                    None => None,
                };
                let runs = db
                    .prepare(
                        "SELECT status, result_message_id, error_message FROM worker_runs
                         WHERE thread_id=?1 AND mission_phase='summarizing' ORDER BY rowid",
                    )
                    .map_err(map)?
                    .query_map([&id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .map_err(map)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(map)?;
                let conclusion_messages = db
                    .query_row(
                        "SELECT COUNT(*) FROM messages WHERE thread_id=?1 AND kind='conclusion'",
                        [&id],
                        |row| row.get(0),
                    )
                    .map_err(map)?;
                Ok(Conclusion {
                    pin,
                    pin_kind,
                    fallback,
                    runs,
                    conclusion_messages,
                })
            })
            .await
            .unwrap()
    }

    async fn write_thread(hub: &MissionHub, thread: &str, set: &'static str) {
        let id = thread.to_owned();
        hub.state
            .store
            .write(move |db| {
                db.execute(
                    &format!("UPDATE threads SET {set} WHERE thread_id=?1"),
                    [&id],
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// A late chair result must be rejected without storing anything.
    async fn expect_late_result_rejected(
        socket: &mut WorkerSocket,
        registration: &WorkerRegisteredPayload,
        run: &DispatchRequestPayload,
    ) {
        send_worker_frame(
            socket,
            &planning_result(registration, run, &conclusion_output(), false),
        )
        .await;
        loop {
            match next_worker_frame(socket).await {
                WorkerServerFrame::DispatchCancel(_) => continue,
                WorkerServerFrame::Error(error) => {
                    assert_eq!(error.code, ErrorCode::ErrRunCancelled);
                    break;
                }
                other => panic!("expected cancellation error, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn mission_conclusion_is_one_message_shared_by_the_run_and_the_thread() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 3).await;
        let before = hub.detail(&ready.thread).await;
        assert_eq!(before.thread.summary.status, ThreadStatus::Summarizing);
        // Planning, one execution and the reserved conclusion consume the whole budget.
        assert_eq!(before.thread.summary.used_turns, 3);
        assert_eq!(before.thread.summary.max_turns, 3);
        let pending = before.thread.summary.debate.as_ref().unwrap();
        assert!(pending.summary_deadline_at.is_some());
        assert!(pending.conclusion_message_id.is_none());
        assert_eq!(
            conclusion(&hub, &ready.thread).await.runs.len(),
            1,
            "exactly one conclusion run is reserved"
        );

        let output = conclusion_output();
        finish_assignment(&mut ready.chair, &ready.moderator, &ready.run, &output).await;
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        let info = done.thread.summary.debate.as_ref().unwrap();
        assert!(!info.conclusion_fallback);
        assert!(info.conclusion_message_id.is_some());
        let pin = info.conclusion_message_id.clone().unwrap();
        assert_eq!(done.thread.summary.used_turns, 3);
        let row = conclusion(&hub, &ready.thread).await;
        assert_eq!(row.pin.as_deref(), Some(pin.as_str()));
        assert_eq!(row.pin_kind.as_deref(), Some("conclusion"));
        assert!(!row.fallback);
        assert_eq!(
            row.runs,
            vec![("succeeded".to_owned(), Some(pin.clone()), None)]
        );
        let message = done
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(message.body_md.starts_with("## Summary\nChecked the facts"));
        assert!(message.body_md.contains("No disagreement"));
        assert!(message.body_md.contains("Process approved"));
        assert!(
            done.messages
                .iter()
                .all(|message| !message.body_md.contains("nexus-conclude"))
        );
        assert_eq!(done.tasks[0].status, MissionTaskStatus::Done);
        assert_eq!(hub.timer(&ready.thread).await.0, None);

        // A duplicate delivery of the same result is acknowledged without a second conclusion.
        finish_assignment(&mut ready.chair, &ready.moderator, &ready.run, &output).await;
        let after = hub.detail(&ready.thread).await;
        assert_eq!(after.messages.len(), done.messages.len());
        assert_eq!(conclusion(&hub, &ready.thread).await.conclusion_messages, 1);
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn unstructured_chair_conclusion_is_kept_as_a_hub_fallback() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        let raw = "The checklist went fine, but this reply has no fenced block.";
        finish_assignment(&mut ready.chair, &ready.moderator, &ready.run, raw).await;
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        let info = done.thread.summary.debate.as_ref().unwrap();
        assert!(info.conclusion_fallback);
        let pin = info.conclusion_message_id.clone().unwrap();
        let message = done
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(
            message
                .body_md
                .starts_with("Warning: unstructured moderator response.")
        );
        assert!(message.body_md.ends_with(raw));
        let row = conclusion(&hub, &ready.thread).await;
        assert_eq!(row.runs, vec![("succeeded".to_owned(), Some(pin), None)]);
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn disconnected_chair_gets_one_hub_fallback_conclusion() {
        let hub = MissionHub::start().await;
        let ready = reach_summary(&hub, 10).await;
        drop(ready.chair);
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        let row = conclusion(&hub, &ready.thread).await;
        assert_eq!(row.pin_kind.as_deref(), Some("conclusion"));
        assert!(row.fallback);
        assert_eq!(row.conclusion_messages, 1);
        assert_eq!(row.runs.len(), 1, "the used slot is never called again");
        assert!(matches!(row.runs[0].0.as_str(), "failed" | "cancelled"));
        assert!(row.runs[0].1.is_none());
        let pin = row.pin.unwrap();
        let message = done
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(
            message
                .body_md
                .starts_with("Warning: moderator unavailable")
        );
        assert!(
            message
                .body_md
                .contains("1 of 1 checklist tasks are complete.")
        );
        assert!(message.body_md.contains("- [done] Check inputs"));
        drop(ready.peer);
        hub.finish().await;
    }

    #[tokio::test]
    async fn conclusion_slot_overrun_falls_back_and_discards_the_late_answer() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        write_thread(&hub, &ready.thread, "updated_at='2000-01-01T00:00:00.000Z'").await;
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        expect_late_result_rejected(&mut ready.chair, &ready.moderator, &ready.run).await;
        let row = conclusion(&hub, &ready.thread).await;
        assert!(row.fallback);
        assert_eq!(
            row.runs,
            vec![("cancelled".to_owned(), None, Some("timeout".to_owned()))]
        );
        let after = hub.detail(&ready.thread).await;
        assert_eq!(after.messages.len(), done.messages.len());
        assert!(
            after
                .messages
                .iter()
                .all(|message| !message.body_md.contains("Process approved"))
        );
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn deadline_during_summary_times_out_and_discards_the_late_conclusion() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        write_thread(
            &hub,
            &ready.thread,
            "deadline_at='2000-01-01T00:00:00.000Z'",
        )
        .await;
        let timed_out = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::TimedOut).await;
        let info = timed_out.thread.summary.debate.as_ref().unwrap();
        assert!(info.conclusion_message_id.is_none());
        assert!(!info.conclusion_fallback);
        expect_late_result_rejected(&mut ready.chair, &ready.moderator, &ready.run).await;
        let row = conclusion(&hub, &ready.thread).await;
        assert!(row.pin.is_none());
        assert_eq!(row.conclusion_messages, 0);
        assert_eq!(
            row.runs,
            vec![("cancelled".to_owned(), None, Some("timeout".to_owned()))]
        );
        let after = hub.detail(&ready.thread).await;
        assert!(
            after
                .messages
                .iter()
                .any(|message| message.body_md.contains("reached its time limit"))
        );
        assert!(
            after
                .messages
                .iter()
                .all(|message| !message.body_md.contains("Process approved"))
        );
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn kill_switch_during_summary_cancels_without_a_fallback() {
        let hub = MissionHub::start().await;
        let ready = reach_summary(&hub, 10).await;
        hub.state
            .dispatch
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: None,
                },
            )
            .await
            .unwrap();
        // Even a passed slot or deadline cannot turn the cancelled mission into a conclusion.
        write_thread(&hub, &ready.thread, "updated_at='2000-01-01T00:00:00.000Z'").await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        let cancelled = hub.detail(&ready.thread).await;
        assert_eq!(cancelled.thread.summary.status, ThreadStatus::Cancelled);
        // While the Kill Switch is on, no conclusion is accepted; afterwards a late one is discarded.
        let path = format!("/threads/{}/conclude", ready.thread);
        let late = json!({"summary_md":"Reviewed","conclusion_md":"Too late"});
        expect_error(
            hub.request(Method::POST, &path, &hub.admin, late.clone())
                .await,
            StatusCode::CONFLICT,
            ErrorCode::ErrKillSwitchActive,
        )
        .await;
        hub.state
            .store
            .write(|db| {
                db.execute("UPDATE rooms SET kill_switch=0", [])
                    .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        let discarded: ThreadSummary = hub
            .request(Method::POST, &path, &hub.admin, late)
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(discarded.status, ThreadStatus::Cancelled);
        assert!(discarded.debate.unwrap().conclusion_message_id.is_none());
        let row = conclusion(&hub, &ready.thread).await;
        assert!(row.pin.is_none());
        assert_eq!(row.conclusion_messages, 0);
        assert_eq!(row.runs.len(), 1);
        assert_eq!(row.runs[0].0, "cancelled");
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn rest_conclude_accepts_only_the_chair_in_summarizing_and_is_idempotent() {
        let hub = MissionHub::start().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
        let path = format!("/threads/{thread}/conclude");
        let body =
            json!({"summary_md":"Checked","consensus_md":"Agreed","conclusion_md":"Ship it"});

        // The mission is still executing, so no conclusion is accepted yet.
        let run = expect_assignment(&mut peer, &task).await;
        for token in [&hub.admin, &moderator.conn_token] {
            expect_error(
                hub.request(Method::POST, &path, token, body.clone()).await,
                StatusCode::CONFLICT,
                ErrorCode::ErrPlanLocked,
            )
            .await;
        }
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        let summary_run = expect_summary(&mut chair, &thread).await;

        let member = hub.other_member().await;
        expect_error(
            hub.request(Method::POST, &path, &member, body.clone())
                .await,
            StatusCode::FORBIDDEN,
            ErrorCode::ErrForbiddenNotOwnerOrAdmin,
        )
        .await;
        expect_error(
            hub.request(Method::POST, &path, &worker.conn_token, body.clone())
                .await,
            StatusCode::FORBIDDEN,
            ErrorCode::ErrNotLeader,
        )
        .await;
        for incomplete in [json!({}), json!({"summary_md":"Checked"})] {
            let response = hub
                .request(Method::POST, &path, &moderator.conn_token, incomplete)
                .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let error: ErrorEnvelope = response.json().await.unwrap();
            assert_eq!(error.error.code, ErrorCode::ErrValidation);
            assert!(error.error.message.contains("summary_md and conclusion_md"));
            assert!(!error.error.message.contains("empty request"));
        }
        assert_eq!(
            hub.detail(&thread).await.thread.summary.status,
            ThreadStatus::Summarizing
        );

        let session_before = worker_session(&hub, "planner").await;
        let first: ThreadSummary = hub
            .request(Method::POST, &path, &moderator.conn_token, body.clone())
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(first.status, ThreadStatus::Completed);
        let info = first.debate.as_ref().unwrap();
        assert!(!info.conclusion_fallback);
        let pin = info.conclusion_message_id.clone().unwrap();

        // A repeated or competing submission returns the first committed conclusion.
        let other = json!({"summary_md":"Other","conclusion_md":"Different"});
        for (token, payload) in [(&moderator.conn_token, other.clone()), (&hub.admin, other)] {
            let again: ThreadSummary = hub
                .request(Method::POST, &path, token, payload)
                .await
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(again.status, ThreadStatus::Completed);
            assert_eq!(
                again.debate.unwrap().conclusion_message_id.as_deref(),
                Some(pin.as_str())
            );
        }
        let row = conclusion(&hub, &thread).await;
        assert_eq!(row.pin.as_deref(), Some(pin.as_str()));
        assert_eq!(row.pin_kind.as_deref(), Some("conclusion"));
        assert_eq!(row.conclusion_messages, 1);
        // The chair's own run was never answered, so it is closed as cancelled, not succeeded.
        assert_eq!(
            row.runs,
            vec![(
                "cancelled".to_owned(),
                None,
                Some("mission_concluded".to_owned())
            )]
        );

        // The daemon is told to stop the run it can no longer complete.
        let WorkerServerFrame::DispatchCancel(cancel) = next_worker_frame(&mut chair).await else {
            panic!("expected a dispatch.cancel for the conclusion run");
        };
        assert_eq!(cancel.run_id, summary_run.run_id);

        // Its late answer, carrying new session state, is rejected and changes nothing.
        let detail = hub.detail(&thread).await;
        send_worker_frame(
            &mut chair,
            &WorkerClientFrame::RunCompleted(RunCompletedPayload {
                run_id: summary_run.run_id.clone(),
                conn_epoch: moderator.conn_epoch,
                generation: summary_run.generation,
                final_text: conclusion_output(),
                reasoning_text: None,
                session_handle: Some("late-session-handle".to_owned()),
                usage: None,
                context_pct: Some(77.0),
                context_metric_kind: None,
                request_handoff: false,
            }),
        )
        .await;
        loop {
            match next_worker_frame(&mut chair).await {
                WorkerServerFrame::Error(error) => {
                    assert_eq!(error.code, ErrorCode::ErrRunCancelled);
                    break;
                }
                WorkerServerFrame::RunAcked(ack) => {
                    panic!("a late result must not be acknowledged: {ack:?}")
                }
                _ => {}
            }
        }
        assert_eq!(worker_session(&hub, "planner").await, session_before);
        assert_eq!(
            hub.detail(&thread).await.messages.len(),
            detail.messages.len()
        );
        assert_eq!(conclusion(&hub, &thread).await.conclusion_messages, 1);
        let message = detail
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(message.body_md.contains("Ship it"));
        assert_eq!(message.sender_id, "planner");
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn human_conclusion_cancels_the_pending_chair_run() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        let path = format!("/threads/{}/conclude", ready.thread);
        let summary: ThreadSummary = hub
            .request(
                Method::POST,
                &path,
                &hub.admin,
                json!({"summary_md":"Reviewed","conclusion_md":"Owner decision"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summary.status, ThreadStatus::Completed);
        let row = conclusion(&hub, &ready.thread).await;
        assert!(!row.fallback);
        assert_eq!(
            row.runs,
            vec![(
                "cancelled".to_owned(),
                None,
                Some("mission_concluded".to_owned())
            )]
        );
        expect_late_result_rejected(&mut ready.chair, &ready.moderator, &ready.run).await;
        let detail = hub.detail(&ready.thread).await;
        let pin = row.pin.unwrap();
        let message = detail
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert_eq!(message.sender_id, "admin");
        assert!(message.body_md.contains("Owner decision"));
        assert_eq!(conclusion(&hub, &ready.thread).await.conclusion_messages, 1);
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn chair_without_a_daemon_connection_concludes_through_rest_or_falls_back() {
        for chair_concludes in [true, false] {
            let hub = MissionHub::start().await;
            let (mut chair, moderator) = hub.connect("planner", true).await;
            let (mut peer, worker) = hub.connect("peer", false).await;
            let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
            let run = expect_assignment(&mut peer, &task).await;
            hub.state
                .store
                .write(|db| {
                    db.execute(
                        "UPDATE workers SET mode='mcp_only' WHERE worker_id='planner'",
                        [],
                    )
                    .map_err(nexus_core::infra::store::map_sqlite_error)?;
                    Ok(())
                })
                .await
                .unwrap();
            finish_assignment(
                &mut peer,
                &worker,
                &run,
                &task_result(&task, task.task_revision, "done"),
            )
            .await;
            let waiting = wait_for_mission_status(&hub, &thread, ThreadStatus::Summarizing).await;
            // Nothing can be dispatched, but the reserved conclusion turn is still spent.
            assert_eq!(waiting.thread.summary.used_turns, 3);
            assert!(conclusion(&hub, &thread).await.runs.is_empty());
            tokio::time::sleep(Duration::from_millis(600)).await;
            assert_eq!(
                hub.detail(&thread).await.thread.summary.status,
                ThreadStatus::Summarizing
            );
            if chair_concludes {
                hub.request(
                    Method::POST,
                    &format!("/threads/{thread}/conclude"),
                    &moderator.conn_token,
                    json!({"summary_md":"Checked","conclusion_md":"Done over MCP"}),
                )
                .await
                .error_for_status()
                .unwrap();
            } else {
                write_thread(&hub, &thread, "updated_at='2000-01-01T00:00:00.000Z'").await;
            }
            let done = wait_for_mission_status(&hub, &thread, ThreadStatus::Completed).await;
            assert_eq!(
                done.thread.summary.debate.unwrap().conclusion_fallback,
                !chair_concludes
            );
            assert!(conclusion(&hub, &thread).await.runs.is_empty());
            drop((chair, peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn used_conclusion_slot_is_not_called_again_after_a_hub_restart() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        let recovered = hub
            .state
            .store
            .recover_on_boot(chrono::Utc::now())
            .await
            .unwrap();
        assert!(recovered.cancelled_runs >= 1);
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        let row = conclusion(&hub, &ready.thread).await;
        assert_eq!(row.runs.len(), 1);
        assert_eq!(row.runs[0].0, "cancelled");
        assert_eq!(row.conclusion_messages, 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(400), ready.chair.next())
                .await
                .is_err(),
            "the chair must not receive another conclusion call"
        );
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }
    async fn summary_run_id(hub: &MissionHub, thread: &str) -> String {
        let id = thread.to_owned();
        hub.state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT run_id FROM worker_runs WHERE thread_id=?1 AND mission_phase='summarizing'",
                    [&id],
                    |row| row.get(0),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap()
    }

    /// Stops the background timers and waits for an in-flight tick to finish.
    async fn pause_timers(hub: &MissionHub) {
        hub.state.orchestrator.pause_timers_for_test(true);
        tokio::time::sleep(Duration::from_millis(400)).await;
    }

    const PAST_DEADLINE: &str = "deadline_at='2000-01-01T00:00:00.000Z'";
    const PAST_SLOT: &str = "updated_at='2000-01-01T00:00:00.000Z'";

    #[tokio::test]
    async fn receive_guard_rejects_a_late_conclusion_while_the_run_is_still_running() {
        for (expired, outcome) in [
            (PAST_DEADLINE, ThreadStatus::TimedOut),
            (PAST_SLOT, ThreadStatus::Completed),
        ] {
            let hub = MissionHub::start().await;
            let mut ready = reach_summary(&hub, 10).await;
            pause_timers(&hub).await;
            write_thread(&hub, &ready.thread, expired).await;
            expect_late_result_rejected(&mut ready.chair, &ready.moderator, &ready.run).await;
            // Only the guard acted: the timer has not touched the run or the thread.
            let row = conclusion(&hub, &ready.thread).await;
            assert_eq!(row.runs, vec![("running".to_owned(), None, None)]);
            assert!(row.pin.is_none());
            assert_eq!(row.conclusion_messages, 0);
            assert_eq!(
                hub.detail(&ready.thread).await.thread.summary.status,
                ThreadStatus::Summarizing
            );
            hub.state.orchestrator.pause_timers_for_test(false);
            wait_for_mission_status(&hub, &ready.thread, outcome).await;
            drop((ready.chair, ready.peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn send_guard_never_dispatches_an_expired_conclusion_run() {
        for (expired, outcome) in [
            (PAST_DEADLINE, ThreadStatus::TimedOut),
            (PAST_SLOT, ThreadStatus::Completed),
        ] {
            let hub = MissionHub::start().await;
            let (mut chair, moderator) = hub.connect("planner", true).await;
            let (mut peer, worker) = hub.connect("peer", false).await;
            let (thread, task) = plan_approved_task(&hub, &mut chair, &moderator, 10).await;
            let assignment = expect_assignment(&mut peer, &task).await;
            // Keep the chair busy so the conclusion run waits in the queue.
            hub.request(
                Method::POST,
                "/rooms/general/messages",
                &hub.admin,
                json!({"body_md":"@planner Keep the chair busy"}),
            )
            .await
            .error_for_status()
            .unwrap();
            let WorkerServerFrame::DispatchRequest(ordinary) = next_worker_frame(&mut chair).await
            else {
                panic!("expected the ordinary run");
            };
            finish_assignment(
                &mut peer,
                &worker,
                &assignment,
                &task_result(&task, task.task_revision, "done"),
            )
            .await;
            wait_for_mission_status(&hub, &thread, ThreadStatus::Summarizing).await;
            assert_eq!(
                conclusion(&hub, &thread).await.runs,
                vec![("queued".to_owned(), None, None)]
            );

            pause_timers(&hub).await;
            write_thread(&hub, &thread, expired).await;
            finish_assignment(&mut chair, &moderator, &ordinary, "Ordinary work is done.").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(500), chair.next())
                    .await
                    .is_err(),
                "an expired conclusion run must not be sent"
            );
            let run = summary_run_id(&hub, &thread).await;
            assert_eq!(
                hub.state
                    .worker
                    .dispatch_queued_run("planner", &run)
                    .await
                    .unwrap(),
                nexus_core::service::dispatch::DispatchStartOutcome::SkippedNotQueued
            );
            assert_eq!(
                conclusion(&hub, &thread).await.runs,
                vec![("queued".to_owned(), None, None)]
            );
            hub.state.orchestrator.pause_timers_for_test(false);
            wait_for_mission_status(&hub, &thread, outcome).await;
            assert_eq!(conclusion(&hub, &thread).await.runs[0].0, "cancelled");
            drop((chair, peer));
            hub.finish().await;
        }
    }

    #[tokio::test]
    async fn kill_switch_flag_blocks_rest_conclusion_but_not_the_deadline() {
        let hub = MissionHub::start().await;
        let ready = reach_summary(&hub, 10).await;
        hub.state
            .store
            .write(|db| {
                db.execute("UPDATE rooms SET kill_switch=1 WHERE room_id='general'", [])
                    .map_err(nexus_core::infra::store::map_sqlite_error)?;
                Ok(())
            })
            .await
            .unwrap();
        let path = format!("/threads/{}/conclude", ready.thread);
        for token in [&hub.admin, &ready.moderator.conn_token] {
            expect_error(
                hub.request(
                    Method::POST,
                    &path,
                    token,
                    json!({"summary_md":"Reviewed","conclusion_md":"Too late"}),
                )
                .await,
                StatusCode::CONFLICT,
                ErrorCode::ErrKillSwitchActive,
            )
            .await;
        }
        // The Kill Switch suppresses the fallback, so the slot alone cannot end the mission.
        write_thread(&hub, &ready.thread, PAST_SLOT).await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            hub.detail(&ready.thread).await.thread.summary.status,
            ThreadStatus::Summarizing
        );
        // The absolute deadline still ends it.
        write_thread(&hub, &ready.thread, PAST_DEADLINE).await;
        wait_for_mission_status(&hub, &ready.thread, ThreadStatus::TimedOut).await;
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    /// The hub's committed session state for `worker`: `(session handle, turns in generation)`.
    async fn worker_session(hub: &MissionHub, worker: &str) -> (Option<String>, i64) {
        let worker = worker.to_owned();
        hub.state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT active_session_handle, turn_count_in_gen FROM workers WHERE worker_id=?1",
                    [&worker],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap()
    }

    /// Completes the last task while the chair is disconnected, so the mission enters
    /// `summarizing` without a dispatchable chair, then lets the timer run for a while.
    async fn summary_without_chair(hub: &MissionHub) -> (String, WorkerSocket) {
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let (thread, task) = plan_approved_task(hub, &mut chair, &moderator, 10).await;
        let run = expect_assignment(&mut peer, &task).await;
        pause_timers(hub).await;
        drop(chair);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let offline: bool = hub
                    .state
                    .store
                    .read(|db| {
                        db.query_row(
                            "SELECT status='offline' FROM workers WHERE worker_id='planner'",
                            [],
                            |row| row.get(0),
                        )
                        .map_err(nexus_core::infra::store::map_sqlite_error)
                    })
                    .await
                    .unwrap();
                if offline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the chair must be detected as offline");
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        let waiting = wait_for_mission_status(hub, &thread, ThreadStatus::Summarizing).await;
        // The reserved turn is spent on entry even though no run could be reserved.
        assert_eq!(waiting.thread.summary.used_turns, 3);
        assert!(conclusion(hub, &thread).await.runs.is_empty());
        hub.state.orchestrator.pause_timers_for_test(false);
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            hub.detail(&thread).await.thread.summary.status,
            ThreadStatus::Summarizing,
            "an absent chair gets the slot, not an immediate fallback"
        );
        assert!(conclusion(hub, &thread).await.runs.is_empty());
        (thread, peer)
    }

    #[tokio::test]
    async fn chair_reconnecting_within_the_slot_receives_and_pins_the_conclusion() {
        let hub = MissionHub::start().await;
        let (thread, peer) = summary_without_chair(&hub).await;
        let (mut chair, registration) = hub.connect("planner", true).await;
        let run = expect_summary(&mut chair, &thread).await;
        finish_assignment(&mut chair, &registration, &run, &conclusion_output()).await;
        let done = wait_for_mission_status(&hub, &thread, ThreadStatus::Completed).await;
        let info = done.thread.summary.debate.as_ref().unwrap();
        assert!(!info.conclusion_fallback);
        let pin = info.conclusion_message_id.clone().unwrap();
        assert_eq!(done.thread.summary.used_turns, 3);
        let row = conclusion(&hub, &thread).await;
        assert_eq!(row.runs, vec![("succeeded".to_owned(), Some(pin), None)]);
        assert_eq!(row.conclusion_messages, 1);
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn owner_concludes_within_the_slot_while_the_chair_is_away() {
        let hub = MissionHub::start().await;
        let (thread, peer) = summary_without_chair(&hub).await;
        let summary: ThreadSummary = hub
            .request(
                Method::POST,
                &format!("/threads/{thread}/conclude"),
                &hub.admin,
                json!({"summary_md":"Reviewed","conclusion_md":"Owner decision"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summary.status, ThreadStatus::Completed);
        assert!(!summary.debate.as_ref().unwrap().conclusion_fallback);
        let row = conclusion(&hub, &thread).await;
        assert_eq!(row.pin_kind.as_deref(), Some("conclusion"));
        assert!(row.runs.is_empty());
        assert_eq!(row.conclusion_messages, 1);
        drop(peer);
        hub.finish().await;
    }

    #[tokio::test]
    async fn chair_that_never_returns_ends_in_the_hub_fallback_at_the_slot_end() {
        let hub = MissionHub::start().await;
        let (thread, peer) = summary_without_chair(&hub).await;
        write_thread(&hub, &thread, PAST_SLOT).await;
        let done = wait_for_mission_status(&hub, &thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        let row = conclusion(&hub, &thread).await;
        assert!(row.runs.is_empty());
        assert_eq!(row.conclusion_messages, 1);
        drop(peer);
        hub.finish().await;
    }

    #[tokio::test]
    async fn late_conclusion_response_does_not_depend_on_timer_ordering() {
        let mut outcomes = Vec::new();
        for request_first in [true, false] {
            let hub = MissionHub::start().await;
            let ready = reach_summary(&hub, 10).await;
            if request_first {
                pause_timers(&hub).await;
            }
            write_thread(&hub, &ready.thread, PAST_DEADLINE).await;
            if !request_first {
                wait_for_mission_status(&hub, &ready.thread, ThreadStatus::TimedOut).await;
            }
            let path = format!("/threads/{}/conclude", ready.thread);
            let mut responses = Vec::new();
            for token in [&ready.moderator.conn_token, &hub.admin] {
                let summary: ThreadSummary = hub
                    .request(
                        Method::POST,
                        &path,
                        token,
                        json!({"summary_md":"Reviewed","conclusion_md":"Too late"}),
                    )
                    .await
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                let info = summary.debate.unwrap();
                responses.push((
                    summary.status,
                    info.conclusion_message_id,
                    info.conclusion_fallback,
                ));
            }
            hub.state.orchestrator.pause_timers_for_test(false);
            let row = conclusion(&hub, &ready.thread).await;
            assert!(row.pin.is_none());
            assert_eq!(row.conclusion_messages, 0);
            outcomes.push(responses);
            drop((ready.chair, ready.peer));
            hub.finish().await;
        }
        assert_eq!(outcomes[0], outcomes[1]);
        assert_eq!(outcomes[0], vec![(ThreadStatus::TimedOut, None, false); 2]);
    }

    #[tokio::test]
    async fn failed_chair_run_falls_back_to_the_hub_report() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        send_worker_frame(
            &mut ready.chair,
            &WorkerClientFrame::RunFailed {
                run_id: ready.run.run_id.clone(),
                conn_epoch: ready.moderator.conn_epoch,
                generation: ready.run.generation,
                error_message: "adapter crashed".to_owned(),
            },
        )
        .await;
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        let row = conclusion(&hub, &ready.thread).await;
        assert_eq!(row.runs.len(), 1);
        assert_eq!(row.runs[0].0, "failed");
        assert_eq!(row.conclusion_messages, 1);
        let pin = row.pin.unwrap();
        let message = done
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(
            message
                .body_md
                .contains("1 of 1 checklist tasks are complete.")
        );
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn failed_chair_run_outranks_a_conclusion_regardless_of_timer_ordering() {
        let mut outcomes = Vec::new();
        for request_first in [true, false] {
            let hub = MissionHub::start().await;
            let mut ready = reach_summary(&hub, 10).await;
            if request_first {
                pause_timers(&hub).await;
            }
            send_worker_frame(
                &mut ready.chair,
                &WorkerClientFrame::RunFailed {
                    run_id: ready.run.run_id.clone(),
                    conn_epoch: ready.moderator.conn_epoch,
                    generation: ready.run.generation,
                    error_message: "adapter crashed".to_owned(),
                },
            )
            .await;
            if request_first {
                // The failure is recorded while the timer cannot observe it.
                for _ in 0..200 {
                    if conclusion(&hub, &ready.thread).await.runs[0].0 == "failed" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(conclusion(&hub, &ready.thread).await.runs[0].0, "failed");
            } else {
                wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
            }
            let summary: ThreadSummary = hub
                .request(
                    Method::POST,
                    &format!("/threads/{}/conclude", ready.thread),
                    &hub.admin,
                    json!({"summary_md":"Reviewed","conclusion_md":"Owner decision"}),
                )
                .await
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            hub.state.orchestrator.pause_timers_for_test(false);
            let row = conclusion(&hub, &ready.thread).await;
            assert_eq!(row.conclusion_messages, 1);
            let pin = row.pin.unwrap();
            let sender: String = {
                let pin = pin.clone();
                hub.state
                    .store
                    .read(move |db| {
                        db.query_row(
                            "SELECT sender_type FROM messages WHERE message_id=?1",
                            [pin],
                            |r| r.get(0),
                        )
                        .map_err(nexus_core::infra::store::map_sqlite_error)
                    })
                    .await
                    .unwrap()
            };
            outcomes.push((
                summary.status,
                summary.debate.unwrap().conclusion_fallback,
                sender,
            ));
            drop((ready.chair, ready.peer));
            hub.finish().await;
        }
        assert_eq!(outcomes[0], outcomes[1]);
        assert_eq!(
            outcomes[0],
            (ThreadStatus::Completed, true, "system".to_owned())
        );
    }

    #[tokio::test]
    async fn blank_conclusion_fields_are_rejected_even_after_the_mission_ended() {
        let hub = MissionHub::start().await;
        let ready = reach_summary(&hub, 10).await;
        write_thread(&hub, &ready.thread, PAST_DEADLINE).await;
        wait_for_mission_status(&hub, &ready.thread, ThreadStatus::TimedOut).await;
        let path = format!("/threads/{}/conclude", ready.thread);
        for body in [
            json!({"summary_md":"  ","conclusion_md":"Decision"}),
            json!({"summary_md":"Reviewed","conclusion_md":"\n"}),
        ] {
            let response = hub.request(Method::POST, &path, &hub.admin, body).await;
            expect_error(response, StatusCode::BAD_REQUEST, ErrorCode::ErrValidation).await;
        }
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn empty_chair_reply_becomes_the_hub_progress_report() {
        let hub = MissionHub::start().await;
        let mut ready = reach_summary(&hub, 10).await;
        finish_assignment(&mut ready.chair, &ready.moderator, &ready.run, "  \n").await;
        let done = wait_for_mission_status(&hub, &ready.thread, ThreadStatus::Completed).await;
        assert!(
            done.thread
                .summary
                .debate
                .as_ref()
                .unwrap()
                .conclusion_fallback
        );
        let pin = conclusion(&hub, &ready.thread).await.pin.unwrap();
        let message = done
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert!(message.body_md.contains("returned an empty response"));
        assert!(message.body_md.contains("- [done] Check inputs"));
        assert!(!message.body_md.contains("unstructured"));
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn member_who_created_the_mission_may_conclude_it() {
        let hub = MissionHub::start().await;
        let member = hub.other_member().await;
        let (mut chair, moderator) = hub.connect("planner", true).await;
        let (mut peer, worker) = hub.connect("peer", false).await;
        let created = expect_create(
            hub.request(
                Method::POST,
                "/rooms/general/threads",
                &member,
                json!({
                    "kind": "mission",
                    "prompt_md": "Audit the proposed process",
                    "completion_criteria": "List risks",
                    "moderator_id": "planner",
                    "moderator_type": "worker",
                    "participant_worker_ids": ["planner", "peer"],
                    "max_turns": 10,
                    "time_limit_sec": 120,
                    "require_plan_approval": true,
                }),
            )
            .await,
        )
        .await;
        let thread = created.thread.summary.thread_id;
        let planning = expect_planning(&mut chair, &thread).await;
        finish_plan(&mut chair, &moderator, &planning, &valid_plan(None)).await;
        let planned = hub.detail(&thread).await;
        hub.request(
            Method::POST,
            &format!("/threads/{thread}/approve"),
            &member,
            json!({"action": "approve", "expected_plan_version": planned.thread.summary.plan_version}),
        )
        .await
        .error_for_status()
        .unwrap();
        let task = planned.tasks[0].clone();
        let run = expect_assignment(&mut peer, &task).await;
        finish_assignment(
            &mut peer,
            &worker,
            &run,
            &task_result(&task, task.task_revision, "done"),
        )
        .await;
        expect_summary(&mut chair, &thread).await;
        let summary: ThreadSummary = hub
            .request(
                Method::POST,
                &format!("/threads/{thread}/conclude"),
                &member,
                json!({"summary_md":"Reviewed","conclusion_md":"Owner decision"}),
            )
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summary.status, ThreadStatus::Completed);
        let pin = summary.debate.unwrap().conclusion_message_id.unwrap();
        let detail = hub.detail(&thread).await;
        let message = detail
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert_eq!(message.sender_id, "other-member");
        drop((chair, peer));
        hub.finish().await;
    }

    #[tokio::test]
    async fn mission_summary_exposes_no_debate_round_fields() {
        let hub = MissionHub::start().await;
        let ready = reach_summary(&hub, 10).await;
        let raw: Value = hub
            .client
            .get(format!("{}/threads/{}", hub.base, ready.thread))
            .bearer_auth(hub.admin.expose())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let thread = &raw["thread"];
        assert!(thread.get("current_round").is_none());
        assert!(thread.get("max_rounds").is_none());
        assert!(thread["summary_deadline_at"].is_string());
        assert!(thread["deadline_at"].is_string());
        drop((ready.chair, ready.peer));
        hub.finish().await;
    }
}

#[tokio::test]
async fn blind_parallel_ask_keeps_failures_private_and_publishes_committed_terminal_events() {
    let dir = make_temp_nexus_dir("dot-nexus-ask-terminal");
    let (state, http_base, ws_url, admin_token, worker_token, shutdown, server) =
        start_test_hub(dir, true).await;
    let admin_token = admin_token.unwrap();
    let worker_token = worker_token.unwrap();
    let client = reqwest::Client::new();
    let mut ui_req = ws_url
        .replace("/ws/worker", "/ws/ui")
        .into_client_request()
        .unwrap();
    ui_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_token.expose()).parse().unwrap(),
    );
    let (mut ui, _) = tokio_tungstenite::connect_async(ui_req).await.unwrap();
    let mut workers = Vec::new();
    for id in ["ask-alpha", "ask-beta"] {
        let mut request = ws_url.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", worker_token.expose()).parse().unwrap(),
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        send_worker_frame(
            &mut socket,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await else {
            panic!("expected worker registration");
        };
        workers.push((socket, session));
    }
    let (mut beta, beta_session) = workers.pop().unwrap();
    let (mut alpha, alpha_session) = workers.pop().unwrap();

    for disconnect in [false, true] {
        let created: nexus_protocol::CreateThreadResponse = client
            .post(format!("{http_base}/api/v1/rooms/general/threads"))
            .bearer_auth(admin_token.expose())
            .json(&serde_json::json!({ "kind": "parallel_ask", "prompt_md": "Shared question" }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let thread_id = created.thread.summary.thread_id;
        let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await
        else {
            panic!("expected Alpha dispatch");
        };
        let WorkerServerFrame::DispatchRequest(beta_run) = next_worker_frame(&mut beta).await
        else {
            panic!("expected Beta dispatch");
        };
        send_worker_frame(
            &mut alpha,
            &WorkerClientFrame::RunFailed {
                run_id: alpha_run.run_id,
                conn_epoch: alpha_session.conn_epoch,
                generation: alpha_run.generation,
                error_message: "Private adapter failure".to_owned(),
            },
        )
        .await;
        assert!(matches!(
            next_worker_frame(&mut alpha).await,
            WorkerServerFrame::RunAcked(ack) if ack.status == WorkerRunStatus::Failed
        ));
        let detail_url = format!("{http_base}/api/v1/threads/{thread_id}");
        let human: ThreadDetailResponse = client
            .get(&detail_url)
            .bearer_auth(admin_token.expose())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            human.messages.is_empty(),
            "new failures belong in participant progress"
        );
        assert_eq!(
            human.thread.participants[0].response_status,
            ThreadResponseStatus::Failed
        );
        assert_eq!(
            human.thread.participants[0].error_message.as_deref(),
            Some("Private adapter failure")
        );

        // A database written before the fix can already contain a public system notice.
        let legacy_thread = thread_id.clone();
        state
            .store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id,
                                       kind, body_md, created_at)
                 VALUES (?1, 'general', ?2, 'system', 'system', 'system_event',
                         'Worker @ask-alpha failed to answer.', '2026-12-08T00:00:00Z')",
                    rusqlite::params![new_uuid_v7(), legacy_thread],
                )
                .unwrap();
                Ok(())
            })
            .await
            .unwrap();
        let peer: ThreadDetailResponse = client
            .get(&detail_url)
            .bearer_auth(beta_session.conn_token.expose())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(peer.messages.is_empty());
        assert_eq!(
            peer.thread.participants[0].response_status,
            ThreadResponseStatus::Pending
        );
        assert!(peer.thread.participants[0].error_message.is_none());
        for query in [
            format!("thread_id={thread_id}"),
            "include_threads=true".to_owned(),
        ] {
            let page: nexus_protocol::MessageListResponse = client
                .get(format!("{http_base}/api/v1/rooms/general/messages?{query}"))
                .bearer_auth(beta_session.conn_token.expose())
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(!page.messages.iter().any(|message| {
                message.thread_id.as_deref() == Some(thread_id.as_str())
                    && message.body_md.contains("failed to answer")
            }));
        }

        let expected_status = if disconnect {
            // Simulate a failed transaction before letting the actual disconnect take effect.
            let mut events = state.events.subscribe_events().unwrap();
            let rolled_back = state
                .store
                .write(|tx| {
                    tx.execute(
                        "UPDATE workers SET status = 'offline' WHERE worker_id = 'ask-beta'",
                        [],
                    )
                    .unwrap();
                    Err::<(), _>(nexus_protocol::DomainError::validation("test rollback"))
                })
                .await;
            assert!(rolled_back.is_err());
            assert!(events.try_recv().is_err());
            beta.close(None).await.unwrap();
            WorkerRunStatus::Failed
        } else {
            send_worker_frame(
                &mut beta,
                &WorkerClientFrame::RunCompleted(RunCompletedPayload {
                    run_id: beta_run.run_id.clone(),
                    conn_epoch: beta_session.conn_epoch,
                    generation: beta_run.generation,
                    final_text: "Beta answer".to_owned(),
                    reasoning_text: None,
                    session_handle: None,
                    usage: None,
                    context_pct: None,
                    context_metric_kind: None,
                    request_handoff: false,
                }),
            )
            .await;
            assert!(matches!(
                next_worker_frame(&mut beta).await,
                WorkerServerFrame::RunAcked(_)
            ));
            WorkerRunStatus::Succeeded
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut run_published = false;
            while let Some(frame) = ui.next().await {
                if let WsMessage::Text(text) = frame.unwrap() {
                    match serde_json::from_str::<UiServerFrame>(&text).unwrap() {
                        UiServerFrame::WorkerRunUpdated(run)
                            if run.run_id == beta_run.run_id && run.status == expected_status =>
                        {
                            run_published = true;
                        }
                        UiServerFrame::ThreadUpdated(thread) if thread.thread_id == thread_id => {
                            assert!(
                                run_published,
                                "the terminal run must precede thread completion"
                            );
                            assert_eq!(thread.status, ThreadStatus::Completed);
                            return;
                        }
                        _ => {}
                    }
                }
            }
            panic!("UI socket closed before publishing thread completion");
        })
        .await
        .expect("missing terminal Parallel Ask events");
    }
    alpha.close(None).await.unwrap();
    ui.close(None).await.unwrap();
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn human_chair_can_end_rounds_and_pin_a_single_conclusion() {
    let (state, base, _, admin, _, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-chair"), true).await;
    let admin = admin.unwrap();
    state.store.write(|tx|{
        for id in ["offline-a","offline-b"] {
            tx.execute("INSERT INTO workers(worker_id,display_name,mode,adapter_kind,model_id,host_name,os_arch,status,last_heartbeat_at,updated_at)
                VALUES (?1,?1,'daemon','openai_compatible','test','host','arch','offline','now','now')",[id]).map_err(nexus_core::infra::store::map_sqlite_error)?;
        }
        Ok(())
    }).await.unwrap();
    let client = reqwest::Client::new();
    let post = |url: &str| client.post(url).bearer_auth(admin.expose());
    let created:nexus_protocol::CreateThreadResponse=post(&format!("{base}/api/v1/rooms/general/threads"))
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Choose","participant_worker_ids":["offline-a","offline-b"]}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let config = created.thread.summary.debate.as_ref().unwrap();
    assert_eq!((config.max_rounds, config.time_limit_sec), (Some(3), 300));
    let shape = serde_json::to_value(&created.thread.summary).unwrap();
    assert!(shape.get("max_rounds").is_some() && shape.get("current_round").is_some());
    let id = created.thread.summary.thread_id;
    let url = format!("{base}/api/v1/threads/{id}/conclude");
    let member: nexus_protocol::HumanWithTokenResponse = post(&format!("{base}/api/v1/admin/humans"))
        .json(&serde_json::json!({"human_id":"other-member","display_name":"Other member","role":"member"}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let before = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    for body in [
        "",
        "{",
        r#"{"summary_md":"Plan","conclusion_md":"Option B"}"#,
    ] {
        let response = client
            .post(&url)
            .bearer_auth(member.token.expose())
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    }
    let after = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert!(matches!(
        after.thread.summary.status,
        ThreadStatus::Executing | ThreadStatus::Summarizing
    ));
    assert!(
        after
            .thread
            .summary
            .debate
            .unwrap()
            .conclusion_message_id
            .is_none()
    );
    assert_eq!(after.messages.len(), before.messages.len());
    let summary: nexus_protocol::ThreadSummary = post(&url)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(summary.status, ThreadStatus::Summarizing);
    assert!(summary.debate.unwrap().summary_deadline_at.is_some());
    let mut pinned = None;
    for conclusion in ["Option A", "A retry cannot replace the pin"] {
        let summary: nexus_protocol::ThreadSummary = post(&url)
            .json(&serde_json::json!({"summary_md":"Plan","conclusion_md":conclusion}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summary.status, ThreadStatus::Completed);
        let current = summary.debate.unwrap().conclusion_message_id.unwrap();
        assert_eq!(&current, pinned.get_or_insert(current.clone()));
    }
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.messages.len(), 1);
    assert!(detail.messages[0].body_md.contains("Option A"));
    assert_eq!(
        detail.messages[0].sender_type,
        nexus_protocol::SenderType::Human
    );
    assert_eq!(detail.messages[0].sender_id, "admin");
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn debate_shares_rounds_and_reserves_exactly_one_moderator_call() {
    let (state, base, ws_url, admin, token, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-debate"), true).await;
    let admin = admin.unwrap();
    let token = token.unwrap();
    let client = reqwest::Client::new();
    let mut workers = Vec::new();
    for id in ["chair", "speaker"] {
        let mut req = ws_url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", token.expose()).parse().unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        send_worker_frame(
            &mut ws,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(reg) = next_worker_frame(&mut ws).await else {
            panic!("expected registration")
        };
        workers.push((ws, reg));
    }
    let create = |rounds: u32| {
        client.post(format!("{base}/api/v1/rooms/general/threads")).bearer_auth(admin.expose())
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Pick a strategy","moderator_id":"chair",
            "max_rounds":rounds,"participant_worker_ids":["chair","speaker"],"completion_criteria":"Include costs"}))
    };
    assert_eq!(create(21).send().await.unwrap().status(), 400);
    let respond = |run: nexus_protocol::ws::DispatchRequestPayload, conn_epoch, text: &str| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id,
            conn_epoch,
            generation: run.generation,
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        })
    };
    for (fallback, direct) in [(false, false), (true, false), (false, true)] {
        let created: nexus_protocol::CreateThreadResponse = create(2)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = created.thread.summary.thread_id;
        assert_eq!(
            created.thread.summary.debate.unwrap().current_round,
            Some(1)
        );
        let url = format!("{base}/api/v1/threads/{id}");
        let denied = client
            .post(format!("{url}/conclude"))
            .bearer_auth(workers[1].1.conn_token.expose())
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), 403);
        for round in 1..=2 {
            for (ws, reg) in &mut workers {
                let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(ws).await else {
                    panic!("expected turn")
                };
                assert!(run.prompt_md.contains(&format!("Round {round} of 2")));
                assert!(run.prompt_md.contains("Include costs"));
                if round == 2 {
                    assert!(run.recent_context.len() >= 2);
                }
                send_worker_frame(ws, &respond(run, reg.conn_epoch, "Compare costs @chair")).await;
                assert!(matches!(
                    next_worker_frame(ws).await,
                    WorkerServerFrame::RunAcked(_)
                ));
            }
        }
        let (ws, reg) = &mut workers[0];
        let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(ws).await else {
            panic!("expected conclusion")
        };
        assert!(run.prompt_md.contains("nexus-conclude"));
        let run_id = run.run_id.clone();
        let report = serde_json::json!({
            "summary_md": "Cost review\n```rust\nlet cost = 1;\n```",
            "conclusion_md": "Plan A",
        });
        if direct {
            let mut events = state.events.subscribe_events().unwrap();
            client
                .post(format!("{url}/conclude"))
                .bearer_auth(reg.conn_token.expose())
                .json(&report)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            // History viewers get one final snapshot of the closed run, with its real reason.
            let reasons: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
                .filter_map(|event| match event {
                    nexus_core::domain::model::DomainEvent::WorkerRunUpdated(run)
                        if run.run_id == run_id =>
                    {
                        Some(run.error_message)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(reasons, vec![Some("debate_concluded".to_owned())]);
            let WorkerServerFrame::DispatchCancel(cancel) = next_worker_frame(ws).await else {
                panic!("expected the chair's running slot to be cancelled")
            };
            assert_eq!(cancel.run_id, run_id);
        }
        let output = if fallback {
            "Unstructured notes".to_owned()
        } else {
            format!("```nexus-conclude\n{report}\n```")
        };
        send_worker_frame(ws, &respond(run, reg.conn_epoch, &output)).await;
        if direct {
            // A success ACK would make the daemon keep a session the hub never stored.
            let WorkerServerFrame::Error(error) = next_worker_frame(ws).await else {
                panic!("expected the late completion to be rejected")
            };
            assert_eq!(error.code, ErrorCode::ErrRunCancelled);
        } else {
            assert!(matches!(
                next_worker_frame(ws).await,
                WorkerServerFrame::RunAcked(_)
            ));
        }
        state.dispatch.tick_debates().await.unwrap();
        state.dispatch.tick_debates().await.unwrap();
        let detail: ThreadDetailResponse = client
            .get(&url)
            .bearer_auth(admin.expose())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(detail.thread.summary.status, ThreadStatus::Completed);
        assert_eq!(
            detail
                .debate_rounds
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![2, 2]
        );
        let info = detail.thread.summary.debate.unwrap();
        assert_eq!(info.conclusion_fallback, fallback);
        let pin = info.conclusion_message_id.unwrap();
        assert_eq!(detail.messages.len(), 5);
        assert!(detail.messages.iter().any(|m| {
            m.message_id == pin
                && m.sender_id == "chair"
                && m.sender_type == nexus_protocol::SenderType::Worker
                && !m.body_md.contains("nexus-conclude")
                && m.body_md
                    .contains(if fallback { "Warning" } else { "Plan A" })
        }));
        let result: (String, String, Option<String>) = state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT status,result_message_id,error_message FROM worker_runs WHERE run_id=?1",
                    [run_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap();
        let expected = if direct {
            ("cancelled".into(), pin, Some("debate_concluded".into()))
        } else {
            ("succeeded".into(), pin, None)
        };
        assert_eq!(result, expected);
        let calls: i64 = state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT count(*) FROM worker_runs WHERE thread_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap();
        assert_eq!(calls, 5);
    }
    drop(workers);
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn debate_mcp_participant_continues_after_peer_disconnects() {
    for direct in [false, true] {
        let (state, base, ws_url, admin, token, shutdown, server) =
            start_test_hub(make_temp_nexus_dir("dot-nexus-debate-mcp"), true).await;
        let admin = admin.unwrap();
        let token = token.unwrap();
        let client = reqwest::Client::new();
        let mut workers = Vec::new();
        for (id, mode) in [
            ("mcp-speaker", WorkerMode::McpOnly),
            ("peer", WorkerMode::Daemon),
        ] {
            let mut request = ws_url.as_str().into_client_request().unwrap();
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", token.expose()).parse().unwrap(),
            );
            let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
            let mut registration = sample_register(id, id);
            registration.mode = mode;
            send_worker_frame(&mut socket, &WorkerClientFrame::Register(registration)).await;
            let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await
            else {
                panic!("expected registration")
            };
            workers.push((socket, session));
        }
        let (mut peer, _) = workers.pop().unwrap();
        let (mcp_socket, mcp) = workers.pop().unwrap();
        let created: nexus_protocol::CreateThreadResponse = client.post(format!("{base}/api/v1/rooms/general/threads"))
            .bearer_auth(admin.expose())
            .json(&serde_json::json!({"kind":"debate","prompt_md":"Discuss","participant_worker_ids":["mcp-speaker","peer"],"moderator_id":"mcp-speaker","moderator_type":"worker","max_rounds":2}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let id = created.thread.summary.thread_id;
        assert!(matches!(
            next_worker_frame(&mut peer).await,
            WorkerServerFrame::DispatchRequest(_)
        ));
        peer.close(None).await.unwrap();
        drop(peer);
        let post_answer = |body: &str| {
            client
                .post(format!("{base}/api/v1/rooms/general/messages"))
                .bearer_auth(mcp.conn_token.expose())
                .json(&serde_json::json!({"body_md":body,"thread_id":id}))
        };
        post_answer("MCP first round")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        for _ in 0..50 {
            state.dispatch.tick_debates().await.unwrap();
            let detail = state
                .orchestrator
                .read_thread(&admin_actor(), &id)
                .await
                .unwrap();
            if detail.thread.summary.debate.unwrap().current_round == Some(2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        post_answer("MCP second round")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        for _ in 0..50 {
            state.dispatch.tick_debates().await.unwrap();
            if state
                .orchestrator
                .read_thread(&admin_actor(), &id)
                .await
                .unwrap()
                .thread
                .summary
                .status
                == ThreadStatus::Summarizing
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let detail = state
            .orchestrator
            .read_thread(&admin_actor(), &id)
            .await
            .unwrap();
        assert_eq!(detail.thread.summary.status, ThreadStatus::Summarizing);
        // The chair may answer its queued slot by posting, or submit through `conclude`.
        let request = if direct {
            client
                .post(format!("{base}/api/v1/threads/{id}/conclude"))
                .bearer_auth(mcp.conn_token.expose())
                .json(&serde_json::json!({"summary_md":"MCP summary","conclusion_md":"Continue"}))
        } else {
            post_answer(
                "```nexus-conclude\n{\"summary_md\":\"MCP summary\",\"conclusion_md\":\"Continue\"}\n```",
            )
        };
        request.send().await.unwrap().error_for_status().unwrap();
        let detail = state
            .orchestrator
            .read_thread(&admin_actor(), &id)
            .await
            .unwrap();
        assert_eq!(detail.thread.summary.status, ThreadStatus::Completed);
        let pin = detail
            .thread
            .summary
            .debate
            .unwrap()
            .conclusion_message_id
            .unwrap();
        assert_eq!(detail.messages.len(), 3);
        let final_report = detail
            .messages
            .iter()
            .find(|message| message.message_id == pin)
            .unwrap();
        assert_eq!(final_report.sender_id, "mcp-speaker");
        assert!(final_report.body_md.contains("MCP summary"));
        assert!(!final_report.body_md.contains("nexus-conclude"));
        let stored: (String, String) = state.store.read(move |db| {
            db.query_row("SELECT p.role,r.status FROM thread_participants p JOIN worker_runs r USING(thread_id,worker_id)
              WHERE r.thread_id=?1 AND r.result_message_id=?2", [id, pin], |row| Ok((row.get(0)?,row.get(1)?)))
                .map_err(nexus_core::infra::store::map_sqlite_error)
        }).await.unwrap();
        assert_eq!(stored, ("moderator".into(), "succeeded".into()));
        assert!(
            detail
                .messages
                .iter()
                .any(|m| m.body_md == "MCP first round")
        );
        assert!(
            detail
                .messages
                .iter()
                .any(|m| m.body_md == "MCP second round")
        );
        assert_eq!(
            detail
                .debate_rounds
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![1, 1]
        );
        drop(mcp_socket);
        shutdown.cancel();
        server.await.unwrap();
    }
}

#[tokio::test]
async fn debate_rejects_worker_result_after_deadline() {
    let (state, base, ws_url, admin, token, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-debate-late"), true).await;
    let admin = admin.unwrap();
    let token = token.unwrap();
    let mut workers = Vec::new();
    for id in ["late-a", "late-b"] {
        let mut request = ws_url.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", token.expose()).parse().unwrap(),
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        send_worker_frame(
            &mut socket,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await else {
            panic!("expected registration")
        };
        workers.push((socket, session));
    }
    let client = reqwest::Client::new();
    let created: nexus_protocol::CreateThreadResponse = client.post(format!("{base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin.expose())
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Discuss","participant_worker_ids":["late-a","late-b"],"max_rounds":1}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let id = created.thread.summary.thread_id;
    let (socket, session) = &mut workers[0];
    let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(socket).await else {
        panic!("expected dispatch")
    };
    let db_id = id.clone();
    state
        .store
        .write(move |tx| {
            tx.execute(
                "UPDATE threads SET deadline_at='2000-01-01T00:00:00.000Z' WHERE thread_id=?1",
                [db_id],
            )
            .map_err(nexus_core::infra::store::map_sqlite_error)
        })
        .await
        .unwrap();
    send_worker_frame(
        socket,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id,
            conn_epoch: session.conn_epoch,
            generation: run.generation,
            final_text: "late debate answer".into(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        }),
    )
    .await;
    loop {
        match next_worker_frame(socket).await {
            WorkerServerFrame::DispatchCancel(_) => continue,
            WorkerServerFrame::Error(error) => {
                assert_eq!(error.code, ErrorCode::ErrRunCancelled);
                break;
            }
            other => panic!("expected cancellation error, got {other:?}"),
        }
    }
    state.dispatch.tick_debates().await.unwrap();
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.thread.summary.status, ThreadStatus::TimedOut);
    assert!(
        detail
            .messages
            .iter()
            .all(|m| m.body_md != "late debate answer")
    );
    drop(workers);
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn parallel_ask_dispatches_and_only_releases_peer_answers_at_conclusion() {
    let dir = make_temp_nexus_dir("dot-nexus-parallel-ask");
    let (state, http_base, ws_url, admin_token, worker_token, shutdown, server) =
        start_test_hub(dir, true).await;
    let admin_token = admin_token.unwrap();
    let worker_token = worker_token.unwrap();
    let client = reqwest::Client::new();
    #[cfg(feature = "embedded-ui")]
    {
        let page = client
            .get(&http_base)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let script = page
            .split("src=\"/assets/")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap();
        let bundle = client
            .get(format!("{http_base}/assets/{script}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(bundle.contains("Open Parallel Ask"));
    }
    let mut workers = Vec::new();
    for id in ["ask-alpha", "ask-beta", "ask-offline"] {
        let mut req = ws_url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", worker_token.expose()).parse().unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        send_worker_frame(
            &mut ws,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(registration) = next_worker_frame(&mut ws).await else {
            panic!("expected worker registration");
        };
        workers.push((ws, registration));
    }
    let (mut offline, _) = workers.pop().unwrap();
    offline.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let workers = state.worker.list_workers(&admin_actor()).await.unwrap();
            if workers.iter().any(|worker| {
                worker.worker_id == "ask-offline" && worker.status == WorkerStatus::Offline
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    let (mut beta, beta_session) = workers.pop().unwrap();
    let (mut alpha, alpha_session) = workers.pop().unwrap();

    // Keep Beta busy so its question payload is assembled after Alpha answers.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Hold this slot @ask-beta".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
    let WorkerServerFrame::DispatchRequest(busy) = next_worker_frame(&mut beta).await else {
        panic!("expected dispatch occupying Beta");
    };
    let created: nexus_protocol::CreateThreadResponse = client
        .post(format!("{http_base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin_token.expose())
        .json(&serde_json::json!({
            "kind": "parallel_ask", "prompt_md": "Shared question",
            "participant_worker_ids": ["ask-alpha", "ask-beta", "ask-offline"]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = &created.thread.summary.thread_id;
    assert!(created.thread.blind_mode);
    assert_eq!(created.thread.summary.status, ThreadStatus::Open);
    let offline = created
        .thread
        .participants
        .iter()
        .find(|p| p.worker_id == "ask-offline")
        .unwrap();
    assert_eq!(offline.response_status, ThreadResponseStatus::Failed);
    assert!(offline.error_message.is_some());
    let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await else {
        panic!("expected question dispatch");
    };
    assert_eq!(alpha_run.thread_id.as_deref(), Some(id.as_str()));
    assert!(alpha_run.blind_mode);
    assert_eq!(alpha_run.prompt_md, "Shared question");

    let response = |run: &nexus_protocol::ws::DispatchRequestPayload, conn_epoch, text: &str| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id.clone(),
            conn_epoch,
            generation: run.generation,
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        })
    };
    send_worker_frame(
        &mut alpha,
        &response(&alpha_run, alpha_session.conn_epoch, "Private Alpha answer"),
    )
    .await;
    assert!(matches!(next_worker_frame(&mut alpha).await,
        WorkerServerFrame::RunAcked(ack) if ack.status == WorkerRunStatus::Succeeded));
    let detail = |token: &SecretToken| {
        client
            .get(format!("{http_base}/api/v1/threads/{id}"))
            .bearer_auth(token.expose())
    };
    let human: ThreadDetailResponse = detail(&admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let peer: ThreadDetailResponse = detail(&beta_session.conn_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(human.messages[0].body_md, "Private Alpha answer");
    assert!(peer.messages.is_empty());
    assert_eq!(peer.root_message.unwrap().body_md, "Shared question");

    send_worker_frame(
        &mut beta,
        &response(&busy, beta_session.conn_epoch, "finished busy slot"),
    )
    .await;
    let beta_run = loop {
        match next_worker_frame(&mut beta).await {
            WorkerServerFrame::RunAcked(_) => {}
            WorkerServerFrame::DispatchRequest(run) => break run,
            other => panic!("unexpected worker frame: {other:?}"),
        }
    };
    assert_eq!(beta_run.thread_id.as_deref(), Some(id.as_str()));
    assert!(beta_run.blind_mode);
    assert!(beta_run.recent_context.is_empty());

    // Concluding releases existing answers while cancelling the outstanding run in the worker FIFO.
    let concluded: nexus_protocol::ThreadSummary = client
        .post(format!("{http_base}/api/v1/threads/{id}/conclude"))
        .bearer_auth(admin_token.expose())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(concluded.status, ThreadStatus::Completed);
    assert!(matches!(next_worker_frame(&mut beta).await,
        WorkerServerFrame::DispatchCancel(cancel) if cancel.run_id == beta_run.run_id));
    let released: ThreadDetailResponse = detail(&beta_session.conn_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(released.messages[0].body_md, "Private Alpha answer");
    assert_eq!(
        released
            .thread
            .participants
            .iter()
            .find(|p| p.worker_id == "ask-beta")
            .unwrap()
            .response_status,
        ThreadResponseStatus::Cancelled
    );

    let next: nexus_protocol::CreateThreadResponse = client
        .post(format!("{http_base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin_token.expose())
        .json(&serde_json::json!({ "kind": "parallel_ask", "prompt_md": "Second question" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await else {
        panic!("expected second dispatch to Alpha");
    };
    assert!(matches!(
        next_worker_frame(&mut beta).await,
        WorkerServerFrame::DispatchRequest(_)
    ));
    beta.close(None).await.unwrap();
    let detail_url = format!(
        "{http_base}/api/v1/threads/{}",
        next.thread.summary.thread_id
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let detail: ThreadDetailResponse = client
                .get(&detail_url)
                .bearer_auth(admin_token.expose())
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if detail.thread.participants.iter().any(|p| {
                p.worker_id == "ask-beta" && p.response_status == ThreadResponseStatus::Failed
            }) {
                assert_eq!(detail.thread.summary.status, ThreadStatus::Open);
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(next_worker_frame(&mut alpha).await,
        WorkerServerFrame::DispatchCancel(cancel) if cancel.run_id == alpha_run.run_id));
    let stopped: ThreadDetailResponse = client
        .get(detail_url)
        .bearer_auth(admin_token.expose())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stopped.thread.summary.status, ThreadStatus::Cancelled);
    assert_eq!(
        stopped.thread.participants[0].response_status,
        ThreadResponseStatus::Cancelled
    );
    assert_eq!(
        stopped.thread.participants[1].response_status,
        ThreadResponseStatus::Failed
    );

    alpha.close(None).await.unwrap();
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn ws_worker_enforces_token_isolation_dedicated_tokens_and_dnx_c_scope() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-auth");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let admin_tok = admin_tok.expect("admin token");
    let cluster_tok = worker_tok.expect("cluster worker token");

    // 1. Query-string `?token=...` MUST be rejected.
    let bad_query = format!("{ws_url}?token={}", cluster_tok.expose())
        .into_client_request()
        .expect("bad query req");
    assert!(
        tokio_tungstenite::connect_async(bad_query).await.is_err(),
        "WS /ws/worker must reject ?token= query param"
    );

    // 2. Missing Authorization header MUST be rejected (401).
    let no_auth_req = ws_url.as_str().into_client_request().expect("no auth req");
    assert!(
        tokio_tungstenite::connect_async(no_auth_req).await.is_err(),
        "WS /ws/worker must reject missing Authorization header"
    );

    // 3. Human token (`dnx_h_`) MUST be rejected on WS /ws/worker (401).
    let mut human_req = ws_url.as_str().into_client_request().expect("human req");
    human_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async(human_req).await.is_err(),
        "WS /ws/worker must reject Human dnx_h_ token"
    );

    // 4. Valid cluster `dnx_w_` token succeeds and mints ephemeral `dnx_c_`.
    let mut ok_req = ws_url.as_str().into_client_request().expect("ok req");
    ok_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
    );
    let (mut ws1, _) = tokio_tungstenite::connect_async(ok_req)
        .await
        .expect("connect ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg1.conn_epoch, 1);
    assert!(reg1.conn_token.expose().starts_with("dnx_c_"));

    // 5. `dnx_c_` works on shared REST (`GET /api/v1/workers`) and is blocked on `/api/v1/admin/*` (403).
    let client = reqwest::Client::new();
    let workers_resp = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg1.conn_token.expose())
        .send()
        .await
        .expect("GET /api/v1/workers");
    assert_eq!(workers_resp.status(), reqwest::StatusCode::OK);
    let list: WorkerListResponse = workers_resp.json().await.expect("parse workers");
    assert_eq!(list.workers.len(), 1);
    assert_eq!(list.workers[0].worker_id, "alpha");
    assert_eq!(list.workers[0].status, WorkerStatus::Idle);

    let admin_denied = client
        .post(format!("{http_base}/api/v1/admin/kill-switch"))
        .bearer_auth(reg1.conn_token.expose())
        .json(&KillSwitchRequest {
            scope: KillSwitchScope::Global,
            room_id: None,
            reason: None,
        })
        .send()
        .await
        .expect("admin kill-switch with dnx_c_");
    assert_eq!(admin_denied.status(), reqwest::StatusCode::FORBIDDEN);

    // 6. `dnx_c_` MUST be rejected on WS /ws/worker upgrade (401).
    let mut conn_tok_req = ws_url.as_str().into_client_request().expect("conn tok req");
    conn_tok_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", reg1.conn_token.expose())
            .parse()
            .unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async(conn_tok_req)
            .await
            .is_err(),
        "WS /ws/worker must reject ephemeral dnx_c_ token"
    );

    // 7. Issuing a worker-specific token revokes ws1 (Close 4001), invalidates old `dnx_c_` (409),
    //    rejects cluster token for `alpha`, and accepts the new dedicated `dnx_w_alpha_...` token.
    let dedicated = state
        .auth
        .issue_worker_token(&admin_actor(), "alpha")
        .await
        .expect("issue dedicated token");
    assert_eq!(dedicated.conn_epoch, 2);

    // Old socket receives Close 4001 promptly.
    let closed_frame = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws1.next().await {
                Some(Ok(WsMessage::Close(f))) => return f,
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("ws1 closed on token rotation");
    if let Some(cf) = closed_frame {
        assert_eq!(u16::from(cf.code), 4001);
    }

    // Old `dnx_c_` now yields 409 ERR_STALE_CONNECTION.
    let stale_resp = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg1.conn_token.expose())
        .send()
        .await
        .expect("stale dnx_c_");
    assert_eq!(stale_resp.status(), reqwest::StatusCode::CONFLICT);

    // Cluster token now fails during `worker.register` for `alpha`.
    let mut cluster_retry = ws_url
        .as_str()
        .into_client_request()
        .expect("cluster retry");
    cluster_retry.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
    );
    let (mut ws_bad, _) = tokio_tungstenite::connect_async(cluster_retry)
        .await
        .expect("upgrade with cluster token");
    send_worker_frame(
        &mut ws_bad,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-2")),
    )
    .await;
    match next_worker_frame(&mut ws_bad).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrUnauthorized),
        other => {
            panic!("expected ErrUnauthorized for cluster token on dedicated worker, got {other:?}")
        }
    }

    // Dedicated token succeeds and increments epoch to 3.
    let mut ded_req = ws_url.as_str().into_client_request().expect("ded req");
    ded_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", dedicated.token.expose())
            .parse()
            .unwrap(),
    );
    let (mut ws2, _) = tokio_tungstenite::connect_async(ded_req)
        .await
        .expect("connect with dedicated token");
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-2")),
    )
    .await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered with dedicated token, got {other:?}"),
    };
    assert_eq!(reg2.conn_epoch, 3);

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_conflict_takeover_stale_generation_and_cancelled_completion_guards() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-guards");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    // Connect instance 1 as `beta`.
    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("beta", "inst-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg1.conn_epoch, 1);

    // Instance 2 without takeover ticket gets ERR_WORKER_ID_CONFLICT.
    let (mut ws_conflict, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_conflict");
    send_worker_frame(
        &mut ws_conflict,
        &WorkerClientFrame::Register(sample_register("beta", "inst-2")),
    )
    .await;
    match next_worker_frame(&mut ws_conflict).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrWorkerIdConflict),
        other => panic!("expected ErrWorkerIdConflict, got {other:?}"),
    }

    // Issue one-time takeover ticket -> instance 2 succeeds, ws1 is closed with 4001.
    let ticket = state
        .auth
        .issue_takeover_ticket(&admin_actor(), "beta")
        .await
        .expect("issue ticket");
    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg_takeover = sample_register("beta", "inst-2");
    reg_takeover.takeover_ticket = Some(ticket.ticket);
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg_takeover)).await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered after takeover, got {other:?}"),
    };
    assert_eq!(reg2.conn_epoch, 2);

    // Advance worker active_generation to 2 with handle "gen2-handle" and context_pct=40 in SQLite,
    // then send a stale generation=1 heartbeat (context_pct=99) -> must NOT overwrite gen 2 metrics (`R4`).
    state
        .store
        .write(|tx| {
            tx.execute(
                "UPDATE workers
                 SET active_generation = 2, active_session_handle = 'gen2-handle', context_pct = 40
                 WHERE worker_id = 'beta'",
                [],
            )
            .expect("bump gen");
            Ok(())
        })
        .await
        .expect("write gen 2");

    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg2.conn_epoch,
            generation: 1, // stale!
            status: WorkerStatus::Busy,
            context_pct: Some(99.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            turn_count_in_gen: 77,
        }),
    )
    .await;

    // Trigger a mention run for `beta`, receive `dispatch.request`, then Kill Switch cancels it.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@beta run this task".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };
    assert_eq!(dispatched.generation, 2);

    // Verify stale heartbeat did not clobber context_pct=40 or status.
    let (ctx_pct, handle): (i64, Option<String>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT context_pct, active_session_handle FROM workers WHERE worker_id = 'beta'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("read worker");
    assert_eq!(ctx_pct, 40);
    assert_eq!(handle.as_deref(), Some("gen2-handle"));

    // Activate Kill Switch -> ws2 receives `dispatch.cancel`.
    state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: Some("abort test".to_owned()),
            },
        )
        .await
        .expect("kill switch");
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchCancel(c) => assert_eq!(c.run_id, dispatched.run_id),
        other => panic!("expected DispatchCancel, got {other:?}"),
    }

    // Late `run.completed` for the cancelled run MUST be rejected with ERR_RUN_CANCELLED and post NO message.
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: dispatched.run_id.clone(),
            conn_epoch: reg2.conn_epoch,
            generation: dispatched.generation,
            final_text: "late zombie output that must never appear".to_owned(),
            reasoning_text: None,
            session_handle: Some("bad-handle".to_owned()),
            usage: None,
            context_pct: Some(50.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            request_handoff: false,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Error(e) => {
            assert_eq!(e.code, ErrorCode::ErrRunCancelled);
            assert_eq!(
                e.details.get("run_id").and_then(serde_json::Value::as_str),
                Some(dispatched.run_id.as_str())
            );
            assert_eq!(
                e.details
                    .get("retryable")
                    .and_then(serde_json::Value::as_bool),
                Some(false)
            );
        }
        other => panic!("expected ErrRunCancelled, got {other:?}"),
    }

    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert!(
        !msgs
            .messages
            .iter()
            .any(|m| m.body_md.contains("late zombie output")),
        "cancelled run must never persist a reply message"
    );

    // Heartbeat with wrong `conn_epoch` returns ERR_STALE_CONNECTION and closes the socket.
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: 1, // stale!
            generation: 2,
            status: WorkerStatus::Idle,
            context_pct: None,
            context_metric_kind: None,
            turn_count_in_gen: 0,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrStaleConnection),
        other => panic!("expected ErrStaleConnection, got {other:?}"),
    }

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_receives_lock_promoted_and_cleans_waiters_on_disconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-lock-promoted");
    let (state, http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    let (mut ws_a, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_a");
    send_worker_frame(
        &mut ws_a,
        &WorkerClientFrame::Register(sample_register("worker-a", "inst-a")),
    )
    .await;
    let reg_a = match next_worker_frame(&mut ws_a).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered A, got {other:?}"),
    };

    let (mut ws_b, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_b");
    send_worker_frame(
        &mut ws_b,
        &WorkerClientFrame::Register(sample_register("worker-b", "inst-b")),
    )
    .await;
    let reg_b = match next_worker_frame(&mut ws_b).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered B, got {other:?}"),
    };

    // Worker A acquires `docker`, Worker B queues (wait_timeout_sec=0), Worker A releases -> Worker B gets `lock.promoted` over WS!
    let client = reqwest::Client::new();
    let acq_a = client
        .post(format!("{http_base}/api/v1/locks/docker/acquire"))
        .bearer_auth(reg_a.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("build".to_owned()),
            ttl_sec: Some(60),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(60),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acq A");
    assert_eq!(acq_a.status(), reqwest::StatusCode::OK);
    let acq_a_json: serde_json::Value = acq_a.json().await.expect("json A");
    let lease_a = acq_a_json["lock"]["lease_id"].as_u64().expect("lease_a");

    let acq_b = client
        .post(format!("{http_base}/api/v1/locks/docker/acquire"))
        .bearer_auth(reg_b.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("test".to_owned()),
            ttl_sec: Some(60),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(60),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acq B");
    assert_eq!(acq_b.status(), reqwest::StatusCode::OK);

    let rel_a = client
        .post(format!("{http_base}/api/v1/locks/docker/release"))
        .bearer_auth(reg_a.conn_token.expose())
        .json(&ReleaseLockRequest { lease_id: lease_a })
        .send()
        .await
        .expect("rel A");
    assert_eq!(rel_a.status(), reqwest::StatusCode::OK);

    match next_worker_frame(&mut ws_b).await {
        WorkerServerFrame::LockPromoted {
            resource_name,
            lock,
        } => {
            assert_eq!(resource_name, "docker");
            assert_eq!(lock.owner_worker_id, "worker-b");
            assert!(lock.lease_id > lease_a);
        }
        other => panic!("expected LockPromoted on ws_b, got {other:?}"),
    }

    // Disconnect ws_a -> worker-a transitions to offline and its dnx_c_ is invalidated.
    ws_a.close(None).await.expect("close ws_a");
    drop(ws_a);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let workers = state
        .worker
        .list_workers(&admin_actor())
        .await
        .expect("list workers");
    let wa = workers
        .iter()
        .find(|w| w.worker_id == "worker-a")
        .expect("worker-a");
    assert_eq!(wa.status, WorkerStatus::Offline);

    let stale = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg_a.conn_token.expose())
        .send()
        .await
        .expect("stale check");
    assert_eq!(stale.status(), reqwest::StatusCode::CONFLICT);

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_reconciles_unknown_runs_and_cleans_orphaned_running_rows_on_reconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-unknown-orphan");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    // Initial connect + dispatch a run so SQLite has a `running` row for `gamma`.
    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("gamma", "inst-gamma-1")),
    )
    .await;
    let _ = next_worker_frame(&mut ws1).await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@gamma orphan candidate".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };

    // Simulate daemon crash/restart (disconnect without completing `dispatched.run_id`).
    ws1.close(None).await.expect("close ws1");
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Reconnect reporting only a bogus unknown run ID (and NOT `dispatched.run_id`).
    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg = sample_register("gamma", "inst-gamma-1");
    reg.active_run_ids = vec!["nonexistent-run-id".to_owned()];
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg)).await;

    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert!(reg2.rebound_runs.is_empty());
    assert!(reg2.cancelled_run_ids.is_empty());
    assert_eq!(reg2.unknown_run_ids, vec!["nonexistent-run-id".to_owned()]);

    // The unmentioned orphaned `running` run MUST have been cleaned up to `failed`.
    let orphan_status: String = state
        .store
        .read(move |conn| {
            conn.query_row(
                "SELECT status FROM worker_runs WHERE run_id = ?1",
                [&dispatched.run_id],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("read orphan run status");
    assert_eq!(orphan_status, "failed");

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_emits_run_acked_and_idempotently_acknowledges_committed_runs_on_reconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-run-ack");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("ack-worker", "inst-ack-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@ack-worker finish once".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };

    let completed_payload = RunCompletedPayload {
        run_id: dispatched.run_id.clone(),
        conn_epoch: reg1.conn_epoch,
        generation: dispatched.generation,
        final_text: "single-committed-reply".to_owned(),
        reasoning_text: None,
        session_handle: Some("sess-ack".to_owned()),
        usage: None,
        context_pct: Some(15.0),
        context_metric_kind: Some(ContextMetricKind::Exact),
        request_handoff: false,
    };

    // 1. First `run.completed` commits and emits `run.acked(succeeded)`.
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::RunCompleted(completed_payload.clone()),
    )
    .await;
    match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, dispatched.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Succeeded);
        }
        other => panic!("expected RunAcked, got {other:?}"),
    }

    // 2. Duplicate `run.completed` on the same connection idempotently returns `run.acked` with
    //    ZERO duplicate room messages.
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::RunCompleted(completed_payload),
    )
    .await;
    match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, dispatched.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Succeeded);
        }
        other => panic!("expected idempotent RunAcked, got {other:?}"),
    }

    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.body_md == "single-committed-reply")
            .count(),
        1
    );

    // 3. Reconnecting with the same `instance_id` reporting the already-committed `run_id`
    //    classifies it in `acknowledged_run_ids` (NOT `unknown_run_ids` or `rebound_runs`).
    ws1.close(None).await.expect("close ws1");
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg = sample_register("ack-worker", "inst-ack-1");
    reg.active_run_ids = vec![dispatched.run_id.clone()];
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg)).await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg2.acknowledged_run_ids, vec![dispatched.run_id.clone()]);
    assert_eq!(
        reg2.acknowledged_runs,
        vec![nexus_protocol::ws::RunAckedPayload {
            run_id: dispatched.run_id,
            status: nexus_protocol::WorkerRunStatus::Succeeded,
        }]
    );
    assert!(reg2.rebound_runs.is_empty());
    assert!(reg2.unknown_run_ids.is_empty());
    assert!(reg2.cancelled_run_ids.is_empty());

    // 4. Direct oversized `run.completed` (>256 KiB) closes the authorized run as `failed`,
    //    emits `run.acked(failed)`, and reports `Failed` in `acknowledged_runs` on reconnect.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@ack-worker oversized direct".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post oversized mention");
    let oversized_run = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: oversized_run.run_id.clone(),
            conn_epoch: reg2.conn_epoch,
            generation: oversized_run.generation,
            final_text: "y".repeat(256 * 1024 + 16),
            reasoning_text: None,
            session_handle: Some("must-not-stick".to_owned()),
            usage: None,
            context_pct: Some(88.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            request_handoff: false,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, oversized_run.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Failed);
        }
        other => panic!("expected RunAcked(Failed) for oversized result, got {other:?}"),
    }

    ws2.close(None).await.expect("close ws2");
    drop(ws2);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut ws3, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws3");
    let mut reg3_req = sample_register("ack-worker", "inst-ack-1");
    reg3_req.active_run_ids = vec![oversized_run.run_id.clone()];
    send_worker_frame(&mut ws3, &WorkerClientFrame::Register(reg3_req)).await;
    let reg3 = match next_worker_frame(&mut ws3).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(
        reg3.acknowledged_run_ids,
        vec![oversized_run.run_id.clone()]
    );
    assert_eq!(
        reg3.acknowledged_runs,
        vec![nexus_protocol::ws::RunAckedPayload {
            run_id: oversized_run.run_id,
            status: nexus_protocol::WorkerRunStatus::Failed,
        }]
    );
    assert_eq!(
        reg3.active_session_handle.as_deref(),
        Some("sess-ack"),
        "failed oversized completion must not overwrite committed active_session_handle"
    );

    // Same-generation heartbeat carrying a stale lower `turn_count_in_gen` and `None` context
    // metric MUST NOT regress committed turns or overwrite committed `context_pct` (`REQ-051 R1`).
    send_worker_frame(
        &mut ws3,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg3.conn_epoch,
            generation: reg3.active_generation,
            status: nexus_protocol::WorkerStatus::Idle,
            context_pct: None,
            context_metric_kind: None,
            turn_count_in_gen: 0,
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (turns_after_stale_hb, ctx_after_stale_hb): (i64, Option<f64>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT turn_count_in_gen, context_pct FROM workers WHERE worker_id = 'ack-worker'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("query ack-worker metrics");
    assert_eq!(
        turns_after_stale_hb, 1,
        "stale heartbeat must not regress committed turn_count_in_gen within the same generation"
    );
    assert!(
        ctx_after_stale_hb.is_some_and(|v| (v - 15.0).abs() < 0.01),
        "None context_pct heartbeat must preserve committed context_pct, got {ctx_after_stale_hb:?}"
    );

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}
