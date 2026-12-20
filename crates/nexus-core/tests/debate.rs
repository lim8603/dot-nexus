//! Deterministic debate deadline, fallback and kill-switch coverage.
use std::sync::Arc;

use chrono::Duration;
use nexus_core::AppState;
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::{HubStore, map_sqlite_error};
use nexus_core::ports::{Clock, FixedClock, RecordingEventPublisher};
use nexus_protocol::{HumanRole, KillSwitchRequest, KillSwitchScope, ThreadStatus, ThreadSummary};
use serde_json::json;

fn admin() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".into(),
        display_name: "Admin".into(),
        role: HumanRole::Admin,
    }
}

async fn fixture(chair: &str, seconds: u32) -> (AppState, Arc<FixedClock>, String) {
    debate_fixture(chair, seconds, 1).await
}

async fn debate_fixture(
    chair: &str,
    seconds: u32,
    rounds: u32,
) -> (AppState, Arc<FixedClock>, String) {
    let clock = Arc::new(FixedClock::now_fixed_millis_123());
    let state = AppState::new(
        HubConfig::default(),
        Arc::new(HubStore::in_memory().unwrap()),
        clock.clone(),
        Arc::new(RecordingEventPublisher::new()),
    );
    state.auth.bootstrap().await.unwrap();
    state.store.write(|tx|{
        for name in ["alpha","beta","chair"] {
            tx.execute("INSERT INTO workers(worker_id,display_name,mode,adapter_kind,model_id,host_name,os_arch,status,connection_id,last_heartbeat_at,updated_at)
                VALUES (?1,?1,'daemon','openai_compatible','test','host','arch',CASE WHEN ?1='chair' THEN 'idle' ELSE 'offline' END,CASE WHEN ?1='chair' THEN 'connection' END,'now','now')",[name]).map_err(map_sqlite_error)?;
        }
        Ok(())
    }).await.unwrap();
    let req=serde_json::from_value(json!({"kind":"debate","prompt_md":"Evaluate the options",
        "moderator_id":chair,"participant_worker_ids":["alpha","beta"],"max_rounds":rounds,"time_limit_sec":seconds})).unwrap();
    let created = state
        .orchestrator
        .create_thread(&admin(), "general", req)
        .await
        .unwrap();
    (state, clock, created.thread.summary.thread_id)
}

#[tokio::test]
async fn recovering_debate_waits_for_workers_before_reserving_another_round() {
    let (state, clock, id) = debate_fixture("chair", 300, 3).await;
    state.store.recover_on_boot(clock.now_utc()).await.unwrap();
    clock.advance(Duration::seconds(31));
    for _ in 0..4 {
        state.dispatch.tick_debates().await.unwrap();
        clock.advance(Duration::milliseconds(250));
    }
    assert_eq!(
        read(&state, &id).await.debate.unwrap().current_round,
        Some(1)
    );

    state
        .store
        .write(|tx| {
            tx.execute(
                "UPDATE workers SET status='idle',connection_id=worker_id WHERE worker_id='alpha'",
                [],
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    state.dispatch.tick_debates().await.unwrap();
    assert_eq!(
        read(&state, &id).await.debate.unwrap().current_round,
        Some(1)
    );

    state.store.write(|tx| {
        tx.execute("UPDATE workers SET status='idle',connection_id=worker_id WHERE worker_id IN ('beta','chair')", [])
            .map_err(map_sqlite_error)
    }).await.unwrap();
    state.dispatch.tick_debates().await.unwrap();
    assert_eq!(
        read(&state, &id).await.debate.unwrap().current_round,
        Some(2)
    );
    let queued: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE trigger_kind='debate' AND status='queued'",
                [],
                |row| row.get(0),
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    assert_eq!(queued, 2);

    state
        .store
        .write(|tx| {
            tx.execute(
                "UPDATE workers SET status='offline',connection_id=NULL WHERE worker_id='alpha'",
                [],
            )
            .map_err(map_sqlite_error)?;
            tx.execute(
                "UPDATE worker_runs SET status='failed' WHERE worker_id='beta' AND status='queued'",
                [],
            )
            .map_err(map_sqlite_error)?;
            Ok(())
        })
        .await
        .unwrap();
    state.dispatch.tick_debates().await.unwrap();
    assert_eq!(
        read(&state, &id).await.debate.unwrap().current_round,
        Some(3)
    );
}

#[tokio::test]
async fn recovery_grace_cannot_extend_the_original_deadline() {
    let (state, clock, id) = debate_fixture("chair", 30, 3).await;
    clock.advance(Duration::seconds(29));
    state.store.recover_on_boot(clock.now_utc()).await.unwrap();
    state.dispatch.tick_debates().await.unwrap();
    assert_eq!(read(&state, &id).await.status, ThreadStatus::Executing);
    clock.advance(Duration::seconds(1));
    state.dispatch.tick_debates().await.unwrap();
    assert_eq!(read(&state, &id).await.status, ThreadStatus::TimedOut);
}

async fn read(state: &AppState, id: &str) -> ThreadSummary {
    state
        .orchestrator
        .read_thread(&admin(), id)
        .await
        .unwrap()
        .thread
        .summary
}

#[tokio::test]
async fn deadline_beats_last_round_without_a_moderator_call() {
    let (state, clock, id) = fixture("chair", 30).await;
    clock.advance(Duration::seconds(30));
    state.dispatch.tick_debates().await.unwrap();
    let thread = read(&state, &id).await;
    assert_eq!(thread.status, ThreadStatus::TimedOut);
    assert!(thread.debate.unwrap().conclusion_message_id.is_none());
    let calls: i64 = state
        .store
        .read(|db| {
            db.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE worker_id='chair'",
                [],
                |r| r.get(0),
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    assert_eq!(calls, 0);
}

#[tokio::test]
async fn summary_uses_the_earlier_of_the_deadline_and_sixty_seconds() {
    for (budget, expected) in [
        (30, ThreadStatus::TimedOut),
        (60, ThreadStatus::TimedOut),
        (300, ThreadStatus::Completed),
    ] {
        let (state, clock, id) = fixture("chair", budget).await;
        let (a, b) = tokio::join!(state.dispatch.tick_debates(), state.dispatch.tick_debates());
        a.unwrap();
        b.unwrap();
        assert_eq!(read(&state, &id).await.status, ThreadStatus::Summarizing);
        clock.advance(Duration::seconds(i64::from(budget.min(60)) - 1));
        state.dispatch.tick_debates().await.unwrap();
        assert_eq!(read(&state, &id).await.status, ThreadStatus::Summarizing);
        clock.advance(Duration::seconds(1));
        state.dispatch.tick_debates().await.unwrap();
        let result = read(&state, &id).await;
        assert_eq!(result.status, expected);
        let info = result.debate.unwrap();
        assert_eq!(
            info.conclusion_fallback,
            expected == ThreadStatus::Completed
        );
        assert_eq!(
            info.conclusion_message_id.is_some(),
            info.conclusion_fallback
        );
        let counts:(i64,i64)=state.store.read(|db|db.query_row("SELECT COUNT(*),SUM(status='cancelled') FROM worker_runs WHERE worker_id='chair'",[],|r|Ok((r.get(0)?,r.get(1)?))).map_err(map_sqlite_error)).await.unwrap();
        assert_eq!(counts, (1, 1));
    }
}

#[tokio::test]
async fn kill_switch_during_summary_prevents_late_fallback() {
    let (state, clock, id) = fixture("chair", 300).await;
    state.dispatch.tick_debates().await.unwrap();
    state
        .dispatch
        .trigger_kill_switch(
            &admin(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".into()),
                reason: None,
            },
        )
        .await
        .unwrap();
    clock.advance(Duration::seconds(301));
    state.dispatch.tick_debates().await.unwrap();
    let thread = read(&state, &id).await;
    assert_eq!(thread.status, ThreadStatus::Cancelled);
    assert!(thread.debate.unwrap().conclusion_message_id.is_none());
}

#[tokio::test]
async fn disconnected_or_failed_chair_produces_one_fallback() {
    for failure in [
        "UPDATE workers SET status='offline',connection_id=NULL WHERE worker_id='chair'",
        "UPDATE worker_runs SET status='failed' WHERE worker_id='chair'",
    ] {
        let (state, _, id) = fixture("chair", 300).await;
        state.dispatch.tick_debates().await.unwrap();
        state
            .store
            .write(move |tx| tx.execute(failure, []).map_err(map_sqlite_error))
            .await
            .unwrap();
        state.dispatch.tick_debates().await.unwrap();
        state.dispatch.tick_debates().await.unwrap();
        let detail = state.orchestrator.read_thread(&admin(), &id).await.unwrap();
        assert_eq!(detail.thread.summary.status, ThreadStatus::Completed);
        assert!(detail.thread.summary.debate.unwrap().conclusion_fallback);
        assert_eq!(detail.messages.len(), 1);
    }
}
