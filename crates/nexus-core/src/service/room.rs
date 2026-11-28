//! Room, message, media attachment, and dynamic leader service (`TASK-004`, `TASK-007`).

use std::sync::Arc;

use nexus_protocol::{DomainError, ErrorCode, LeaderType, RoomSummary};

use crate::domain::model::ActorContext;
use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating rooms, monotonic message timelines, and dynamic leadership.
#[derive(Clone)]
pub struct RoomService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl RoomService {
    /// Creates a new `RoomService`.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
        }
    }

    /// Lists all rooms along with their enabled ambient listener worker counts (`GET /api/v1/rooms`).
    pub async fn list_rooms(&self, _actor: &ActorContext) -> Result<Vec<RoomSummary>, DomainError> {
        self.store
            .read(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT r.room_id, r.name, r.description, r.leader_type, r.leader_id,
                                r.turn_budget, r.auto_turn_count, r.kill_switch,
                                (SELECT COUNT(*)
                                 FROM room_ambient_workers aw
                                 WHERE aw.room_id = r.room_id AND aw.enabled = 1)
                         FROM rooms r
                         ORDER BY CASE WHEN r.room_id = 'general' THEN 0 ELSE 1 END, r.created_at ASC, r.room_id ASC",
                    )
                    .map_err(map_sqlite_err)?;

                let rows = stmt
                    .query_map([], |row| {
                        let leader_type_str: String = row.get(3)?;
                        let leader_type = match leader_type_str.as_str() {
                            "none" => LeaderType::None,
                            "human" => LeaderType::Human,
                            "worker" => LeaderType::Worker,
                            _ => {
                                return Err(rusqlite::Error::FromSqlConversionFailure(
                                    3,
                                    rusqlite::types::Type::Text,
                                    Box::new(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "invalid leader_type",
                                    )),
                                ));
                            }
                        };
                        Ok(RoomSummary {
                            room_id: row.get(0)?,
                            name: row.get(1)?,
                            description: row.get(2)?,
                            leader_type,
                            leader_id: row.get(4)?,
                            turn_budget: u32::try_from(row.get::<_, i64>(5)?).unwrap_or(0),
                            auto_turn_count: u32::try_from(row.get::<_, i64>(6)?).unwrap_or(0),
                            kill_switch: row.get::<_, i64>(7)? != 0,
                            ambient_worker_count: u32::try_from(row.get::<_, i64>(8)?).unwrap_or(0),
                        })
                    })
                    .map_err(map_sqlite_err)?;

                let mut rooms = Vec::new();
                for row in rows {
                    rooms.push(row.map_err(map_sqlite_err)?);
                }
                Ok(rooms)
            })
            .await
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the injected `Clock`.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Returns a reference to the injected `EventPublisher`.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    DomainError::new(
        ErrorCode::ErrInternal,
        format!("SQLite room query failed: {err}"),
    )
}
