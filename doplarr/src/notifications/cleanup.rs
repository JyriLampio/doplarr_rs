//! Retention uses the delivery time. Library cleanup uses title membership,
//! independent of monitoring status, download queues or file availability.
use super::{Store, api};
use crate::{
    config::{Backend, BackendConfig, Notifications},
    providers::Watch,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use std::{collections::HashSet, time::Duration};
use tracing::{info, warn};

const DAY: u64 = 86_400;

pub(super) fn migrate(db: &Connection) -> Result<()> {
    // Older databases have no delivery timestamps. Give existing completed
    // requests a full retention period starting at upgrade.
    if !db.column_exists(None, "requests", "completed_at")? {
        db.execute_batch(
            "ALTER TABLE requests ADD COLUMN completed_at INTEGER;
             UPDATE requests SET completed_at = unixepoch() WHERE complete = 1;",
        )?;
    }
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS notification_cleanup (
             singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
             last_run INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

pub(super) struct Schedule {
    pub initial_delay: Duration,
    pub interval: Duration,
    retention: Option<i64>,
    remove_deleted: bool,
}

impl Schedule {
    pub fn new(config: &Notifications, store: &Store) -> Result<Self> {
        let interval = config
            .cleanup_interval_seconds
            .map_or(DAY, |s| u64::from(s.get()));
        let db = store
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Notification database lock poisoned"))?;
        let elapsed = db.query_row(
            "SELECT max(0, unixepoch() - last_run) FROM notification_cleanup WHERE singleton = 1",
            [],
            |row| row.get::<_, i64>(0),
        ).optional()?;
        let remaining = elapsed.map_or(0, |secs| interval.saturating_sub(secs as u64));
        Ok(Self {
            initial_delay: Duration::from_secs(remaining),
            interval: Duration::from_secs(interval),
            retention: config
                .cleanup_after_days
                .map(|d| i64::from(d.get()) * DAY as i64),
            remove_deleted: config.remove_deleted,
        })
    }

    pub fn enabled(&self) -> bool {
        self.retention.is_some() || self.remove_deleted
    }

    pub async fn run(
        &self,
        store: &Store,
        backends: &[Backend],
        http: &reqwest::Client,
    ) -> Result<()> {
        if let Some(age) = self.retention {
            let removed = store
                .run(move |db| {
                    Ok(db.execute(
                        "DELETE FROM requests
                         WHERE complete = 1 AND completed_at <= unixepoch() - ?1",
                        [age],
                    )?)
                })
                .await?;
            if removed > 0 {
                info!(removed, "Removed expired notification history");
            }
        }
        if self.remove_deleted {
            remove_deleted(store, backends, http).await?;
        }
        store
            .run(|db| {
                db.execute(
                    "INSERT OR REPLACE INTO notification_cleanup VALUES (1, unixepoch())",
                    [],
                )?;
                Ok(())
            })
            .await
    }
}

// Use one library listing per configured backend. Keep the snapshot of
// request IDs taken before the HTTP call so a concurrent add cannot be deleted.
#[derive(Deserialize)]
struct Tracked {
    media: String,
    watch: Watch,
}

async fn remove_deleted(store: &Store, backends: &[Backend], http: &reqwest::Client) -> Result<()> {
    let requests = store
        .run(|db| {
            let mut statement = db.prepare("SELECT id, payload FROM requests")?;
            let mut rows = statement.query([])?;
            let mut requests = Vec::new();
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                match serde_json::from_str::<Tracked>(&row.get::<_, String>(1)?) {
                    Ok(tracked) => requests.push((id, tracked)),
                    Err(e) => warn!(request_id = id, error = %e, "Keeping unreadable notification"),
                }
            }
            Ok(requests)
        })
        .await?;

    for backend in backends {
        let tracked = requests
            .iter()
            .filter(|(_, req)| backend.media.contains(&req.media));
        if tracked.clone().next().is_none() {
            continue;
        }
        let library = match Library::load(http, &backend.config).await {
            Ok(Some(library)) => library,
            Ok(None) => continue,
            Err(e) => {
                warn!(media = ?backend.media, error = %e, "Skipping library cleanup");
                continue;
            }
        };
        let missing: Vec<_> = tracked
            .filter(|(_, req)| library.missing(&req.watch))
            .map(|(id, _)| id.clone())
            .collect();
        if !missing.is_empty() {
            let removed = store
                .run(move |db| {
                    let tx = db.transaction()?;
                    let mut count = 0;
                    for id in missing {
                        count += tx.execute("DELETE FROM requests WHERE id = ?1", [id])?;
                    }
                    tx.commit()?;
                    Ok(count)
                })
                .await?;
            info!(media = ?backend.media, removed, "Removed notifications for deleted titles");
        }
    }
    Ok(())
}

struct Library {
    movies: bool,
    ids: HashSet<i32>,
    external_ids: HashSet<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Title {
    id: i32,
    tmdb_id: Option<i32>,
    tvdb_id: Option<i32>,
}

impl Library {
    async fn load(http: &reqwest::Client, backend: &BackendConfig) -> Result<Option<Self>> {
        let (movies, request) = match backend {
            BackendConfig::Radarr { url, api_key, .. } => (true, api(http, url, api_key, "movie")),
            BackendConfig::Sonarr { url, api_key, .. } => {
                (false, api(http, url, api_key, "series"))
            }
            _ => return Ok(None),
        };
        let response = request.send().await?;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "Library returned {}",
            response.status()
        );
        let titles: Vec<Title> = response.json().await?;
        let mut ids = HashSet::new();
        let mut external_ids = HashSet::new();
        for title in titles {
            let external = if movies { title.tmdb_id } else { title.tvdb_id };
            ensure!(
                title.id > 0 && external.is_some(),
                "Incomplete library response"
            );
            ids.insert(title.id);
            external_ids.extend(external);
        }
        Ok(Some(Self {
            movies,
            ids,
            external_ids,
        }))
    }

    fn missing(&self, watch: &Watch) -> bool {
        // Prefer the local library ID. A re-add can have the same external ID
        // but a different local ID. Old movie requests only stored the TMDB ID.
        let (local, external) = match watch {
            Watch::Movie { movie_id, tmdb_id } if self.movies => (*movie_id, Some(*tmdb_id)),
            Watch::Series {
                series_id, tvdb_id, ..
            } if !self.movies => (*series_id, *tvdb_id),
            _ => return false,
        };
        if let Some(id) = local.filter(|id| *id > 0) {
            !self.ids.contains(&id)
        } else {
            external.is_some_and(|id| id > 0 && !self.external_ids.contains(&id))
        }
    }
}
