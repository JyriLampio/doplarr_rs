//! Durable public follow-ups for direct Radarr and Sonarr requests.
mod cleanup;

use crate::{
    config::{Backend, BackendConfig, Notifications},
    discord::escape_markdown,
    providers::Watch,
};
use anyhow::{Context, Result, bail};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tracing::{error, warn};
use twilight_model::{
    channel::message::{AllowedMentions, Embed},
    id::{
        Id,
        marker::{ChannelMarker, UserMarker},
    },
};

#[derive(Serialize, Deserialize)]
pub struct Request {
    pub media: String,
    pub channel: Id<ChannelMarker>,
    pub user: Id<UserMarker>,
    pub title: String,
    pub embed: Option<Embed>,
    pub watch: Watch,
}

#[derive(Clone)]
pub struct Store(Arc<Mutex<Connection>>);

impl Store {
    fn open(path: &std::path::Path) -> Result<Self> {
        let mut db = Connection::open(path)?;
        let tx = db.transaction()?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS requests (
                id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                sent TEXT NOT NULL DEFAULT '[]',
                complete INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS pending ON requests(complete) WHERE complete = 0;",
        )?;
        cleanup::migrate(&tx)?;
        tx.commit()?;
        Ok(Self(Arc::new(Mutex::new(db))))
    }

    // Keep SQLite and filesystem waits off the Discord event loop.
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = db
                .lock()
                .map_err(|_| anyhow::anyhow!("Notification database lock poisoned"))?;
            f(&mut conn)
        })
        .await?
    }

    pub async fn record(&self, id: String, request: Request) -> Result<()> {
        self.run(move |db| {
            let tx = db.transaction()?;
            let payload = serde_json::to_string(&request)?;
            let inserted = tx.execute(
                "INSERT INTO requests(id, payload) VALUES (?1, ?2) ON CONFLICT(id) DO NOTHING",
                params![id, payload],
            )?;
            // A successful POST after deletion gets a fresh Discord interaction ID.
            // Replace only this requester's pending notification in this channel.
            let new_title = matches!(
                request.watch,
                Watch::Movie { .. } | Watch::Series { newly_added: true, .. }
            );
            if inserted == 1 && new_title {
                tx.execute(
                    "DELETE FROM requests
                     WHERE complete = 0 AND id <> ?1 AND json_valid(payload)
                       AND payload ->> '$.media' = ?2 ->> '$.media'
                       AND payload ->> '$.channel' = ?2 ->> '$.channel'
                       AND payload ->> '$.user' = ?2 ->> '$.user'
                       AND (payload ->> '$.watch.Movie.tmdb_id' = ?2 ->> '$.watch.Movie.tmdb_id'
                         OR payload ->> '$.watch.Series.tvdb_id' = ?2 ->> '$.watch.Series.tvdb_id'
                         OR payload ->> '$.watch.Series.series_id' = ?2 ->> '$.watch.Series.series_id')",
                    params![id, payload],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn pending(&self) -> Result<Vec<(String, String, String)>> {
        self.run(|db| {
            let mut query =
                db.prepare("SELECT id, payload, sent FROM requests WHERE complete = 0")?;
            Ok(query
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .await
    }

    async fn still_pending(&self, id: String) -> Result<bool> {
        self.run(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM requests WHERE id = ?1 AND complete = 0)",
                [id],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn mark_sent(
        &self,
        id: String,
        sent: &BTreeSet<Option<i32>>,
        complete: bool,
    ) -> Result<()> {
        let json = serde_json::to_string(sent)?;
        self.run(move |db| {
            db.execute(
                "UPDATE requests SET sent = ?2, complete = ?3,
                    completed_at = CASE WHEN ?3 THEN unixepoch() END WHERE id = ?1",
                params![id, json, complete],
            )?;
            Ok(())
        })
        .await
    }
}

// Read only fields required for readiness. Compatible servers may omit other
// fields or return different enum values than the generated API models expect.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Movie {
    id: Option<i32>,
    tmdb_id: i32,
    has_file: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Series {
    id: i32,
    tvdb_id: i32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Episode {
    series_id: i32,
    season_number: i32,
    episode_number: i32,
    has_file: bool,
}

fn api(http: &reqwest::Client, url: &str, key: &str, path: &str) -> reqwest::RequestBuilder {
    http.get(format!("{}/api/v3/{path}", url.trim_end_matches('/')))
        .header("X-Api-Key", key)
}

async fn get<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    key: &str,
    path: &str,
    param: &str,
    id: i32,
) -> Result<Vec<T>> {
    Ok(api(http, url, key, path)
        .query(&[(param, id)])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

impl Request {
    // None represents a movie. A set handles duplicate and out-of-order episodes.
    async fn ready(
        &self,
        http: &reqwest::Client,
        backend: &BackendConfig,
    ) -> Result<BTreeSet<Option<i32>>> {
        let mut ready = BTreeSet::new();
        match (&self.watch, backend) {
            (Watch::Movie { tmdb_id, movie_id }, BackendConfig::Radarr { url, api_key, .. }) => {
                let movies = get::<Movie>(http, url, api_key, "movie", "tmdbId", *tmdb_id).await?;
                if movies.iter().any(|m| {
                    m.tmdb_id == *tmdb_id
                        && m.has_file
                        && movie_id.is_none_or(|id| m.id == Some(id))
                }) {
                    ready.insert(None);
                }
            }
            (
                Watch::Series {
                    series_id,
                    tvdb_id,
                    seasons,
                    future_after,
                    ..
                },
                BackendConfig::Sonarr { url, api_key, .. },
            ) => {
                // Some compatible servers accept the POST but return a body
                // the generated client cannot deserialize. Resolve by TVDB then.
                let id = match (series_id, tvdb_id) {
                    (Some(id), _) => *id,
                    (None, Some(tvdb)) => {
                        let shows =
                            get::<Series>(http, url, api_key, "series", "tvdbId", *tvdb).await?;
                        let Some(show) = shows.iter().find(|s| s.tvdb_id == *tvdb) else {
                            return Ok(ready);
                        };
                        show.id
                    }
                    _ => bail!("Missing Sonarr and TVDB identifiers"),
                };
                let episodes =
                    get::<Episode>(http, url, api_key, "episode", "seriesId", id).await?;
                for e in episodes {
                    if e.series_id == id
                        && e.episode_number == 1
                        && e.has_file
                        && (seasons.contains(&e.season_number)
                            || future_after.is_some_and(|last| e.season_number > last))
                    {
                        ready.insert(Some(e.season_number));
                    }
                }
            }
            _ => bail!("Backend type changed for {}", self.media),
        }
        Ok(ready)
    }

    fn complete(&self, sent: &BTreeSet<Option<i32>>) -> bool {
        match &self.watch {
            Watch::Movie { .. } => sent.contains(&None),
            Watch::Series {
                seasons,
                future_after,
                ..
            } => future_after.is_none() && seasons.iter().all(|s| sent.contains(&Some(*s))),
        }
    }

    fn message(&self, season: Option<i32>) -> String {
        let title = escape_markdown(&self.title);
        let subject = match season {
            None => format!("The movie *{title}*"),
            Some(n) => format!("The first episode of season {n} of *{title}*"),
        };
        format!("{subject} has finished downloading! <@{}>", self.user)
    }
}

#[async_trait::async_trait]
trait Sender: Sync {
    async fn send(&self, request: &Request, season: Option<i32>) -> Result<()>;
}

#[async_trait::async_trait]
impl Sender for twilight_http::Client {
    async fn send(&self, request: &Request, season: Option<i32>) -> Result<()> {
        let mentions = AllowedMentions {
            users: vec![request.user],
            ..Default::default()
        };
        let content = request.message(season);
        let mut message = self
            .create_message(request.channel)
            .content(&content)
            .allowed_mentions(Some(&mentions));
        if let Some(embed) = &request.embed {
            message = message.embeds(std::slice::from_ref(embed));
        }
        message.await?;
        Ok(())
    }
}

async fn poll(
    store: &Store,
    backends: &[Backend],
    http: &reqwest::Client,
    sender: &impl Sender,
) -> Result<()> {
    for (id, payload, history) in store.pending().await? {
        let result: Result<()> = async {
            let request: Request = serde_json::from_str(&payload)?;
            let mut sent: BTreeSet<Option<i32>> = serde_json::from_str(&history)?;
            let backend = backends
                .iter()
                .find(|b| b.media.contains(&request.media))
                .with_context(|| format!("No backend for {}", request.media))?;
            let mut ready = request.ready(http, &backend.config).await?;
            ready.retain(|season| !sent.contains(season));
            for season in ready {
                // A re-request can supersede this row while the API call is in flight.
                if !store.still_pending(id.clone()).await? {
                    break;
                }
                sender.send(&request, season).await?;
                sent.insert(season);
                store
                    .mark_sent(id.clone(), &sent, request.complete(&sent))
                    .await?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            warn!(request_id = id, error = %e, "Will retry download notification");
        }
    }
    Ok(())
}

pub fn start(
    config: &Notifications,
    backends: Vec<Backend>,
    http: reqwest::Client,
    discord: Arc<twilight_http::Client>,
) -> Result<Store> {
    let store = Store::open(&config.database).with_context(|| {
        format!(
            "Cannot open notification database {}",
            config.database.display()
        )
    })?;
    let delay = Duration::from_secs(config.interval_seconds.map_or(60, |s| s.get() as u64));
    let cleanup = cleanup::Schedule::new(config, &store)?;
    let worker = store.clone();
    tokio::spawn(async move {
        let mut next_poll = tokio::time::Instant::now();
        let mut next_cleanup = next_poll + cleanup.initial_delay;
        loop {
            if cleanup.enabled() && next_cleanup <= tokio::time::Instant::now() {
                if let Err(e) = cleanup.run(&worker, &backends, &http).await {
                    error!(error = %e, "Cannot clean up download notifications");
                }
                next_cleanup = tokio::time::Instant::now() + cleanup.interval;
            }
            if next_poll <= tokio::time::Instant::now() {
                if let Err(e) = poll(&worker, &backends, &http, discord.as_ref()).await {
                    error!(error = %e, "Cannot read pending download notifications");
                }
                next_poll = tokio::time::Instant::now() + delay;
            }
            let next = if cleanup.enabled() {
                next_poll.min(next_cleanup)
            } else {
                next_poll
            };
            tokio::time::sleep_until(next).await;
        }
    });
    Ok(store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    #[derive(Default)]
    struct Discord {
        fail: bool,
        messages: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Sender for Discord {
        async fn send(&self, request: &Request, season: Option<i32>) -> Result<()> {
            if self.fail {
                bail!("Discord unavailable");
            }
            assert_eq!(request.channel.get(), 99);
            assert_eq!(
                request.embed.as_ref().unwrap().description.as_deref(),
                Some("Overview")
            );
            self.messages.lock().unwrap().push(request.message(season));
            Ok(())
        }
    }

    fn request(watch: Watch) -> Request {
        Request {
            media: "test".into(),
            channel: Id::new(99),
            user: Id::new(42),
            title: "Test (2026)".into(),
            embed: Some(
                serde_json::from_value(json!({"type":"rich","description":"Overview"})).unwrap(),
            ),
            watch,
        }
    }

    // One poll against an old-app API under a URL base.
    async fn check(
        store: &Store,
        discord: &Discord,
        kind: &str,
        responses: Vec<(&str, serde_json::Value)>,
    ) {
        exercise(store, Some(discord), kind, responses).await;
    }

    fn settings(options: &str) -> Notifications {
        toml::from_str(&format!("database = ':memory:'\n{options}")).unwrap()
    }

    async fn exercise(
        store: &Store,
        discord: Option<&Discord>,
        kind: &str,
        responses: Vec<(&str, serde_json::Value)>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("/holyarrs/{}", kind.to_lowercase());
        let url = format!("http://{}{base}/", listener.local_addr().unwrap());
        let backend: Backend = serde_json::from_value(json!({
            "media":"test", "config":{(kind):{"url":url,"api_key":"test-key"}}
        }))
        .unwrap();
        let http = reqwest::Client::builder()
            .no_proxy()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let server = async {
            for (path, body) in responses {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(stream.read_line(&mut headers).await.unwrap() > 0);
                }
                assert!(headers.starts_with(&format!("GET {base}/api/v3/{path} HTTP/1.1")));
                assert!(headers.to_lowercase().contains("x-api-key: test-key"));
                let body = body.to_string();
                let status = if body == "null" {
                    "503 Unavailable"
                } else {
                    "200 OK"
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream
                    .get_mut()
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
        };
        let backends = [backend];
        tokio::time::timeout(Duration::from_secs(5), async {
            let worker = async {
                match discord {
                    Some(discord) => poll(store, &backends, &http, discord).await,
                    None => {
                        cleanup::Schedule::new(&settings("remove_deleted = true"), store)?
                            .run(store, &backends, &http)
                            .await
                    }
                }
            };
            let ((), result) = tokio::join!(server, worker);
            result.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn unreleased_movie_survives_restart_and_failed_delivery() {
        let path = std::env::temp_dir().join(format!("{}.db", uuid::Uuid::new_v4()));
        let store = Store::open(&path).unwrap();
        let discord = Discord::default();
        let movie = || {
            request(Watch::Movie {
                tmdb_id: 752,
                movie_id: None,
            })
        };
        store.record("123".into(), movie()).await.unwrap();
        let api = "movie?tmdbId=752";
        for body in [
            json!(null),
            json!([]),
            json!([
                {"tmdbId": 752, "hasFile":false, "isAvailable":true},
                {"tmdbId": 123, "hasFile":true}
            ]),
        ] {
            check(&store, &discord, "Radarr", vec![(api, body)]).await;
        }
        assert!(discord.messages.lock().unwrap().is_empty());
        drop(store);
        let store = Store::open(&path).unwrap();
        let ready = || vec![(api, json!([{"tmdbId":752,"hasFile":true}]))];
        check(
            &store,
            &Discord {
                fail: true,
                ..Default::default()
            },
            "Radarr",
            ready(),
        )
        .await;
        assert_eq!(store.pending().await.unwrap().len(), 1);
        check(&store, &discord, "Radarr", ready()).await;
        drop(store);
        let store = Store::open(&path).unwrap();
        store.record("123".into(), movie()).await.unwrap();
        assert!(store.pending().await.unwrap().is_empty());
        assert_eq!(
            *discord.messages.lock().unwrap(),
            ["The movie *Test (2026)* has finished downloading! <@42>"]
        );
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn first_episode_only_once_per_requested_season() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let discord = Discord::default();
        store
            .record(
                "123".into(),
                request(Watch::Series {
                    newly_added: true,
                    series_id: Some(17),
                    tvdb_id: None,
                    seasons: vec![1, 2],
                    future_after: None,
                }),
            )
            .await
            .unwrap();
        let api = "episode?seriesId=17";
        for ready in [false, false, true] {
            check(
                &store,
                &discord,
                "Sonarr",
                vec![(
                    api,
                    json!([
                        {"seriesId":17,"seasonNumber":1,"episodeNumber":2,"hasFile":true},
                        {"seriesId":17,"seasonNumber":1,"episodeNumber":1,"hasFile":ready},
                        {"seriesId":17,"seasonNumber":2,"episodeNumber":1,"hasFile":true},
                        {"seriesId":17,"seasonNumber":3,"episodeNumber":1,"hasFile":true},
                        {"seriesId":18,"seasonNumber":1,"episodeNumber":1,"hasFile":true}
                    ]),
                )],
            )
            .await;
        }
        assert!(store.pending().await.unwrap().is_empty());
        assert_eq!(
            *discord.messages.lock().unwrap(),
            [
                "The first episode of season 2 of *Test (2026)* has finished downloading! <@42>",
                "The first episode of season 1 of *Test (2026)* has finished downloading! <@42>",
            ]
        );
    }

    #[tokio::test]
    async fn all_seasons_resolves_missing_id_and_includes_future_seasons() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let discord = Discord::default();
        store
            .record(
                "123".into(),
                request(Watch::Series {
                    newly_added: true,
                    series_id: None,
                    tvdb_id: Some(80),
                    seasons: vec![2],
                    future_after: Some(2),
                }),
            )
            .await
            .unwrap();
        for ready in [false, true, true] {
            check(
                &store,
                &discord,
                "Sonarr",
                vec![
                    ("series?tvdbId=80", json!([{"tvdbId":80,"id":17}])),
                    (
                        "episode?seriesId=17",
                        json!([
                            {"seriesId":17,"seasonNumber":0,"episodeNumber":1,"hasFile":true},
                            {"seriesId":17,"seasonNumber":1,"episodeNumber":1,"hasFile":true},
                            {"seriesId":17,"seasonNumber":2,"episodeNumber":1,"hasFile":true},
                            {"seriesId":17,"seasonNumber":3,"episodeNumber":1,"hasFile":ready}
                        ]),
                    ),
                ],
            )
            .await;
        }
        assert_eq!(store.pending().await.unwrap().len(), 1);
        let messages = discord.messages.lock().unwrap();
        assert_eq!(messages.len(), 2);
        assert!(messages[0].contains("season 2"));
        assert!(messages[1].contains("season 3"));
    }
    fn series(id: i32, newly_added: bool, season: i32) -> Request {
        request(Watch::Series {
            newly_added,
            series_id: Some(id),
            tvdb_id: Some(80),
            seasons: vec![season],
            future_after: None,
        })
    }

    #[tokio::test]
    async fn readding_before_cleanup_replaces_stale_request_but_keeps_season_additions() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        store
            .record("old".into(), series(17, true, 1))
            .await
            .unwrap();
        store
            .record("replacement".into(), series(18, true, 1))
            .await
            .unwrap();
        store
            .record("additional".into(), series(18, false, 2))
            .await
            .unwrap();
        assert!(!store.still_pending("old".into()).await.unwrap());
        assert_eq!(store.pending().await.unwrap().len(), 2);
        // A replay of the same interaction cannot replace later season picks.
        store
            .record("replacement".into(), series(18, true, 1))
            .await
            .unwrap();
        exercise(
            &store,
            None,
            "Sonarr",
            vec![(
                "series",
                json!([
                    {"id":18,"tvdbId":80,"statistics":{"episodeFileCount":0}}
                ]),
            )],
        )
        .await;
        assert_eq!(store.pending().await.unwrap().len(), 2);
        exercise(&store, None, "Sonarr", vec![("series", json!([]))]).await;
        assert!(store.pending().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn reused_series_id_only_replaces_same_requester_channel_and_backend() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let mut other_user = series(17, true, 1);
        other_user.user = Id::new(101);
        let mut other_channel = series(17, true, 1);
        other_channel.channel = Id::new(100);
        let mut other_backend = series(17, true, 1);
        other_backend.media = "anime".into();
        for (id, req) in [
            ("user", other_user),
            ("channel", other_channel),
            ("backend", other_backend),
            ("old", series(17, true, 1)),
            ("new", series(17, true, 1)),
        ] {
            store.record(id.into(), req).await.unwrap();
        }
        assert_eq!(store.pending().await.unwrap().len(), 4);
        assert!(!store.still_pending("old".into()).await.unwrap());
        assert!(store.still_pending("new".into()).await.unwrap());
    }

    #[tokio::test]
    async fn cleanup_keeps_unreleased_movies_and_ignores_failed_or_invalid_lists() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        for (id, tmdb_id, movie_id) in [
            ("legacy", 752, None),
            ("unreleased", 84, Some(12)),
            ("removed", 85, Some(13)),
        ] {
            store
                .record(id.into(), request(Watch::Movie { tmdb_id, movie_id }))
                .await
                .unwrap();
        }
        for response in [
            json!(null),
            json!({"error":"bad response"}),
            json!([{"id":12}]),
        ] {
            exercise(&store, None, "Radarr", vec![("movie", response)]).await;
            assert_eq!(store.pending().await.unwrap().len(), 3);
        }
        exercise(
            &store,
            None,
            "Radarr",
            vec![(
                "movie",
                json!([
                    {"id":11,"tmdbId":752,"hasFile":false},
                    {"id":12,"tmdbId":84,"hasFile":false},
                    {"id":14,"tmdbId":85,"hasFile":true}
                ]),
            )],
        )
        .await;
        assert_eq!(store.pending().await.unwrap().len(), 2);
        assert!(!store.still_pending("removed".into()).await.unwrap());
    }

    #[tokio::test]
    async fn movie_rerequest_sends_once_and_records_completion_time() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        for (id, movie_id) in [("original", None), ("replacement", Some(13))] {
            store
                .record(
                    id.into(),
                    request(Watch::Movie {
                        tmdb_id: 752,
                        movie_id,
                    }),
                )
                .await
                .unwrap();
        }
        let discord = Discord::default();
        for id in [12, 13] {
            check(
                &store,
                &discord,
                "Radarr",
                vec![(
                    "movie?tmdbId=752",
                    json!([{"tmdbId":752,"id":id,"hasFile":true}]),
                )],
            )
            .await;
            assert_eq!(
                discord.messages.lock().unwrap().len(),
                usize::from(id == 13)
            );
        }
        let db = store.0.lock().unwrap();
        let stamped: bool = db
            .query_row(
                "SELECT completed_at IS NOT NULL AND complete = 1
             FROM requests WHERE id = 'replacement'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(stamped);
    }

    #[tokio::test]
    async fn migrate_and_expire_only_completed_rows_and_remember_cleanup_time() {
        let path = std::env::temp_dir().join(format!("{}.db", uuid::Uuid::new_v4()));
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE requests(
                id TEXT PRIMARY KEY, payload TEXT NOT NULL,
                sent TEXT NOT NULL DEFAULT '[]', complete INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO requests VALUES
                 ('old','{}','[null]',1), ('recent','{}','[null]',1), ('waiting','{}','[]',0);",
            )
            .unwrap();
        let store = Store::open(&path).unwrap();
        let disabled = cleanup::Schedule::new(&settings(""), &store).unwrap();
        assert!(!disabled.enabled());
        assert_eq!(disabled.interval, Duration::from_secs(86400));
        let config = settings("cleanup_after_days = 90\ncleanup_interval_seconds = 3600");
        let schedule = cleanup::Schedule::new(&config, &store).unwrap();
        assert!(schedule.initial_delay.is_zero());
        store
            .0
            .lock()
            .unwrap()
            .execute_batch(
                "UPDATE requests SET completed_at = unixepoch() - 90 * 86400 WHERE id = 'old';",
            )
            .unwrap();
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        schedule.run(&store, &[], &client).await.unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        let after_restart = cleanup::Schedule::new(&config, &store).unwrap();
        assert!((3500..=3600).contains(&after_restart.initial_delay.as_secs()));
        {
            let db = store.0.lock().unwrap();
            let rows: Vec<(String, bool)> = db
                .prepare("SELECT id, completed_at IS NOT NULL FROM requests ORDER BY id")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert_eq!(rows, [("recent".into(), true), ("waiting".into(), false)]);
        }
        drop(store);
        std::fs::remove_file(path).unwrap();
    }
}
