use crate::{invalid, session, timing, topic, valid_topic, write, Worker, QUEUE_DEPTH};
use bytes::BytesMut;
use mqttbytes::{v4, QoS};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::{
    collections::{HashMap, VecDeque},
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::{lookup_host, TcpStream},
    sync::{broadcast, Notify},
    time::{interval, sleep, sleep_until, timeout, Instant, MissedTickBehavior},
};
use tokio_rustls::{
    rustls::{
        pki_types::{pem::PemObject, CertificateDer, DnsName, ServerName},
        ClientConfig, RootCertStore,
    },
    TlsConnector,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route {
    local_topic: String,
    remote_topic: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    remote_address: String,
    client_id: String,
    #[serde(default)]
    local_to_remote: Vec<Route>,
    #[serde(default)]
    remote_to_local: Vec<Route>,
    #[serde(default)]
    unsubscribe_remote_topics: Vec<String>,
    #[serde(default)]
    local_to_remote_queue_max_messages: u32,
    uplink_max_inflight: Option<usize>,
    retry_max_secs: Option<u64>,
    uplink_queue_identity: Option<String>,
    #[serde(default)]
    uplink_queue_ttl_secs: u32,
    uplink_queue_ttl_topics: Option<Vec<String>>,
    #[serde(default)]
    uplink_queue_bytes: u64,
    #[serde(default)]
    downlink_qos: u8,
    ca_cert_file: Option<PathBuf>,
    cert_file: Option<PathBuf>,
    key_file: Option<PathBuf>,
    server_name: Option<String>,
    username: Option<String>,
    password: Option<String>,
}

#[derive(Clone)]
pub struct Uplink {
    routes: Arc<Routes>,
    messages: broadcast::Sender<v4::Publish>,
    durable: Option<Arc<Outbox>>,
    persistent_downlink: bool,
    last_recovery_ms: Arc<AtomicI64>,
    tcp_connections: Arc<AtomicU64>,
    ready_connections: Arc<AtomicU64>,
    puback_timeouts: Arc<AtomicU64>,
    pingresp_timeouts: Arc<AtomicU64>,
    connect_refusals: Arc<AtomicU64>,
    suback_failures: Arc<AtomicU64>,
    realtime_offline_drops: Arc<AtomicU64>,
    realtime_lagged_drops: Arc<AtomicU64>,
}

struct Outbox {
    destination: String,
    capacity: u32,
    ttl_secs: u32,
    ttl_topics: Option<Vec<String>>,
    byte_limit: u64,
    full_rejections: AtomicU64,
    wake: Notify,
}

impl Outbox {
    // Bind a queued message to its cloud topic so a config edit cannot redirect replay.
    fn destination_for(&self, mapped: Option<&String>) -> std::borrow::Cow<'_, str> {
        match mapped {
            Some(remote) => format!("{}\0\0\0{remote}", self.destination).into(),
            None => self.destination.as_str().into(),
        }
    }
}

// The variable suffix starts at the first wildcard level, e.g. "a/+/b" -> ("a/", "+/b").
fn split_filter(filter: &str) -> (&str, &str) {
    filter.split_at(filter.find(['+', '#']).unwrap_or(filter.len()))
}

#[derive(Default)]
struct Routes {
    exact: HashMap<String, String>,
    patterns: Vec<(String, String)>,
}

impl Routes {
    fn insert(&mut self, source: String, target: String) {
        if source.contains(['+', '#']) {
            self.patterns.push((source, target));
        } else {
            self.exact.insert(source, target);
        }
    }

    fn lookup(&self, topic_name: &str) -> Option<(&str, &str)> {
        if let Some((source, target)) = self.exact.get_key_value(topic_name) {
            return Some((source, target));
        }
        self.patterns
            .iter()
            .find(|(s, _)| topic::matches(s, topic_name))
            .map(|(s, t)| (s.as_str(), t.as_str()))
    }

    fn translate(&self, name: &str) -> Option<String> {
        let (source, target) = self.lookup(name)?;
        let (prefix, suffix) = split_filter(source);
        if suffix.is_empty() {
            return Some(target.to_owned());
        }
        let (to, _) = split_filter(target);
        let mapped = match name.strip_prefix(prefix) {
            Some(rest) => format!("{to}{rest}"),
            None => to.strip_suffix('/')?.to_owned(), // '#' also matches the parent topic.
        };
        (valid_topic(&mapped) && topic::matches(target, &mapped)).then_some(mapped)
    }

    fn tag(&self, name: &str) -> Option<String> {
        let (source, target) = self.lookup(name)?;
        route_tag(source, target)
    }
}

fn route_tag(source: &str, target: &str) -> Option<String> {
    if source == target {
        None
    } else if source.contains(['+', '#']) {
        Some(format!("{source}\0{target}"))
    } else {
        Some(target.to_owned())
    }
}

impl Uplink {
    pub fn matches(&self, name: &str) -> bool {
        self.routes.exact.contains_key(name) || self.routes.translate(name).is_some()
    }

    pub fn check_size(&self, msg: &v4::Publish, limit: usize) -> io::Result<()> {
        let length = self
            .routes
            .translate(&msg.topic)
            .ok_or_else(|| invalid("unroutable uplink topic"))?
            .len();
        let overhead = if self.reliable(msg).is_some() { 4 } else { 2 };
        if length > u16::MAX as usize || length + overhead + msg.payload.len() > limit {
            return Err(invalid(
                "mapped uplink PUBLISH exceeds configured packet or topic size",
            ));
        }
        Ok(())
    }

    fn reliable(&self, msg: &v4::Publish) -> Option<&Outbox> {
        self.durable
            .as_deref()
            .filter(|_| msg.qos != QoS::AtMostOnce)
    }

    pub fn stats(&self, db: Option<&Connection>) -> io::Result<String> {
        // exchange() owns the only receiver, from successful handshake until disconnect.
        let ready = u8::from(self.messages.receiver_count() != 0);
        let last_recovery_ms = self.last_recovery_ms.load(Ordering::Relaxed);
        let ready_connections = self.ready_connections.load(Ordering::Relaxed);
        let tcp_connections = self.tcp_connections.load(Ordering::Relaxed);
        let offline = self.realtime_offline_drops.load(Ordering::Relaxed);
        let lagged = self.realtime_lagged_drops.load(Ordering::Relaxed);
        let puback = self.puback_timeouts.load(Ordering::Relaxed);
        let pingresp = self.pingresp_timeouts.load(Ordering::Relaxed);
        let refused = self.connect_refusals.load(Ordering::Relaxed);
        let suback = self.suback_failures.load(Ordering::Relaxed);
        let mut stats = format!(" bridge_ready={ready} bridge_tcp_connections_total={tcp_connections} bridge_ready_connections_total={ready_connections} bridge_last_recovery_ms={last_recovery_ms} bridge_realtime_offline_drops={offline} bridge_realtime_lagged_drops={lagged} bridge_puback_timeouts={puback} bridge_pingresp_timeouts={pingresp} bridge_connect_refusals={refused} bridge_suback_failures={suback}");
        if let Some(outbox) = &self.durable {
            let db = db.ok_or_else(|| invalid("durable bridge requires storage_db"))?;
            let (pending, pending_bytes, acknowledged, expired, oldest_age): (u64, u64, u64, u64, i64) = db
                .query_row(
                    "SELECT messages, bytes, acknowledged, expired, CASE WHEN messages=0 THEN 0 ELSE
                        (SELECT coalesce(max(0, unixepoch()-enqueued_at), -1)
                         FROM bridge_outbox ORDER BY id LIMIT 1) END FROM bridge_usage",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .map_err(io::Error::other)?;
            let limit = outbox.capacity;
            let byte_limit = outbox.byte_limit;
            let rejected = outbox.full_rejections.load(Ordering::Relaxed);
            stats.push_str(&format!(" bridge_uplink_pending={pending} bridge_uplink_limit={limit} bridge_uplink_pending_bytes={pending_bytes} bridge_uplink_oldest_age_secs={oldest_age} bridge_uplink_limit_bytes={byte_limit} bridge_uplink_full_rejections={rejected} bridge_uplink_acknowledged={acknowledged} bridge_uplink_expired={expired}"));
        }
        Ok(stats)
    }

    pub fn purge_expired(&self, db: &Connection) -> io::Result<Option<u64>> {
        if self.durable.is_none() {
            return Ok(None);
        }
        expire_waiting(db)?;
        next_expiry(db)
    }

    pub fn requires_storage(&self) -> bool {
        self.durable.is_some() || self.persistent_downlink
    }

    pub fn enqueue(
        &self,
        db: &Connection,
        msg: &v4::Publish,
        will: bool,
    ) -> io::Result<Option<u64>> {
        let Some(outbox) = self.reliable(msg) else {
            return Ok(None);
        };
        expire_waiting(db)?;
        let ttl = if outbox
            .ttl_topics
            .as_ref()
            .is_none_or(|filters| filters.iter().any(|f| topic::matches(f, &msg.topic)))
        {
            outbox.ttl_secs
        } else {
            0
        };
        let inserted = db
            .query_row(
                "INSERT INTO bridge_outbox(destination,topic,payload,enqueued_at,expires_at,remote_topic)
             SELECT ?1,?2,?3,unixepoch(),unixepoch()+nullif(?7,0),?8 FROM bridge_usage WHERE messages < ?4
             AND (?5 = 0 OR ?6 <= ?5 - bytes) RETURNING expires_at * 1000",
                params![
                    outbox.destination_for(self.routes.tag(&msg.topic).as_ref()).as_ref(),
                    msg.topic,
                    msg.payload.as_ref(),
                    outbox.capacity,
                    outbox.byte_limit,
                    msg.topic.len() + msg.payload.len(),
                    ttl, self.routes.translate(&msg.topic).ok_or_else(|| invalid("unroutable queued topic"))?
                ],
                |row| row.get::<_, Option<u64>>(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        if let Some(deadline) = inserted {
            return Ok(deadline);
        }

        outbox.full_rejections.fetch_add(1, Ordering::Relaxed);
        if !will {
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "bridge uplink queue full",
            ));
        }
        eprintln!("bridge uplink queue full: skipped will uplink");
        Ok(None)
    }

    pub fn forward(&self, msg: &v4::Publish) {
        if let Some(outbox) = self.reliable(msg) {
            outbox.wake.notify_one();
            return;
        }
        if self.messages.receiver_count() > 0 {
            let mut event = msg.clone();
            let Some(remote) = self.routes.translate(&event.topic) else {
                return;
            };
            event.topic = remote;
            event.qos = QoS::AtMostOnce;
            event.pkid = 0;
            event.dup = false;
            event.retain = false;
            if self.messages.send(event).is_ok() {
                return;
            }
        }
        self.realtime_offline_drops.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn open_outbox(
    db: &Connection,
    uplink: Option<&Uplink>,
    max_length: usize,
) -> io::Result<Option<u64>> {
    let queue = uplink.and_then(|u| u.durable.as_ref());
    if queue.is_some() {
        db.execute_batch("CREATE TABLE IF NOT EXISTS bridge_outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT, destination TEXT NOT NULL, topic TEXT NOT NULL, payload BLOB NOT NULL,
            sent INTEGER NOT NULL DEFAULT 0, enqueued_at INTEGER
        )").map_err(io::Error::other)?;
        crate::storage::add_column(db, "bridge_outbox", "sent", "INTEGER NOT NULL DEFAULT 0")?;
        crate::storage::add_column(db, "bridge_outbox", "enqueued_at", "INTEGER")?;
        crate::storage::add_column(db, "bridge_outbox", "expires_at", "INTEGER")?;
        db.execute_batch("CREATE INDEX IF NOT EXISTS bridge_outbox_expiry ON bridge_outbox(expires_at) WHERE expires_at IS NOT NULL").map_err(io::Error::other)?;
    } else if !db
        .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='bridge_outbox')", [], |row| row.get::<_, bool>(0))
        .map_err(io::Error::other)?
    {
        return Ok(None);
    }
    let Some((uplink, queue)) = uplink.zip(queue) else {
        let pending: bool = db
            .query_row("SELECT EXISTS(SELECT 1 FROM bridge_outbox)", [], |r| {
                r.get(0)
            })
            .map_err(io::Error::other)?;
        return if pending {
            Err(invalid(
                "pending bridge messages require durable uplink configuration",
            ))
        } else {
            Ok(None)
        };
    };
    crate::storage::add_column(db, "bridge_outbox", "remote_topic", "TEXT")?;
    let recovery = db.unchecked_transaction().map_err(io::Error::other)?;
    let mut expired = 0;
    {
        let mut purge = recovery
            .prepare("DELETE FROM bridge_outbox WHERE expires_at <= unixepoch() AND destination=?1")
            .map_err(io::Error::other)?;
        expired += purge
            .execute([&queue.destination])
            .map_err(io::Error::other)?;
        for tag in uplink
            .routes
            .exact
            .iter()
            .chain(uplink.routes.patterns.iter().map(|(s, t)| (s, t)))
            .filter_map(|(s, t)| route_tag(s, t))
        {
            expired += purge
                .execute([queue.destination_for(Some(&tag)).as_ref()])
                .map_err(io::Error::other)?;
        }
    }
    let mut stmt = recovery
        .prepare("SELECT destination,topic,length(payload),id,remote_topic FROM bridge_outbox")
        .map_err(io::Error::other)?;
    let mut rows = stmt.query([]).map_err(io::Error::other)?;
    let mut count = 0u64;
    let mut bytes = 0u64;
    let mut legacy = Vec::new();
    while let Some(row) = rows.next().map_err(io::Error::other)? {
        count += 1;
        let dest: String = row.get(0).map_err(io::Error::other)?;
        let topic: String = row.get(1).map_err(io::Error::other)?;
        let size: usize = row.get(2).map_err(io::Error::other)?;
        let id: i64 = row.get(3).map_err(io::Error::other)?;
        bytes += topic.len() as u64 + size as u64;
        let mapped = uplink.routes.translate(&topic);
        let saved: Option<String> = row.get(4).map_err(io::Error::other)?;
        if saved.is_none()
            && uplink
                .routes
                .lookup(&topic)
                .is_some_and(|(s, t)| s != t && t.contains(['+', '#']))
        {
            return Err(invalid("legacy wildcard outbox destination is ambiguous; drain with original version and routing before upgrade"));
        }
        if id <= 0
            || saved.as_ref().is_some_and(|t| Some(t) != mapped.as_ref())
            || dest != queue.destination_for(uplink.routes.tag(&topic).as_ref())
            || mapped.is_none()
            || count > u64::from(queue.capacity)
            || (queue.byte_limit != 0 && bytes > queue.byte_limit)
            || mapped
                .as_ref()
                .is_some_and(|t| t.len() > u16::MAX as usize || t.len() + size + 4 > max_length)
        {
            return Err(invalid(
                "pending bridge messages conflict with configured uplink or limits",
            ));
        }
        if saved.is_none() {
            legacy.push((
                id,
                mapped.ok_or_else(|| invalid("missing mapped destination"))?,
            ));
        }
    }
    drop(rows);
    drop(stmt);
    for (id, remote) in legacy {
        recovery
            .execute(
                "UPDATE bridge_outbox SET remote_topic=?2 WHERE id=?1",
                params![id, remote],
            )
            .map_err(io::Error::other)?;
    }
    // The sole writer rebuilds these transactional counters from the outbox at startup.
    recovery.execute_batch("CREATE TEMP TABLE bridge_usage(messages INTEGER NOT NULL, bytes INTEGER NOT NULL, acknowledged INTEGER NOT NULL, expired INTEGER NOT NULL);
            CREATE TEMP TRIGGER bridge_usage_insert AFTER INSERT ON main.bridge_outbox BEGIN
                UPDATE bridge_usage SET messages=messages+1, bytes=bytes+length(CAST(NEW.topic AS BLOB))+length(NEW.payload);
            END;
            CREATE TEMP TRIGGER bridge_usage_delete AFTER DELETE ON main.bridge_outbox BEGIN
                UPDATE bridge_usage SET acknowledged=acknowledged+(OLD.expires_at IS NULL), expired=expired+(OLD.expires_at IS NOT NULL), messages=messages-1, bytes=bytes-length(CAST(OLD.topic AS BLOB))-length(OLD.payload);
            END;").map_err(io::Error::other)?;
    recovery
        .execute(
            "INSERT INTO bridge_usage VALUES (?1,?2,0,?3)",
            params![count, bytes, expired],
        )
        .map_err(io::Error::other)?;
    let next = next_expiry(&recovery)?;
    recovery.commit().map_err(io::Error::other)?;
    Ok(next)
}

fn next_expiry(db: &Connection) -> io::Result<Option<u64>> {
    db.query_row(
        "SELECT min(expires_at)*1000 FROM bridge_outbox WHERE expires_at IS NOT NULL",
        [],
        |r| r.get(0),
    )
    .map_err(io::Error::other)
}

fn expire_waiting(db: &Connection) -> io::Result<()> {
    db.execute(
        "DELETE FROM bridge_outbox WHERE expires_at <= unixepoch()",
        [],
    )
    .map_err(io::Error::other)?;
    Ok(())
}

fn next_publish(
    db: &Connection,
    after_id: i64,
    busy: &[u16],
    persistent: bool,
    resumed: bool,
) -> io::Result<Option<(i64, v4::Publish)>> {
    let started = timing::start();
    expire_waiting(db)?;
    let next = db
        .query_row(
            "SELECT id,remote_topic,payload,sent,expires_at IS NOT NULL FROM bridge_outbox WHERE id > ?1 ORDER BY id LIMIT 1",
            [after_id],
            |row| {
                let id: i64 = row.get(0)?;
                let mut msg = v4::Publish::new(
                    row.get::<_, String>(1)?,
                    QoS::AtLeastOnce,
                    row.get::<_, Vec<u8>>(2)?,
                );
                // Packet identifier 1 is reserved for the downlink SUBSCRIBE.
                msg.pkid = 2 + (id % 65534) as u16;
                let sent: bool = row.get(3)?;
                msg.dup = resumed && sent;
                Ok((id, msg, sent, row.get::<_, bool>(4)?))
            },
        )
        .optional()
        .map_err(io::Error::other)?;
    let Some((id, msg, sent, has_expiry)) = next else {
        return Ok(None);
    };
    timing::record(started, "bridge_lookup");
    // Gaps left by expiry can put two live row IDs onto the same MQTT packet ID.
    if busy.contains(&msg.pkid) {
        return Ok(None);
    }
    if has_expiry || (persistent && !sent) {
        let started = timing::start();
        // Once selected for transmission, a QoS 1 message must survive until PUBACK.
        db.execute(
            "UPDATE bridge_outbox SET sent=?2, expires_at=NULL WHERE id=?1",
            params![id, persistent || sent],
        )
        .map_err(io::Error::other)?;
        timing::record(started, "bridge_mark");
    }
    Ok(Some((id, msg)))
}

struct InflightPublish {
    id: i64,
    pkid: u16,
    deadline: Instant,
    sent_at: Option<std::time::Instant>,
}

const INITIAL_RETRY_MS: u64 = 3_000;

fn retry_delay(ceiling_ms: &mut u64, max_ms: u64, sample: u32) -> Duration {
    let half = *ceiling_ms / 2;
    let delay = half + u64::from(sample) * half / u64::from(u32::MAX);
    *ceiling_ms = (*ceiling_ms * 2).min(max_ms);
    Duration::from_millis(delay)
}

enum LinkHistory {
    Starting,
    Online,
    Recovering(Instant),
}

pub struct Bridge {
    history: LinkHistory,
    retry_ceiling_ms: u64,
    retry_max_ms: u64,
    address: String,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    connect: BytesMut,
    subscribe: BytesMut,
    unsubscribe: BytesMut,
    downlink: Vec<String>,
    remote_to_local: Routes,
    downlink_qos: QoS,
    uplink_max_inflight: usize,
    pub uplink: Uplink,
}

impl Config {
    pub fn prepare(self) -> io::Result<Bridge> {
        let valid_string =
            |s: &str| !s.is_empty() && s.len() <= u16::MAX as usize && !s.contains('\0');
        if !valid_string(&self.client_id) {
            return Err(invalid("bridge requires a client_id"));
        }
        // Keep the canonical numeric endpoint used by existing durable outboxes.
        let (address, tls_host, loopback) =
            if let Ok(addr) = self.remote_address.parse::<SocketAddr>() {
                if addr.port() == 0 {
                    return Err(invalid("bridge remote_address port must be nonzero"));
                }
                (
                    addr.to_string(),
                    addr.ip().to_string(),
                    addr.ip().is_loopback(),
                )
            } else {
                let (host, port) = self
                    .remote_address
                    .rsplit_once(':')
                    .ok_or_else(|| invalid("bridge remote_address requires host:port"))?;
                DnsName::try_from(host).map_err(invalid)?;
                let port = port
                    .parse::<u16>()
                    .ok()
                    .filter(|p| *p != 0)
                    .ok_or_else(|| invalid("invalid bridge remote_address port"))?;
                let host = host.to_ascii_lowercase();
                (format!("{host}:{port}"), host, false)
            };
        let mut previous: Vec<&Route> = Vec::new();
        for route in self.local_to_remote.iter().chain(&self.remote_to_local) {
            if [&route.local_topic, &route.remote_topic]
                .iter()
                .any(|f| !valid_string(f) || !topic::valid_filter(f) || f.starts_with("$share/"))
                || split_filter(&route.local_topic).1 != split_filter(&route.remote_topic).1
            {
                return Err(invalid(
                    "invalid bridge route: wildcard suffixes must match",
                ));
            }
            if previous.iter().any(|p| {
                topic::overlap(&p.local_topic, &route.local_topic)
                    || topic::overlap(&p.remote_topic, &route.remote_topic)
            }) {
                return Err(invalid("overlapping bridge route topics"));
            }
            previous.push(route);
        }
        if previous.is_empty() {
            return Err(invalid("bridge requires at least one route"));
        }
        let remote_down: Vec<_> = self
            .remote_to_local
            .iter()
            .map(|r| r.remote_topic.clone())
            .collect();
        if let Some(topics) = &self.uplink_queue_ttl_topics {
            if self.uplink_queue_ttl_secs == 0 || topics.is_empty() {
                return Err(invalid(
                    "uplink_queue_ttl_topics requires filters and a positive uplink_queue_ttl_secs",
                ));
            }
            for filter in topics {
                if !valid_string(filter)
                    || !topic::valid_filter(filter)
                    || filter.starts_with("$share/")
                    || !self
                        .local_to_remote
                        .iter()
                        .any(|r| topic::overlap(filter, &r.local_topic))
                {
                    return Err(invalid(format!(
                        "invalid or unrouted uplink_queue_ttl_topics filter: {filter:?}"
                    )));
                }
            }
        }

        let retry_max_secs = self.retry_max_secs.unwrap_or(60);
        if !(3..=60).contains(&retry_max_secs) {
            return Err(invalid("retry_max_secs must be 3..60"));
        }
        let uplink_max_inflight = self.uplink_max_inflight.unwrap_or(1);
        if !(1..=16).contains(&uplink_max_inflight) {
            return Err(invalid("uplink_max_inflight must be 1..16"));
        }
        if self.uplink_queue_ttl_secs != 0 && self.local_to_remote_queue_max_messages == 0 {
            return Err(invalid(
                "uplink_queue_ttl_secs requires local_to_remote_queue_max_messages",
            ));
        }
        if self.uplink_queue_bytes != 0 && self.local_to_remote_queue_max_messages == 0 {
            return Err(invalid(
                "uplink_queue_bytes requires local_to_remote_queue_max_messages",
            ));
        }
        if self.local_to_remote_queue_max_messages > 0 && self.local_to_remote.is_empty() {
            return Err(invalid("durable uplink requires local_to_remote"));
        }
        if let Some(identity) = &self.uplink_queue_identity {
            if !valid_string(identity) || self.local_to_remote_queue_max_messages == 0 {
                return Err(invalid(
                    "uplink_queue_identity requires a nonempty identity and a durable uplink",
                ));
            }
        }
        let durable = (self.local_to_remote_queue_max_messages > 0).then(|| {
            let mut destination = format!(
                "{}\0{}\0{}\0{}\0{}",
                address,
                self.client_id,
                self.ca_cert_file.is_some(),
                self.server_name.as_deref().unwrap_or(""),
                self.username.as_deref().unwrap_or("")
            );
            if let Some(identity) = &self.uplink_queue_identity {
                destination.push_str("\0\0");
                destination.push_str(identity);
            }
            Arc::new(Outbox {
                destination,
                capacity: self.local_to_remote_queue_max_messages,
                ttl_secs: self.uplink_queue_ttl_secs,
                ttl_topics: self.uplink_queue_ttl_topics,
                byte_limit: self.uplink_queue_bytes,
                full_rejections: AtomicU64::new(0),
                wake: Notify::new(),
            })
        });
        let tls = if let Some(path) = self.ca_cert_file {
            let name = self.server_name.unwrap_or(tls_host);
            let mut roots = RootCertStore::empty();
            for cert in CertificateDer::pem_file_iter(path).map_err(io::Error::other)? {
                roots
                    .add(cert.map_err(io::Error::other)?)
                    .map_err(io::Error::other)?;
            }
            if roots.is_empty() {
                return Err(invalid("bridge ca_cert_file contains no certificates"));
            }
            let builder = ClientConfig::builder().with_root_certificates(roots);
            let config = match (self.cert_file, self.key_file) {
                (Some(cert), Some(key)) => {
                    let (certs, key) = crate::tls::load_identity(&cert, &key)?;
                    builder
                        .with_client_auth_cert(certs, key)
                        .map_err(io::Error::other)?
                }
                (None, None) => builder.with_no_client_auth(),
                _ => {
                    return Err(invalid(
                        "bridge cert_file and key_file must be set together",
                    ))
                }
            };
            Some((
                TlsConnector::from(Arc::new(config)),
                ServerName::try_from(name).map_err(invalid)?,
            ))
        } else {
            if self.cert_file.is_some() || self.key_file.is_some() {
                return Err(invalid("bridge client credentials require ca_cert_file"));
            }
            if !loopback || self.server_name.is_some() {
                return Err(invalid(
                    "non-loopback remote_address or server_name requires bridge ca_cert_file",
                ));
            }
            None
        };

        let downlink_qos = match self.downlink_qos {
            0 => QoS::AtMostOnce,
            1 if !remote_down.is_empty() => QoS::AtLeastOnce,
            _ => {
                return Err(invalid(
                    "downlink_qos must be 0 or 1 and QoS 1 requires remote_to_local",
                ))
            }
        };
        let mut packet = v4::Connect::new(self.client_id);
        packet.clean_session = downlink_qos == QoS::AtMostOnce;
        packet.keep_alive = 30;
        packet.login = match (self.username, self.password) {
            (None, None) => None,
            (Some(user), Some(secret)) if valid_string(&user) && valid_string(&secret) => {
                Some(v4::Login::new(user, secret))
            }
            _ => {
                return Err(invalid(
                    "bridge credentials require valid username and password",
                ))
            }
        };
        let mut connect = BytesMut::new();
        packet.write(&mut connect).map_err(invalid)?;
        let mut subscribe = BytesMut::new();
        if !remote_down.is_empty() {
            let mut sub = v4::Subscribe::new_many(
                remote_down
                    .iter()
                    .map(|t| v4::SubscribeFilter::new(t.clone(), downlink_qos)),
            );
            sub.pkid = 1;
            sub.write(&mut subscribe).map_err(invalid)?;
        }
        let mut unsubscribe = BytesMut::new();
        if !self.unsubscribe_remote_topics.is_empty() {
            if downlink_qos != QoS::AtLeastOnce {
                return Err(invalid("unsubscribe_remote_topics requires downlink_qos=1"));
            }
            for old in &self.unsubscribe_remote_topics {
                if !valid_string(old)
                    || !topic::valid_filter(old)
                    || old.starts_with("$share/")
                    || remote_down.contains(old)
                {
                    return Err(invalid(
                        "invalid or still active unsubscribe_remote_topics filter",
                    ));
                }
            }
            v4::Unsubscribe {
                pkid: 1,
                topics: self.unsubscribe_remote_topics,
            }
            .write(&mut unsubscribe)
            .map_err(invalid)?;
        }
        let mut up = Routes::default();
        for r in self.local_to_remote {
            up.insert(r.local_topic, r.remote_topic);
        }
        let mut down = Routes::default();
        for r in self.remote_to_local {
            down.insert(r.remote_topic, r.local_topic);
        }
        Ok(Bridge {
            history: LinkHistory::Starting,
            retry_ceiling_ms: INITIAL_RETRY_MS,
            retry_max_ms: retry_max_secs * 1000,
            address,
            tls,
            connect,
            subscribe,
            unsubscribe,
            downlink_qos,
            uplink_max_inflight,
            downlink: remote_down,
            remote_to_local: down,
            uplink: Uplink {
                last_recovery_ms: Arc::new(AtomicI64::new(-1)),
                tcp_connections: Arc::default(),
                ready_connections: Arc::default(),
                puback_timeouts: Arc::default(),
                pingresp_timeouts: Arc::default(),
                connect_refusals: Arc::default(),
                suback_failures: Arc::default(),
                realtime_offline_drops: Arc::default(),
                realtime_lagged_drops: Arc::default(),
                persistent_downlink: downlink_qos == QoS::AtLeastOnce,
                durable,
                routes: Arc::new(up),
                messages: broadcast::channel(QUEUE_DEPTH).0,
            },
        })
    }
}

async fn read_packet(
    stream: &mut (impl AsyncRead + Unpin),
    buf: &mut BytesMut,
    limit: usize,
) -> io::Result<v4::Packet> {
    loop {
        if let Some(&header) = buf.first() {
            if !matches!(
                header,
                0x20 | 0x30..=0x33 | 0x3a | 0x3b | 0x40 | 0x90 | 0xb0 | 0xd0
            ) {
                return Err(invalid("unexpected upstream MQTT header"));
            }
            if buf.get(1).is_some_and(|len| {
                (matches!(header, 0x20 | 0x40 | 0xb0) && *len != 2) || (header == 0xd0 && *len != 0)
            }) {
                return Err(invalid("unexpected upstream packet length"));
            }
            // mqttbytes extracts Session Present and discards the other CONNACK flag bits.
            if header == 0x20 && buf.get(2).is_some_and(|flags| flags & !1 != 0) {
                return Err(invalid("invalid upstream CONNACK flags"));
            }
        }
        match v4::read(buf, limit) {
            Ok(packet) => return Ok(packet),
            Err(mqttbytes::Error::InsufficientBytes(_)) => (),
            Err(error) => return Err(invalid(error)),
        }
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..count]);
    }
}

async fn connect_upstream(address: &str, budget: Duration) -> io::Result<TcpStream> {
    let end = Instant::now() + budget;
    let addresses: Vec<_> = timeout(budget, lookup_host(address)).await??.collect();
    let mut last_error = io::Error::new(io::ErrorKind::AddrNotAvailable, "no upstream addresses");
    for (index, addr) in addresses.iter().enumerate() {
        // Reserve time for later DNS answers if an earlier TCP handshake stalls.
        let remaining = end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "upstream TCP connect timeout",
            ));
        }
        let wait = remaining / (addresses.len() - index) as u32;
        match timeout(wait, TcpStream::connect(*addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(error)) => last_error = error,
            Err(_) => {
                last_error = io::Error::new(io::ErrorKind::TimedOut, "upstream TCP connect timeout")
            }
        }
    }
    Err(last_error)
}

impl Bridge {
    pub async fn run(mut self, worker: Worker, limit: usize) {
        loop {
            let result = self.connection(&worker, limit).await;
            if matches!(self.history, LinkHistory::Online) {
                self.history = LinkHistory::Recovering(Instant::now());
            }
            if let Err(error) = result {
                eprintln!("bridge {} disconnected: {error}", self.address);
            }
            let mut bytes = [0; 4];
            let sample = match getrandom::getrandom(&mut bytes) {
                Ok(()) => u32::from_ne_bytes(bytes),
                Err(_) => u32::MAX,
            };
            let delay = retry_delay(&mut self.retry_ceiling_ms, self.retry_max_ms, sample);
            eprintln!("bridge {} retry in {} ms", self.address, delay.as_millis());
            sleep(delay).await;
        }
    }

    async fn connection(&mut self, worker: &Worker, limit: usize) -> io::Result<()> {
        let deadline = Duration::from_secs(10);
        let stream = connect_upstream(&self.address, deadline).await?;
        self.uplink.tcp_connections.fetch_add(1, Ordering::Relaxed);
        if let Some((connector, name)) = &self.tls {
            let stream = timeout(deadline, connector.connect(name.clone(), stream)).await??;
            self.exchange(stream, worker, limit).await
        } else {
            self.exchange(stream, worker, limit).await
        }
    }

    async fn delivery(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        worker: &Worker,
        mut msg: v4::Publish,
        resumed: bool,
    ) -> io::Result<()> {
        let qos1 = msg.qos == QoS::AtLeastOnce;
        if qos1 && (self.downlink_qos != QoS::AtLeastOnce || msg.pkid == 0) {
            return Err(invalid("unexpected upstream QoS or packet identifier"));
        }
        let id = msg.pkid.to_be_bytes();
        if !valid_topic(&msg.topic) {
            return Err(invalid("invalid upstream publish topic"));
        }
        let local = self.remote_to_local.translate(&msg.topic);
        if let Some(local) = local {
            if !msg.retain {
                msg.topic = local;
                worker
                    .call(move |state| {
                        if state.sessions.config.reserved_topic(&msg.topic) {
                            return Ok(());
                        }
                        if msg.topic.len() > u16::MAX as usize
                            || msg.topic.len() + msg.payload.len() + (if qos1 { 4 } else { 2 })
                                > state.sessions.config.max_remaining_length
                        {
                            return Err(invalid("mapped downlink exceeds configured packet size"));
                        }
                        session::route(&state.sessions, &msg.into())
                    })
                    .await?;
            }
        } else if !resumed && !self.downlink.iter().any(|f| topic::matches(f, &msg.topic)) {
            return Err(invalid("upstream publication outside configured topics"));
        }
        if qos1 {
            write(stream, &[0x40, 2, id[0], id[1]]).await?;
        }
        Ok(())
    }

    async fn exchange(
        &mut self,
        mut stream: impl AsyncRead + AsyncWrite + Unpin,
        worker: &Worker,
        limit: usize,
    ) -> io::Result<()> {
        let mut buf = BytesMut::new();
        let persistent = self.downlink_qos == QoS::AtLeastOnce;
        let mut stage = "CONNECT/CONNACK";
        let resumed = timeout(Duration::from_secs(10), async {
            write(&mut stream, &self.connect).await?;
            let resumed = match read_packet(&mut stream, &mut buf, limit).await? {
                v4::Packet::ConnAck(ack)
                    if ack.code == v4::ConnectReturnCode::Success
                        && (persistent || !ack.session_present) =>
                {
                    ack.session_present
                }
                v4::Packet::ConnAck(ack) if !ack.session_present && ack.code != v4::ConnectReturnCode::Success => {
                    self.uplink.connect_refusals.fetch_add(1, Ordering::Relaxed);
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("bridge CONNECT refused: {:?}", ack.code)));
                }
                _ => return Err(invalid("unexpected bridge CONNECT response")),
            };
            if !self.subscribe.is_empty() {
                stage = "SUBSCRIBE/SUBACK";
                write(&mut stream, &self.subscribe).await?;
                loop {
                    match read_packet(&mut stream, &mut buf, limit).await? {
                        v4::Packet::SubAck(ack)
                            if ack.pkid == 1 && ack.return_codes.len() == self.downlink.len() =>
                        {
                            if let Some((filter, reason)) = self.downlink.iter().zip(&ack.return_codes).find(|(_, r)| {
                                **r != v4::SubscribeReasonCode::Success(self.downlink_qos)
                            }) {
                                self.uplink.suback_failures.fetch_add(1, Ordering::Relaxed);
                                let remote = filter;
                                return Err(io::Error::new(io::ErrorKind::InvalidData, format!(
                                    "bridge SUBACK requested QoS {}, received {reason:?} for {remote:?}",
                                    self.downlink_qos as u8
                                )));
                            }
                            break;
                        }
                        v4::Packet::Publish(msg) => {
                            self.delivery(&mut stream, worker, msg, resumed).await?
                        }
                        _ => {
                            return Err(invalid(
                                "bridge subscription refused or unexpected response",
                            ))
                        }
                    }
                }
            }
            if resumed && !self.unsubscribe.is_empty() {
                stage = "UNSUBSCRIBE/UNSUBACK";
                // Install the replacement subscription before removing the old one.
                write(&mut stream, &self.unsubscribe).await?;
                loop {
                    match read_packet(&mut stream, &mut buf, limit).await? {
                        v4::Packet::UnsubAck(ack) if ack.pkid == 1 => break,
                        v4::Packet::Publish(msg) => self.delivery(&mut stream, worker, msg, resumed).await?,
                        _ => return Err(invalid("unexpected bridge UNSUBSCRIBE response")),
                    }
                }
            }
            Ok::<_, io::Error>(resumed)
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("upstream MQTT handshake timeout during {stage}")))??;
        if let LinkHistory::Recovering(start) = self.history {
            self.uplink
                .last_recovery_ms
                .store(start.elapsed().as_millis() as i64, Ordering::Relaxed);
        }
        self.history = LinkHistory::Online;
        self.retry_ceiling_ms = INITIAL_RETRY_MS;
        let mut events = self.uplink.messages.subscribe();
        self.uplink
            .ready_connections
            .fetch_add(1, Ordering::Relaxed);
        eprintln!("bridge ready on {}", self.address);
        let mut clock = interval(Duration::from_secs(15));
        clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
        clock.tick().await;
        let mut awaiting_ping = false;
        let mut inflight: VecDeque<InflightPublish> = VecDeque::new();
        let window = self.uplink_max_inflight;
        let mut acknowledged_ids = Vec::new();
        let mut check_queue = self.uplink.durable.is_some();
        loop {
            if check_queue {
                check_queue = false;
                let acknowledged = std::mem::take(&mut acknowledged_ids);
                let queued = timing::start();
                let mut cursor = inflight.back().map_or(0, |item| item.id);
                let mut busy: Vec<u16> = inflight.iter().map(|item| item.pkid).collect();
                let next = worker
                    .call(move |s| {
                        timing::record(queued, "bridge_queue_wait");
                        let db = s.sessions.store.as_ref().expect("durable bridge database");
                        if !acknowledged.is_empty() {
                            let started = timing::start();
                            let tx = db.unchecked_transaction().map_err(io::Error::other)?;
                            for id in acknowledged {
                                if tx
                                    .execute("DELETE FROM bridge_outbox WHERE id=?1", [id])
                                    .map_err(io::Error::other)?
                                    != 1
                                {
                                    return Err(invalid("bridge queue entry missing"));
                                }
                            }
                            tx.commit().map_err(io::Error::other)?;
                            timing::record(started, "bridge_delete");
                        }
                        let mut batch = Vec::new();
                        // Bound prefetch memory when payloads approach the maximum packet size.
                        let mut payload_bytes = 0;
                        while busy.len() < window && payload_bytes < limit {
                            let Some((id, msg)) =
                                next_publish(db, cursor, &busy, persistent, resumed)?
                            else {
                                break;
                            };
                            payload_bytes += msg.payload.len();
                            busy.push(msg.pkid);
                            cursor = id;
                            batch.push((id, msg));
                        }
                        Ok(batch)
                    })
                    .await?;
                for (id, msg) in next {
                    let started = timing::start();
                    let mut bytes = BytesMut::new();
                    msg.write(&mut bytes).map_err(invalid)?;
                    write(&mut stream, &bytes).await?;
                    timing::record(started, "bridge_send");
                    inflight.push_back(InflightPublish {
                        id,
                        pkid: msg.pkid,
                        deadline: Instant::now() + Duration::from_secs(30),
                        sent_at: timing::start(),
                    });
                }
            }
            tokio::select! {
                _ = async { self.uplink.durable.as_ref().unwrap().wake.notified().await },
                    if self.uplink.durable.is_some() && inflight.len() < window => check_queue = true,
                packet = read_packet(&mut stream, &mut buf, limit) => match packet? {
                    v4::Packet::Publish(msg) => self.delivery(&mut stream, worker, msg, resumed).await?,
                    v4::Packet::PubAck(ack) => {
                        let sent = inflight.pop_front().filter(|item| item.pkid == ack.pkid)
                            .ok_or_else(|| invalid("unexpected bridge PUBACK"))?;
                        timing::record(sent.sent_at, "bridge_puback");
                        acknowledged_ids.push(sent.id);
                        // Consume only complete, matching PUBACKs already in the receive buffer.
                        while let Some(head) = inflight.front() {
                            let [hi, lo] = head.pkid.to_be_bytes();
                            if !buf.starts_with(&[0x40, 2, hi, lo]) {
                                break;
                            }
                            let _ = buf.split_to(4);
                            timing::record(head.sent_at, "bridge_puback");
                            acknowledged_ids.push(head.id);
                            inflight.pop_front();
                        }
                        check_queue = true;
                    }
                    v4::Packet::PingResp if awaiting_ping => awaiting_ping = false,
                    _ => return Err(invalid("unexpected upstream packet")),
                },
                event = events.recv() => match event {
                    Ok(msg) => {
                        let mut bytes = BytesMut::new();
                        msg.write(&mut bytes).map_err(invalid)?;
                        write(&mut stream, &bytes).await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        self.uplink.realtime_lagged_drops.fetch_add(n, Ordering::Relaxed);
                        eprintln!("bridge dropped {n} uplink events");
                    }
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                },
                _ = async { sleep_until(inflight.front().unwrap().deadline).await }, if !inflight.is_empty() => {
                    self.uplink.puback_timeouts.fetch_add(1, Ordering::Relaxed);
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "upstream PUBACK timeout"));
                }
                _ = clock.tick() => {
                    if awaiting_ping {
                        self.uplink.pingresp_timeouts.fetch_add(1, Ordering::Relaxed);
                        return Err(io::Error::new(io::ErrorKind::TimedOut, "upstream PINGRESP timeout"));
                    }
                    write(&mut stream, &[0xc0, 0]).await?;
                    awaiting_ping = true;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slow_upstream_keeps_latest_realtime_messages_and_counts_overflow() {
        let mut bridge = toml::from_str::<Config>(
            r#"
            remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="up", remote_topic="up"}]
            remote_to_local=[]
        "#,
        )
        .unwrap()
        .prepare()
        .unwrap();
        let uplink = bridge.uplink.clone();
        let worker = Worker::start(crate::Config::default(), Some(uplink.clone()))
            .await
            .unwrap();
        let (stream, mut peer) = tokio::io::duplex(32);
        let connect = bridge.connect.clone();
        let exchange = tokio::spawn(async move { bridge.exchange(stream, &worker, 1024).await });
        timeout(Duration::from_secs(3), async {
            let mut received = vec![0; connect.len()];
            peer.read_exact(&mut received).await.unwrap();
            assert_eq!(received.as_slice(), &connect[..]);
            write(&mut peer, &[0x20, 2, 0, 0]).await.unwrap();
            while uplink.messages.receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
            // Reading one byte of a larger frame leaves the upstream writer blocked.
            uplink.forward(&v4::Publish::new("up", QoS::AtMostOnce, vec![42; 128]));
            let mut buf = BytesMut::from(&[peer.read_u8().await.unwrap()][..]);
            let dropped = 5;
            for seq in 0..QUEUE_DEPTH + dropped {
                uplink.forward(&v4::Publish::new("up", QoS::AtMostOnce, seq.to_be_bytes()));
            }
            for expected in std::iter::once(vec![42; 128])
                .chain((dropped..QUEUE_DEPTH + dropped).map(|seq| seq.to_be_bytes().to_vec()))
            {
                let v4::Packet::Publish(msg) =
                    read_packet(&mut peer, &mut buf, 1024).await.unwrap()
                else {
                    panic!("expected upstream PUBLISH");
                };
                assert_eq!(msg.payload.as_ref(), expected);
            }
            let stats = uplink.stats(None).unwrap();
            assert!(stats
                .split_whitespace()
                .any(|s| s == "bridge_realtime_offline_drops=0"));
            assert!(stats
                .split_whitespace()
                .any(|s| s == "bridge_realtime_lagged_drops=5"));
        })
        .await
        .unwrap();
        drop(peer);
        assert_eq!(
            exchange.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn retry_windows_double_until_capped() {
        for (sample, divisor) in [(0, 2), (u32::MAX, 1)] {
            let mut ceiling = INITIAL_RETRY_MS;
            for upper in [3_000, 6_000, 12_000, 24_000, 48_000, 60_000, 60_000] {
                assert_eq!(
                    retry_delay(&mut ceiling, 60_000, sample),
                    Duration::from_millis(upper / divisor)
                );
            }
        }
    }

    #[test]
    fn configured_retry_cap_preserves_jitter() {
        let config = |seconds| {
            toml::from_str::<Config>(&format!(
                "remote_address='127.0.0.1:1883'\nclient_id='edge'\nretry_max_secs={seconds}\nlocal_to_remote=[{{local_topic='up',remote_topic='up'}}]"
            ))
            .unwrap()
            .prepare()
        };
        for seconds in [2, 61] {
            assert!(config(seconds).is_err());
        }
        let mut bridge = config(3).unwrap();
        for (sample, expected) in [(u32::MAX, 3000), (0, 1500), (u32::MAX, 3000)] {
            assert_eq!(
                retry_delay(&mut bridge.retry_ceiling_ms, bridge.retry_max_ms, sample),
                Duration::from_millis(expected)
            );
        }
    }

    #[test]
    fn obsolete_bridge_keys_are_rejected() {
        for field in [
            "uplink_routes",
            "downlink_routes",
            "uplink_topics",
            "downlink_topics",
            "remote_prefix",
            "ca_file",
            "client_cert_file",
            "client_key_file",
            "password_file",
            "upstream",
            "uplink_queue_messages",
        ] {
            let text = format!("remote_address='127.0.0.1:1883'\nclient_id='edge'\n{field}=[]");
            let Err(error) = toml::from_str::<Config>(&text) else {
                panic!("accepted {field}");
            };
            assert!(error.to_string().contains("unknown field"), "{error}");
        }
    }

    #[test]
    fn wildcard_routes_preserve_levels_and_system_topic_isolation() {
        let mut routes = Routes::default();
        routes.insert("car/#".into(), "fleet/001/#".into());
        assert_eq!(routes.translate("car").as_deref(), Some("fleet/001"));
        assert_eq!(
            routes.translate("car//a/").as_deref(),
            Some("fleet/001//a/")
        );
        routes.insert("incoming/+".into(), "+".into());
        assert_eq!(routes.translate("incoming/$SYS"), None);
        assert_eq!(routes.translate("incoming/"), None);
    }

    #[test]
    fn exact_routes_validate_names_conflicts_and_queued_destination() {
        let config = r#"
            client_id="edge"
            remote_address="127.0.0.1:1883"
            local_to_remote_queue_max_messages=2
            [[local_to_remote]]
            local_topic="reply"
            remote_topic="fleet/reply"
            [[remote_to_local]]
            remote_topic="fleet/query"
            local_topic="query"
        "#;
        let prepare = |s: &str| toml::from_str::<Config>(s).unwrap().prepare();
        for bad in [
            config.replace("fleet/query", "fleet/reply"),
            config.replace("fleet/query", "fleet/#"),
            config.replace("local_topic=\"query\"", "local_topic=\"reply\""),
        ] {
            assert!(prepare(&bad).is_err());
        }
        let bridge = prepare(config).unwrap();
        let db = Connection::open_in_memory().unwrap();
        open_outbox(&db, Some(&bridge.uplink), 1024).unwrap();
        let msg = v4::Publish::new("reply", QoS::AtLeastOnce, vec![1]);
        bridge.uplink.enqueue(&db, &msg, false).unwrap();
        let redirected = prepare(&config.replace("fleet/reply", "different")).unwrap();
        let error = open_outbox(&db, Some(&redirected.uplink), 1024).unwrap_err();
        assert!(error
            .to_string()
            .contains("pending bridge messages conflict"));
    }

    #[test]
    fn narrowing_a_wildcard_cannot_redirect_queued_messages() {
        let config = r#"client_id="edge"
            remote_address="127.0.0.1:1883"
            local_to_remote_queue_max_messages=2
            local_to_remote=[{local_topic="vehicle/#",remote_topic="fleet/#"}]"#;
        let prepare = |config: &str| toml::from_str::<Config>(config).unwrap().prepare().unwrap();
        let db = Connection::open_in_memory().unwrap();
        let original = prepare(config);
        open_outbox(&db, Some(&original.uplink), 1024).unwrap();
        let msg = v4::Publish::new("vehicle/001/status", QoS::AtLeastOnce, vec![1]);
        original.uplink.enqueue(&db, &msg, false).unwrap();
        let changed = prepare(&config.replace("vehicle/#", "vehicle/001/#"));
        assert!(open_outbox(&db, Some(&changed.uplink), 1024)
            .unwrap_err()
            .to_string()
            .contains("pending bridge messages conflict"));
        assert_eq!(
            next_publish(&db, 0, &[], false, false)
                .unwrap()
                .unwrap()
                .1
                .topic,
            "fleet/001/status"
        );
    }

    #[test]
    fn uplink_window_waits_for_wrapped_packet_id_before_marking_sent() {
        let config = r#"remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="up", remote_topic="up"}]
            local_to_remote_queue_max_messages=2"#;
        for invalid_window in [0, 17] {
            let config: Config =
                toml::from_str(&format!("{config}\nuplink_max_inflight={invalid_window}")).unwrap();
            assert!(config.prepare().is_err());
        }
        let bridge = toml::from_str::<Config>(config).unwrap().prepare().unwrap();
        let db = Connection::open_in_memory().unwrap();
        open_outbox(&db, Some(&bridge.uplink), 1024).unwrap();
        let msg = v4::Publish::new("up", QoS::AtLeastOnce, vec![1]);
        bridge.uplink.enqueue(&db, &msg, false).unwrap();
        let (id, first) = next_publish(&db, 0, &[], true, true).unwrap().unwrap();
        bridge.uplink.enqueue(&db, &msg, false).unwrap();
        db.execute(
            "UPDATE bridge_outbox SET id=?1 WHERE id>?2",
            params![id + 65534, id],
        )
        .unwrap();
        assert!(next_publish(&db, id, &[first.pkid], true, true)
            .unwrap()
            .is_none());
        let (_, second) = next_publish(&db, id, &[], true, true).unwrap().unwrap();
        assert_eq!(first.pkid, second.pkid);
        assert!(!second.dup);
    }

    #[test]
    fn durable_uplink_follows_the_local_transaction() {
        let bridge = toml::from_str::<Config>(
            r#"
            remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="up", remote_topic="up"}]
            remote_to_local=[]
            local_to_remote_queue_max_messages=1
        "#,
        )
        .unwrap()
        .prepare()
        .unwrap();
        let db = Connection::open_in_memory().unwrap();
        let uplink = &bridge.uplink;
        open_outbox(&db, Some(uplink), 1024).unwrap();
        let mut msg = v4::Publish::new("up", QoS::ExactlyOnce, vec![42]);
        let tx = db.unchecked_transaction().unwrap();
        uplink.enqueue(&tx, &msg, false).unwrap();
        tx.rollback().unwrap();
        assert!(next_publish(&db, 0, &[], false, false).unwrap().is_none());
        msg.qos = QoS::AtMostOnce;
        uplink.enqueue(&db, &msg, false).unwrap();
        assert!(next_publish(&db, 0, &[], false, false).unwrap().is_none());
        msg.qos = QoS::ExactlyOnce;
        uplink.enqueue(&db, &msg, false).unwrap();
        assert!(uplink.enqueue(&db, &msg, false).is_err());
        let (_, queued) = next_publish(&db, 0, &[], false, false).unwrap().unwrap();
        assert_eq!(
            (queued.qos, queued.payload),
            (QoS::AtLeastOnce, msg.payload)
        );
    }

    #[test]
    fn expired_backlog_releases_quota_but_inflight_survives() {
        let bridge = toml::from_str::<Config>(
            r#"
            remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="up", remote_topic="up"}]
            remote_to_local=[]
            local_to_remote_queue_max_messages=2
            uplink_queue_ttl_secs=60
        "#,
        )
        .unwrap()
        .prepare()
        .unwrap();
        let db = Connection::open_in_memory().unwrap();
        let uplink = &bridge.uplink;
        open_outbox(&db, Some(uplink), 1024).unwrap();
        let msg = v4::Publish::new("up", QoS::AtLeastOnce, vec![1]);
        uplink.enqueue(&db, &msg, false).unwrap();
        let (id, _) = next_publish(&db, 0, &[], false, false).unwrap().unwrap();
        uplink.enqueue(&db, &msg, false).unwrap();
        let ttl: i64 = db
            .query_row(
                "SELECT expires_at-enqueued_at FROM bridge_outbox WHERE id<>?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ttl, 60);
        db.execute(
            "UPDATE bridge_outbox SET expires_at=unixepoch() WHERE expires_at IS NOT NULL",
            [],
        )
        .unwrap();
        uplink.enqueue(&db, &msg, false).unwrap();
        db.execute(
            "UPDATE bridge_outbox SET expires_at=unixepoch() WHERE expires_at IS NOT NULL",
            [],
        )
        .unwrap();
        assert_eq!(
            next_publish(&db, 0, &[], false, false).unwrap().unwrap().0,
            id
        );
        let stats = uplink.stats(Some(&db)).unwrap();
        for field in [
            "bridge_uplink_pending=1",
            "bridge_uplink_expired=2",
            "bridge_uplink_acknowledged=0",
        ] {
            assert!(stats.split_whitespace().any(|s| s == field));
        }
    }

    #[test]
    fn byte_budget_counts_utf8_and_reclaims_space_only_on_commit() {
        let bridge = toml::from_str::<Config>(
            r#"
            remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="车", remote_topic="车"}]
            remote_to_local=[]
            local_to_remote_queue_max_messages=3
            uplink_queue_bytes=8
        "#,
        )
        .unwrap()
        .prepare()
        .unwrap();
        let db = Connection::open_in_memory().unwrap();
        let uplink = &bridge.uplink;
        open_outbox(&db, Some(uplink), 1024).unwrap();
        let msg = v4::Publish::new("车", QoS::AtLeastOnce, vec![42]);
        uplink.enqueue(&db, &msg, false).unwrap();
        uplink.enqueue(&db, &msg, false).unwrap();
        let tx = db.unchecked_transaction().unwrap();
        tx.execute("DELETE FROM bridge_outbox WHERE id=1", [])
            .unwrap();
        tx.rollback().unwrap();
        assert_eq!(
            uplink.enqueue(&db, &msg, false).unwrap_err().kind(),
            io::ErrorKind::QuotaExceeded
        );
        db.execute("DELETE FROM bridge_outbox WHERE id=1", [])
            .unwrap();
        uplink.enqueue(&db, &msg, false).unwrap();
        assert!(uplink
            .stats(Some(&db))
            .unwrap()
            .contains(" bridge_uplink_pending_bytes=8 "));
    }

    #[test]
    fn resumed_session_retries_only_a_previously_sent_uplink() {
        let bridge = toml::from_str::<Config>(
            r#"
            remote_address="127.0.0.1:1883"
            client_id="edge"
            local_to_remote=[{local_topic="up", remote_topic="up"}]
            remote_to_local=[{local_topic="down", remote_topic="down"}]
            downlink_qos=1
            local_to_remote_queue_max_messages=8
        "#,
        )
        .unwrap()
        .prepare()
        .unwrap();
        let db = Connection::open_in_memory().unwrap();
        // Start with an outbox created by the earlier clean-session bridge.
        db.execute_batch(
            "CREATE TABLE bridge_outbox (id INTEGER PRIMARY KEY AUTOINCREMENT,
            destination TEXT NOT NULL, topic TEXT NOT NULL, payload BLOB NOT NULL)",
        )
        .unwrap();
        let destination = &bridge.uplink.durable.as_ref().unwrap().destination;
        assert_eq!(destination, "127.0.0.1:1883\0edge\0false\0\0");
        db.execute(
            "INSERT INTO bridge_outbox(destination,topic,payload) VALUES (?1,'up',X'01')",
            [destination],
        )
        .unwrap();
        open_outbox(&db, Some(&bridge.uplink), 1024).unwrap();
        assert!(bridge
            .uplink
            .stats(Some(&db))
            .unwrap()
            .contains(" bridge_uplink_oldest_age_secs=-1 "));
        bridge
            .uplink
            .enqueue(
                &db,
                &v4::Publish::new("up", QoS::AtLeastOnce, vec![1]),
                false,
            )
            .unwrap();
        let (_, first) = next_publish(&db, 0, &[], true, true).unwrap().unwrap();
        assert!(!first.dup);
        let (_, retry) = next_publish(&db, 0, &[], true, true).unwrap().unwrap();
        assert!(retry.dup);
        assert_eq!(retry.pkid, first.pkid);
        let (_, new_session) = next_publish(&db, 0, &[], true, false).unwrap().unwrap();
        assert!(!new_session.dup);
    }

    #[test]
    fn routes_are_disjoint_and_remote_transport_is_authenticated() {
        let config = r#"remote_address="127.0.0.1:1883"
client_id="edge"
local_to_remote=[{local_topic="up", remote_topic="up"}]
remote_to_local=[{local_topic="down", remote_topic="down"}]"#;
        let durable =
            format!("{config}\nlocal_to_remote_queue_max_messages=2\nuplink_queue_ttl_secs=60");
        for (text, ok) in [
            (config.to_string(), true),
            (format!("{config}\nuplink_queue_ttl_topics=['up']"), false),
            (format!("{durable}\nuplink_queue_ttl_topics=[]"), false),
            (
                format!("{durable}\nuplink_queue_ttl_topics=['down']"),
                false,
            ),
            (format!("{durable}\nuplink_queue_ttl_topics=['up#']"), false),
            (format!("{durable}\nuplink_queue_ttl_topics=['up/#']"), true),
            (format!("{config}\nuplink_queue_identity='fleet-a'"), false),
            (
                format!("{config}\nlocal_to_remote_queue_max_messages=1\nuplink_queue_identity=''"),
                false,
            ),
            (format!("{config}\nuplink_queue_bytes=8"), false),
            (config.replace("down\"", "up\""), false),
            (config.replace("down\"", "down/#\""), true),
            (config.replace("down\"", "up/#\""), false),
            (config.replace("127.0.0.1", "192.0.2.5"), false),
            (config.replace("127.0.0.1", "localhost"), false),
            (config.replace("127.0.0.1", "[::1]"), true),
            (config.replace("1883", "0"), false),
            (
                config.replace(
                    "remote_to_local=[{local_topic=\"down\", remote_topic=\"down\"}]",
                    "remote_to_local=[]",
                ),
                true,
            ),
        ] {
            assert_eq!(
                toml::from_str::<Config>(&text).unwrap().prepare().is_ok(),
                ok
            );
        }
    }
}
