use crate::session::Publish;
use crate::{invalid, valid_topic, Config};
use mqttbytes::QoS;
use rusqlite::{params, Connection, OpenFlags};
use std::{collections::HashMap, io, path::Path, time::Duration};

pub fn open(
    path: &Path,
    retained: &mut HashMap<String, Retained>,
    config: &Config,
) -> io::Result<Connection> {
    if path.as_os_str().is_empty() || path == Path::new(":memory:") {
        return Err(invalid("retained_db needs a filesystem path"));
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
    )
    .map_err(io::Error::other)?;
    db.busy_timeout(Duration::ZERO).map_err(io::Error::other)?;
    db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA synchronous=EXTRA;")
        .map_err(io::Error::other)?;
    if let Some(crate::JournalMode::Wal) = config.storage_journal_mode {
        let mode: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(|err| io::Error::other(format!("enable SQLite WAL: {err}")))?;
        if mode != "wal" {
            return Err(io::Error::other(format!("SQLite refused WAL, mode={mode}")));
        }
    }
    db.execute_batch(
        "BEGIN EXCLUSIVE;
        CREATE TABLE IF NOT EXISTS retained (
            topic TEXT PRIMARY KEY NOT NULL, qos INTEGER NOT NULL, payload BLOB NOT NULL, publisher TEXT
        );
        COMMIT;",
    )
    .map_err(io::Error::other)?;
    let has_publisher: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('retained') WHERE name='publisher')",
            [],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    if !has_publisher {
        db.execute("ALTER TABLE retained ADD COLUMN publisher TEXT", [])
            .map_err(io::Error::other)?;
    }
    add_column(&db, "retained", "expires_at", "INTEGER")?;
    add_column(&db, "retained", "payload_format", "INTEGER")?;
    add_column(&db, "retained", "user_properties", "BLOB")?;
    db.execute(
        "DELETE FROM retained WHERE expires_at <= ?1",
        [crate::session::now_ms()?],
    )
    .map_err(io::Error::other)?;
    {
        let mut query = db
            .prepare(
                "SELECT topic, qos, payload, publisher, expires_at, payload_format, user_properties FROM retained",
            )
            .map_err(io::Error::other)?;
        let mut available = config.max_retained_bytes;
        let mut rows = query.query([]).map_err(io::Error::other)?;
        while let Some(row) = rows.next().map_err(io::Error::other)? {
            let topic: String = row.get(0).map_err(io::Error::other)?;
            if config.reserved_topic(&topic) {
                continue;
            }
            let qos = match row.get::<_, u8>(1).map_err(io::Error::other)? {
                0 => QoS::AtMostOnce,
                1 => QoS::AtLeastOnce,
                2 => QoS::ExactlyOnce,
                _ => return Err(invalid("invalid stored QoS")),
            };
            let payload = row
                .get_ref(2)
                .map_err(io::Error::other)?
                .as_blob()
                .map_err(io::Error::other)?;
            if !valid_topic(&topic) || payload.is_empty() || topic.len() > usize::from(u16::MAX) {
                return Err(invalid("invalid retained record"));
            }
            if retained.len() >= config.max_retained_topics {
                return Err(invalid("stored messages exceed retained topic limit"));
            }
            let props = stored_forwarded_properties(row, 6)?;
            let header_bytes = if qos == QoS::AtMostOnce { 2 } else { 4 };
            if topic.len() + payload.len() + props.len() + header_bytes
                > config.max_remaining_length
            {
                return Err(invalid(
                    "stored retained publish exceeds max_remaining_length",
                ));
            }
            available = available
                .checked_sub(topic.len() + payload.len() + props.len())
                .ok_or_else(|| invalid("stored messages exceed retained byte limit"))?;
            let mut msg = Publish::new(&topic, qos, payload.to_vec());
            msg.expires_at = row.get(4).map_err(io::Error::other)?;
            msg.forwarded_properties = props;
            msg.payload_format = row.get(5).map_err(io::Error::other)?;
            msg.retain = true;
            retained.insert(
                topic,
                Retained {
                    msg,
                    publisher: row.get(3).map_err(io::Error::other)?,
                },
            );
        }
    }
    Ok(db)
}

fn stored_forwarded_properties(row: &rusqlite::Row<'_>, index: usize) -> io::Result<bytes::Bytes> {
    let bytes = row
        .get::<_, Option<Vec<u8>>>(index)
        .map_err(io::Error::other)?
        .unwrap_or_default();
    // The original user_properties column holds wire-encoded forwarded properties.
    crate::mqtt5::read_forwarded_properties(&bytes, |_, _| {}).map_err(invalid)?;
    Ok(bytes.into())
}

pub(crate) fn add_column(db: &Connection, table: &str, column: &str, kind: &str) -> io::Result<()> {
    let exists: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name=?2)",
            [table, column],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    if !exists {
        db.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {kind}"),
            [],
        )
        .map_err(io::Error::other)?;
    }
    Ok(())
}

pub fn clear_retained(db: &Connection, topic: &str) -> io::Result<()> {
    db.execute("DELETE FROM retained WHERE topic=?1", [topic])
        .map_err(io::Error::other)?;
    Ok(())
}

pub fn save(db: &Connection, msg: &Publish, publisher: Option<&str>) -> io::Result<()> {
    if msg.payload.is_empty() {
        return clear_retained(db, &msg.topic);
    } else {
        db.execute(
            "INSERT INTO retained(topic,qos,payload,publisher,expires_at,payload_format,user_properties) VALUES (?1,?2,?3,?4,?5,?6,?7)
                    ON CONFLICT(topic) DO UPDATE SET qos=excluded.qos, payload=excluded.payload, publisher=excluded.publisher, expires_at=excluded.expires_at, payload_format=excluded.payload_format, user_properties=excluded.user_properties",
            params![msg.topic, msg.qos as u8, msg.payload.as_ref(),publisher,msg.expires_at,msg.payload_format,msg.forwarded_properties.as_ref()],
        )
    }
    .map_err(io::Error::other)?;
    Ok(())
}

use crate::{
    auth,
    session::{Broker, Pending, Retained, Session, Stage, Subscription},
    topic,
};
use bytes::BytesMut;
use mqttbytes::v4::{self, Packet};
use std::{cell::RefCell, rc::Rc};

#[derive(Clone)]
pub struct DiskSession {
    pub db: Rc<Connection>,
    pub id: String,
}

impl DiskSession {
    pub fn create(&self, principal: Option<&str>) -> io::Result<()> {
        self.db
            .execute(
                "INSERT OR REPLACE INTO sessions(id,principal) VALUES (?1,?2)",
                params![self.id, principal],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn expiry(&self, interval: Option<u32>, deadline: Option<u64>) -> io::Result<()> {
        if let Some(interval) = interval {
            self.db.execute(
                "INSERT OR REPLACE INTO session_expiry(id,interval,deadline) VALUES (?1,?2,?3)",
                params![self.id, interval, deadline],
            )
        } else {
            self.db
                .execute("DELETE FROM session_expiry WHERE id=?1", [&self.id])
        }
        .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn save_will(
        &self,
        msg: &Publish,
        deadline: u64,
        expiry: Option<u32>,
        online_delay: Option<u32>,
    ) -> io::Result<()> {
        self.db.execute("INSERT OR REPLACE INTO delayed_wills(id,deadline,topic,qos,retain,payload,expiry_interval,payload_format,user_properties,online_delay) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![self.id,deadline,msg.topic,msg.qos as u8,msg.retain,msg.payload.as_ref(),expiry,msg.payload_format,msg.forwarded_properties.as_ref(),online_delay]).map_err(io::Error::other)?;
        Ok(())
    }

    pub fn clear_will(&self) -> io::Result<()> {
        self.db
            .execute("DELETE FROM delayed_wills WHERE id=?1", [&self.id])
            .map_err(io::Error::other)?;
        Ok(())
    }

    fn load_will(&self, max_length: usize) -> io::Result<Option<(u64, Publish, Option<u32>)>> {
        let mut query = self.db.prepare("SELECT deadline,topic,qos,retain,payload,expiry_interval,payload_format,user_properties FROM delayed_wills WHERE id=?1").map_err(io::Error::other)?;
        let mut rows = query.query([&self.id]).map_err(io::Error::other)?;
        let Some(row) = rows.next().map_err(io::Error::other)? else {
            return Ok(None);
        };
        let topic: String = row.get(1).map_err(io::Error::other)?;
        let level: u8 = row.get(2).map_err(io::Error::other)?;
        let payload: Vec<u8> = row.get(4).map_err(io::Error::other)?;
        let properties = stored_forwarded_properties(row, 7)?;
        if level > 2
            || !valid_topic(&topic)
            || topic.len() > u16::MAX as usize
            || topic.len() + payload.len() + properties.len() + 2 + 2 * usize::from(level != 0)
                > max_length
        {
            return Err(invalid("invalid stored delayed will"));
        }
        let mut msg = Publish::new(topic, mqttbytes::qos(level).map_err(invalid)?, payload);
        msg.retain = row.get(3).map_err(io::Error::other)?;
        msg.payload_format = row.get(6).map_err(io::Error::other)?;
        msg.forwarded_properties = properties;
        Ok(Some((
            row.get(0).map_err(io::Error::other)?,
            msg,
            row.get(5).map_err(io::Error::other)?,
        )))
    }

    pub fn delete(&self) -> io::Result<()> {
        self.db
            .execute("DELETE FROM sessions WHERE id=?1", [&self.id])
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn subscribe(&self, filter: &str, sub: Subscription) -> io::Result<()> {
        self.db
            .execute(
                "INSERT OR REPLACE INTO subscriptions VALUES (?1,?2,?3)",
                params![self.id, filter, sub.qos as u8],
            )
            .map_err(io::Error::other)?;
        // Replacing the parent row clears its previous options through ON DELETE CASCADE.
        if let Some(identifier) = sub.identifier {
            self.db
                .execute(
                    "INSERT INTO subscription_ids(id,filter,identifier) VALUES (?1,?2,?3)",
                    params![self.id, filter, identifier],
                )
                .map_err(io::Error::other)?;
        }
        if sub.preserve_retain {
            self.db
                .execute(
                    "INSERT INTO preserve_retain(id,filter) VALUES (?1,?2)",
                    params![self.id, filter],
                )
                .map_err(io::Error::other)?;
        }
        if sub.no_local {
            self.db
                .execute(
                    "INSERT INTO no_local(id,filter) VALUES (?1,?2)",
                    params![self.id, filter],
                )
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub fn unsubscribe(&self, filter: &str) -> io::Result<()> {
        self.db
            .execute(
                "DELETE FROM subscriptions WHERE id=?1 AND filter=?2",
                params![self.id, filter],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn enqueue(&self, msg: &Publish, stage: Stage) -> io::Result<()> {
        if msg.qos == QoS::AtMostOnce {
            return Ok(());
        }
        let mut frame = BytesMut::new();
        msg.write(&mut frame).map_err(invalid)?;
        self.db
            .execute(
                "INSERT INTO pending(id,mid,stage,frame,expires_at,payload_format,user_properties) VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    self.id,
                    msg.pkid,
                    stage as u8,
                    frame.as_ref(),
                    msg.expires_at,
                    msg.payload_format,
                    msg.forwarded_properties.as_ref()
                ],
            )
            .map_err(io::Error::other)?;
        if !msg.subscription_ids.is_empty() {
            let ids: Vec<u8> = msg
                .subscription_ids
                .iter()
                .flat_map(|id| id.to_be_bytes())
                .collect();
            self.db
                .execute(
                    "INSERT INTO pending_ids(id,mid,identifiers) VALUES (?1,?2,?3)",
                    params![self.id, msg.pkid, ids],
                )
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub fn stage(&self, mid: u16, stage: Stage) -> io::Result<()> {
        let update = if stage == Stage::Released {
            "UPDATE pending SET stage=?3, seq=(SELECT MAX(seq)+1 FROM pending) WHERE id=?1 AND mid=?2"
        } else {
            "UPDATE pending SET stage=?3 WHERE id=?1 AND mid=?2"
        };
        self.db
            .execute(update, params![self.id, mid, stage as u8])
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn remove_pending(&self, mid: u16) -> io::Result<()> {
        self.db
            .execute(
                "DELETE FROM pending WHERE id=?1 AND mid=?2",
                params![self.id, mid],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn receive(&self, mid: u16) -> io::Result<()> {
        self.db
            .execute("INSERT INTO received VALUES (?1,?2)", params![self.id, mid])
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn finish(&self, mid: u16) -> io::Result<()> {
        self.db
            .execute(
                "DELETE FROM received WHERE id=?1 AND mid=?2",
                params![self.id, mid],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }
}

pub fn restore(
    db: &Rc<Connection>,
    broker: &mut Broker,
    limit: usize,
    accounts: Option<&auth::Accounts>,
) -> io::Result<()> {
    db.execute_batch("PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY NOT NULL, principal TEXT);
        CREATE TABLE IF NOT EXISTS delayed_wills(id TEXT PRIMARY KEY REFERENCES sessions ON DELETE CASCADE, deadline INTEGER NOT NULL, topic TEXT NOT NULL, qos INTEGER NOT NULL, retain INTEGER NOT NULL, payload BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS session_expiry(id TEXT PRIMARY KEY REFERENCES sessions ON DELETE CASCADE, interval INTEGER NOT NULL, deadline INTEGER);
        CREATE TABLE IF NOT EXISTS subscriptions(id TEXT REFERENCES sessions ON DELETE CASCADE, filter TEXT, qos INTEGER, PRIMARY KEY(id,filter));
        CREATE TABLE IF NOT EXISTS subscription_ids(id TEXT NOT NULL, filter TEXT NOT NULL, identifier INTEGER NOT NULL CHECK(identifier BETWEEN 1 AND 268435455), PRIMARY KEY(id,filter), FOREIGN KEY(id,filter) REFERENCES subscriptions(id,filter) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS preserve_retain(id TEXT NOT NULL, filter TEXT NOT NULL, PRIMARY KEY(id,filter), FOREIGN KEY(id,filter) REFERENCES subscriptions(id,filter) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS no_local(id TEXT NOT NULL, filter TEXT NOT NULL, PRIMARY KEY(id,filter), FOREIGN KEY(id,filter) REFERENCES subscriptions(id,filter) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS received(id TEXT REFERENCES sessions ON DELETE CASCADE, mid INTEGER, PRIMARY KEY(id,mid));
        CREATE TABLE IF NOT EXISTS pending(seq INTEGER PRIMARY KEY, id TEXT REFERENCES sessions ON DELETE CASCADE, mid INTEGER, stage INTEGER, frame BLOB, UNIQUE(id,mid));
        CREATE TABLE IF NOT EXISTS pending_ids(id TEXT NOT NULL, mid INTEGER NOT NULL, identifiers BLOB NOT NULL, PRIMARY KEY(id,mid), FOREIGN KEY(id,mid) REFERENCES pending(id,mid) ON DELETE CASCADE);").map_err(io::Error::other)?;
    let tx = db.unchecked_transaction().map_err(io::Error::other)?;
    add_column(db, "delayed_wills", "online_delay", "INTEGER")?;
    // An online marker survived a crash. Start the disconnect delay once, at recovery.
    db.execute("UPDATE delayed_wills SET deadline=?1 + 1000 * online_delay, online_delay=NULL WHERE online_delay IS NOT NULL", [crate::session::now_ms()?]).map_err(io::Error::other)?;
    add_column(db, "delayed_wills", "expiry_interval", "INTEGER")?;
    add_column(db, "pending", "expires_at", "INTEGER")?;
    add_column(db, "pending", "payload_format", "INTEGER")?;
    add_column(db, "pending", "user_properties", "BLOB")?;
    add_column(db, "delayed_wills", "payload_format", "INTEGER")?;
    add_column(db, "delayed_wills", "user_properties", "BLOB")?;
    db.execute(
        "DELETE FROM pending WHERE stage=0 AND expires_at<=?1",
        [crate::session::now_ms()?],
    )
    .map_err(io::Error::other)?;
    let sessions = db
        .prepare("SELECT id,principal,interval,deadline FROM sessions LEFT JOIN session_expiry USING(id)")
        .map_err(io::Error::other)?
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?,r.get::<_, Option<u32>>(2)?,r.get::<_, Option<u64>>(3)?))
        })
        .map_err(io::Error::other)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let mut remaining = broker.config.max_total_pending_bytes;
    let now = crate::session::now_ms()?;
    let mut live_count = 0;
    for (id, principal, interval, deadline) in sessions {
        let disk = DiskSession {
            db: db.clone(),
            id: id.clone(),
        };
        let deadline = if let Some(seconds) = interval {
            let end = deadline.unwrap_or(now + u64::from(seconds) * 1000);

            if deadline.is_none() {
                disk.expiry(interval, Some(end))?;
            }
            broker.schedule_expiry(end);
            Some(end)
        } else {
            None
        };
        let account = match (accounts, principal.as_ref()) {
            (None, None) => None,
            (Some(users), Some(user)) if users.contains_key(user) => users.get(user),
            (Some(_), Some(_)) => {
                disk.delete()?;
                continue;
            }
            _ => {
                return Err(invalid(
                    "stored sessions use a different authentication mode",
                ))
            }
        };
        let stored_will = disk.load_will(broker.config.max_remaining_length)?;
        let stored_will = match stored_will {
            Some((_, ref msg, _))
                if broker.config.reserved_topic(&msg.topic)
                    || account.is_some_and(|a| !a.may_publish(&msg.topic)) =>
            {
                disk.clear_will()?;
                None
            }
            other => other,
        };
        let expired = deadline.is_some_and(|end| end <= now);
        if expired && stored_will.is_none() {
            disk.delete()?;
            continue;
        }
        live_count += usize::from(!expired);
        if id.is_empty() || id.contains('\0') || live_count > limit {
            return Err(invalid(
                "invalid stored client ID or persistent session quota exceeded",
            ));
        }
        let mut session = Session {
            client_id: id.clone(),
            principal,
            persistent: true,
            expiry_interval: interval,
            deadline,
            ..Default::default()
        };
        if let Some((due, msg, expiry)) = stored_will {
            let due = deadline.map_or(due, |end| due.min(end));
            session.will_expiry = expiry;
            session.will = Some(msg);
            session.will_deadline = Some(due);
            broker.schedule_expiry(due);
        }
        if expired {
            session.disk = Some(disk);
            broker
                .peers
                .get_mut()
                .insert(id, Rc::new(RefCell::new(session)));
            continue;
        }
        let mut query = db
            .prepare("SELECT filter,qos,preserve_retain.id IS NOT NULL,no_local.id IS NOT NULL,identifier FROM subscriptions LEFT JOIN subscription_ids USING(id,filter) LEFT JOIN preserve_retain USING(id,filter) LEFT JOIN no_local USING(id,filter) WHERE subscriptions.id=?1")
            .map_err(io::Error::other)?;
        let filters = query
            .query_map([&id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u8>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, bool>(3)?,
                    r.get::<_, Option<u32>>(4)?,
                ))
            })
            .map_err(io::Error::other)?;
        let mut revoked = Vec::new();
        for row in filters {
            let (filter, level, preserve_retain, no_local, identifier) =
                row.map_err(io::Error::other)?;
            let qos = mqttbytes::qos(level).map_err(invalid)?;
            if !topic::valid_filter(&filter) {
                return Err(invalid("invalid stored filter"));
            }
            if !topic::valid_subscription(&filter)
                || account.is_some_and(|a| !a.may_subscribe(&filter))
            {
                revoked.push(filter);
            } else {
                if broker
                    .config
                    .max_session_subscriptions
                    .is_some_and(|n| session.topics.len() >= n)
                {
                    return Err(invalid("stored session exceeds subscription limit"));
                }
                session.topics.insert(
                    filter,
                    Subscription {
                        qos,
                        identifier,
                        preserve_retain,
                        no_local,
                    },
                );
            }
        }
        for filter in revoked {
            disk.unsubscribe(&filter)?;
        }
        let mut query = db
            .prepare("SELECT mid,stage,frame,expires_at,identifiers,payload_format,user_properties FROM pending LEFT JOIN pending_ids USING(id,mid) WHERE id=?1 ORDER BY seq")
            .map_err(io::Error::other)?;
        let mut rows = query.query([&id]).map_err(io::Error::other)?;
        let mut denied = Vec::new();
        while let Some(row) = rows.next().map_err(io::Error::other)? {
            let blob = row
                .get_ref(2)
                .map_err(io::Error::other)?
                .as_blob()
                .map_err(io::Error::other)?;
            if blob.len() > broker.config.max_remaining_length + 5 {
                return Err(invalid(
                    "stored pending publish exceeds max_remaining_length",
                ));
            }
            let mut frame = BytesMut::from(blob);
            let Packet::Publish(msg) =
                v4::read(&mut frame, broker.config.max_remaining_length).map_err(invalid)?
            else {
                return Err(invalid("invalid stored publish"));
            };
            let mut subscription_ids = Vec::new();
            if let Some(bytes) = row.get::<_, Option<Vec<u8>>>(4).map_err(io::Error::other)? {
                let (ids, tail) = bytes.as_chunks::<4>();
                if !tail.is_empty() {
                    return Err(invalid("invalid stored subscription identifiers"));
                }
                for id in ids {
                    let id = u32::from_be_bytes(*id);
                    if !(1..=268_435_455).contains(&id) {
                        return Err(invalid("invalid stored subscription identifier"));
                    }
                    subscription_ids.push(id);
                }
            }
            let msg = Publish {
                subscription_ids,
                packet: msg,
                forwarded_properties: stored_forwarded_properties(row, 6)?,
                payload_format: row.get(5).map_err(io::Error::other)?,
                expires_at: row.get(3).map_err(io::Error::other)?,
            };
            if msg.packet.len() + msg.forwarded_properties.len()
                > broker.config.max_remaining_length
                || !frame.is_empty()
                || msg.pkid == 0
                || msg.pkid != row.get::<_, u16>(0).map_err(io::Error::other)?
                || !valid_topic(&msg.topic)
            {
                return Err(invalid("invalid stored pending message"));
            }
            let stage = match row.get::<_, u8>(1).map_err(io::Error::other)? {
                0 => Stage::Queued,
                1 => Stage::Published,
                2 if msg.qos == QoS::ExactlyOnce => Stage::Released,
                _ => return Err(invalid("invalid stored handshake stage")),
            };
            if broker.config.reserved_topic(&msg.topic)
                || account.is_some_and(|a| !a.can_receive(&msg.topic))
            {
                denied.push(msg.pkid);
            } else {
                if session.pending.len() >= usize::from(broker.config.max_session_pending_messages)
                {
                    return Err(invalid("stored messages exceed pending count limit"));
                }
                let bytes = crate::session::delivery_bytes(&msg);
                if bytes > remaining
                    || bytes > broker.config.max_session_pending_bytes - session.pending_bytes
                {
                    return Err(invalid("stored messages exceed pending byte limit"));
                }
                remaining -= bytes;
                session.pending_bytes += bytes;
                if let Some(end) = msg.expires_at.filter(|_| stage == Stage::Queued) {
                    broker.schedule_expiry(end);
                }
                session.pending.push(Pending { msg, stage });
            }
        }
        drop(rows);
        for mid in denied {
            disk.remove_pending(mid)?;
        }
        let mut query = db
            .prepare("SELECT mid FROM received WHERE id=?1")
            .map_err(io::Error::other)?;
        for mid in query
            .query_map([&id], |r| r.get::<_, u16>(0))
            .map_err(io::Error::other)?
        {
            let mid = mid.map_err(io::Error::other)?;
            if mid == 0 {
                return Err(invalid("invalid stored incoming QoS 2 window"));
            }
            if session.received.len() >= usize::from(broker.config.max_incoming_qos2) {
                return Err(invalid("stored messages exceed incoming QoS 2 limit"));
            }
            session.received.insert(mid);
        }
        session.disk = Some(disk);
        broker
            .peers
            .get_mut()
            .insert(id, Rc::new(RefCell::new(session)));
    }
    tx.commit().map_err(io::Error::other)
}
