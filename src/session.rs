use super::{invalid, topic};
use mqttbytes::{v4, QoS};
use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet, VecDeque},
    io,
    rc::Rc,
    sync::Arc,
};
use tokio::sync::{mpsc, oneshot, Notify};

#[derive(Default)]
pub struct Counter(Cell<u64>);

impl Counter {
    pub fn increment(&self) {
        self.0.set(self.0.get().saturating_add(1));
    }
}

impl std::fmt::Display for Counter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.get().fmt(f)
    }
}

#[derive(Default)]
pub struct Broker {
    pub uplink: Option<crate::bridge::Uplink>,
    pub config: super::Config,
    pub(crate) session_byte_rejections: Counter,
    pub(crate) total_byte_rejections: Counter,
    pub online_rejections: Counter,
    pub persistent_rejections: Counter,
    pub backlog_rejections: Counter,
    pub incoming_window_rejections: Counter,
    pub publish_acl_rejections: Counter,
    pub subscribe_acl_rejections: Counter,
    pub subscription_limit_rejections: Counter,
    pub will_acl_rejections: Counter,
    pub peers: RefCell<HashMap<String, Rc<RefCell<Session>>>>,
    pub store: Option<Rc<rusqlite::Connection>>,
    pub next_expiry: Cell<Option<u64>>,
    pub retained_bytes: Cell<usize>,
    pub(crate) retained_byte_rejections: Counter,
    pub(crate) retained_topic_rejections: Counter,
    pub retained: RefCell<HashMap<String, Retained>>,
}
impl Broker {
    pub fn schedule_expiry(&self, deadline: u64) {
        self.next_expiry.set(Some(
            self.next_expiry.get().unwrap_or(deadline).min(deadline),
        ));
    }

    pub fn schedule_disconnect(&self, peer: &mut Session, now: u64) {
        let after = |seconds: u32| now + u64::from(seconds) * 1000;
        peer.deadline = peer.expiry_interval.map(after);
        peer.will_deadline = if peer.will.is_some() && peer.persistent && peer.will_delay > 0 {
            let end = after(peer.will_delay);
            Some(peer.deadline.unwrap_or(end).min(end))
        } else {
            None
        };
        for end in [peer.deadline, peer.will_deadline].into_iter().flatten() {
            self.schedule_expiry(end);
        }
    }

    pub fn purge_expired(self: &Rc<Self>) -> io::Result<()> {
        if self.next_expiry.get().is_none() {
            return Ok(());
        }
        self.purge_expired_at(now_ms()?)
    }

    fn purge_expired_at(self: &Rc<Self>, now: u64) -> io::Result<()> {
        if self.next_expiry.get().is_none_or(|next| next > now) {
            return Ok(());
        }
        let mut expired = Vec::new();
        let mut due_wills = Vec::new();
        let mut upcoming: Option<u64> = None;
        let mut stale = Vec::new();
        for (topic, retained) in self.retained.borrow().iter() {
            if let Some(end) = retained.msg.expires_at {
                if end <= now {
                    stale.push(topic.clone());
                } else {
                    upcoming = Some(upcoming.unwrap_or(end).min(end));
                }
            }
        }
        for topic in stale {
            self.clear_retained(&topic)?;
        }
        for (key, peer_ref) in self.peers.borrow().iter() {
            let mut peer = peer_ref.borrow_mut();
            if peer.disconnect_dirty {
                let disk = peer.disk.as_ref().expect("durable disconnect");
                let tx = disk.db.unchecked_transaction().map_err(io::Error::other)?;
                if peer.deadline.is_some() {
                    disk.expiry(peer.expiry_interval, peer.deadline)?;
                }
                if let (Some(msg), Some(end)) = (&peer.will, peer.will_deadline) {
                    disk.save_will(msg, end, peer.will_expiry, None)?;
                }
                tx.commit().map_err(io::Error::other)?;
                peer.disconnect_dirty = false;
            }
            for i in (0..peer.pending.len()).rev() {
                let item = &peer.pending[i];
                if item.stage != Stage::Queued {
                    continue;
                }
                if let Some(end) = item.msg.expires_at {
                    if end <= now {
                        peer.remove_pending(i)?;
                    } else {
                        upcoming = Some(upcoming.unwrap_or(end).min(end));
                    }
                }
            }
            if peer.will_deadline.is_some_and(|end| end <= now) {
                due_wills.push(peer_ref.clone());
            }
            if peer.deadline.is_some_and(|end| end <= now) {
                expired.push(key.clone());
            }
            for end in [peer.deadline, peer.will_deadline]
                .into_iter()
                .flatten()
                .filter(|end| *end > now)
            {
                upcoming = Some(upcoming.unwrap_or(end).min(end));
            }
        }
        for peer in due_wills {
            publish_pending_will(self, &peer, now)?;
            if let Some(seconds) = peer.borrow().will_expiry.filter(|s| *s > 0) {
                let end = now + u64::from(seconds) * 1000;
                upcoming = Some(upcoming.unwrap_or(end).min(end));
            }
        }
        let mut peers = self.peers.borrow_mut();
        for key in expired {
            if let Some(disk) = &peers[&key].borrow().disk {
                disk.delete()?;
            }
            peers.remove(&key);
        }
        // A due will may have added an uplink deadline during this sweep.
        if let (Some(uplink), Some(db)) = (&self.uplink, &self.store) {
            if let Some(end) = uplink.purge_expired(db)? {
                upcoming = Some(upcoming.unwrap_or(end).min(end));
            }
        }
        self.next_expiry.set(upcoming);
        Ok(())
    }

    pub fn pending_bytes_fit(&self, peer: &Session, bytes: usize, remaining: usize) -> bool {
        let counter = if bytes > self.config.max_session_pending_bytes - peer.pending_bytes {
            &self.session_byte_rejections
        } else if bytes > remaining {
            &self.total_byte_rejections
        } else {
            return true;
        };
        counter.increment();
        false
    }

    pub fn clear_retained(&self, topic: &str) -> io::Result<()> {
        if let Some(db) = &self.store {
            super::storage::clear_retained(db, topic)?;
        }
        if let Some(old) = self.retained.borrow_mut().remove(topic) {
            self.retained_bytes
                .set(self.retained_bytes.get() - delivery_bytes(&old.msg));
        }
        Ok(())
    }

    pub fn stats_line(&self) -> io::Result<String> {
        let mut online = 0;
        let mut persistent = 0;
        let mut queued = 0usize;
        let mut awaiting_puback_or_pubrec = 0usize;
        let mut awaiting_pubcomp = 0usize;
        let mut incoming_qos2 = 0usize;
        let mut bytes = 0;
        for peer in self.peers.borrow().values() {
            let peer = peer.borrow();
            online += usize::from(peer.link.is_some());
            persistent += usize::from(peer.persistent);
            incoming_qos2 += peer.received.len();
            for pending in &peer.pending {
                match pending.stage {
                    Stage::Queued => queued += 1,
                    Stage::Published => awaiting_puback_or_pubrec += 1,
                    Stage::Released => awaiting_pubcomp += 1,
                }
            }
            bytes += peer.pending_bytes;
        }
        let messages = queued + awaiting_puback_or_pubrec + awaiting_pubcomp;
        let mut line = format!(
            concat!("stats online={} persistent={} pending_messages={} pending_bytes={}",
                    " session_byte_rejections={} total_byte_rejections={}",
                    " online_rejections={} persistent_rejections={} backlog_rejections={} incoming_window_rejections={}",
                    " publish_acl_rejections={} subscribe_acl_rejections={} will_acl_rejections={} retained_bytes={} retained_byte_rejections={} subscription_limit_rejections={}",
                    " queued_messages={} awaiting_puback_or_pubrec={} awaiting_pubcomp={} incoming_qos2={} retained_topics={} retained_topic_rejections={}"),
            online, persistent, messages, bytes, self.session_byte_rejections, self.total_byte_rejections,
            self.online_rejections, self.persistent_rejections, self.backlog_rejections, self.incoming_window_rejections,
            self.publish_acl_rejections, self.subscribe_acl_rejections, self.will_acl_rejections,
            self.retained_bytes.get(), self.retained_byte_rejections, self.subscription_limit_rejections,
            queued, awaiting_puback_or_pubrec, awaiting_pubcomp, incoming_qos2, self.retained.borrow().len(), self.retained_topic_rejections
        );
        if let Some(db) = &self.store {
            let mode: String = db
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .map_err(io::Error::other)?;
            line.push_str(&format!(" storage_journal_mode={mode}"));
        }
        if let Some(uplink) = &self.uplink {
            line.push_str(&uplink.stats(self.store.as_deref())?);
        }
        Ok(line)
    }

    pub fn remaining_pending_bytes(&self) -> usize {
        self.config.max_total_pending_bytes
            - self
                .peers
                .borrow()
                .values()
                .map(|s| s.borrow().pending_bytes)
                .sum::<usize>()
    }
}

pub fn now_ms() -> io::Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_millis() as u64)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Publish {
    pub packet: v4::Publish,
    pub subscription_ids: Vec<u32>,
    pub expires_at: Option<u64>,
    pub payload_format: Option<u8>,
    pub forwarded_properties: bytes::Bytes,
}

impl From<v4::Publish> for Publish {
    fn from(packet: v4::Publish) -> Self {
        Self {
            packet,
            subscription_ids: Vec::new(),
            expires_at: None,
            payload_format: None,
            forwarded_properties: Default::default(),
        }
    }
}

impl std::ops::Deref for Publish {
    type Target = v4::Publish;
    fn deref(&self) -> &Self::Target {
        &self.packet
    }
}

impl std::ops::DerefMut for Publish {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.packet
    }
}

impl Publish {
    pub fn new(topic: impl Into<String>, qos: QoS, payload: impl Into<Vec<u8>>) -> Self {
        v4::Publish::new(topic, qos, payload).into()
    }

    pub fn remaining(&self) -> io::Result<Option<u32>> {
        self.expires_at
            .map(|end| {
                Ok(end
                    .saturating_sub(now_ms()?)
                    .div_ceil(1000)
                    .min(u64::from(u32::MAX)) as u32)
            })
            .transpose()
    }
}

pub fn delivery_bytes(msg: &Publish) -> usize {
    msg.topic.len()
        + msg.payload.len()
        + msg.forwarded_properties.len()
        + msg.subscription_ids.len() * 4
}

pub type Sessions = Rc<Broker>;

pub struct Link {
    pub sender: mpsc::Sender<Publish>,
    pub taken_over: oneshot::Sender<()>,
}

pub struct ReceiveWindow {
    maximum: u16,
    sent: HashSet<u16>,
    ready: Arc<Notify>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Stage {
    Queued = 0,
    Published = 1,
    Released = 2,
}

pub enum Replay {
    Publish(Publish),
    Release(u16),
}

pub(crate) struct Pending {
    pub msg: Publish,
    pub stage: Stage,
}

pub struct Retained {
    pub msg: Publish,
    pub publisher: Option<String>,
}

#[derive(Clone, Copy)]
pub struct Subscription {
    pub identifier: Option<u32>,
    pub qos: QoS,
    pub preserve_retain: bool,
    pub no_local: bool,
}

#[derive(Default)]
pub struct Session {
    pub client_id: String,
    pub persistent: bool,
    pub expiry_interval: Option<u32>,
    pub deadline: Option<u64>,
    pub owner: u64,
    pub principal: Option<String>,
    pub will: Option<Publish>,
    pub will_delay: u32,
    pub will_expiry: Option<u32>,
    pub will_deadline: Option<u64>,
    pub disconnect_dirty: bool,
    pub topics: HashMap<String, Subscription>,
    pub link: Option<Link>,
    pub(crate) window: Option<ReceiveWindow>,
    pub pending: Vec<Pending>,
    pub pending_bytes: usize,
    pub disk: Option<super::storage::DiskSession>,
    pub(crate) last_id: u16,
    pub received: HashSet<u16>,
}

impl Session {
    pub fn open_window(&mut self, maximum: u16) -> Arc<Notify> {
        let ready = Arc::new(Notify::new());
        ready.notify_one();
        self.window = Some(ReceiveWindow {
            maximum,
            sent: HashSet::new(),
            ready: ready.clone(),
        });
        ready
    }

    pub fn next_in_window(&mut self) -> io::Result<Option<Publish>> {
        let window = self.window.as_mut().expect("receive window on active link");
        if window.sent.len() >= usize::from(window.maximum) {
            return Ok(None);
        }
        let Some(item) = self
            .pending
            .iter()
            .find(|p| p.stage != Stage::Released && !window.sent.contains(&p.msg.pkid))
        else {
            return Ok(None);
        };
        let mut msg = item.msg.clone();
        msg.dup = item.stage == Stage::Published;
        window.sent.insert(msg.pkid);
        if window.sent.len() < usize::from(window.maximum) {
            window.ready.notify_one();
        }
        self.mark_sent(msg.pkid)?;
        Ok(Some(msg))
    }

    pub fn detach(&mut self) -> Option<Link> {
        self.window = None;
        self.link.take()
    }

    pub fn replay(&self) -> Vec<Replay> {
        self.pending
            .iter()
            // A resumed PUBREL travels independently of this connection's PUBLISH window.
            .filter(|item| self.window.is_none() || item.stage == Stage::Released)
            .map(|item| {
                if item.stage == Stage::Released {
                    return Replay::Release(item.msg.pkid);
                }
                let mut msg = item.msg.clone();
                msg.dup = item.stage == Stage::Published;
                Replay::Publish(msg)
            })
            .collect()
    }

    pub fn mark_sent(&mut self, id: u16) -> io::Result<()> {
        if let Some(item) = self.pending.iter_mut().find(|i| i.msg.pkid == id) {
            if item.stage != Stage::Queued {
                return Ok(());
            }
            if let Some(disk) = &self.disk {
                let started = crate::timing::start();
                disk.stage(id, Stage::Published)?;
                crate::timing::record(started, "sql_mark_sent");
            }
            item.stage = Stage::Published;
        }
        Ok(())
    }

    pub fn acknowledge(&mut self, id: u16, qos: QoS) -> io::Result<()> {
        let expected = if qos == QoS::ExactlyOnce {
            Stage::Released
        } else {
            Stage::Published
        };
        self.finish_delivery(id, qos, expected)
    }

    pub fn finish_delivery(&mut self, id: u16, qos: QoS, expected: Stage) -> io::Result<()> {
        if let Some(index) = self.delivery_index(id, qos, expected) {
            self.remove_pending(index)?;
        }
        Ok(())
    }

    pub fn delivery_index(&self, id: u16, qos: QoS, expected: Stage) -> Option<usize> {
        if expected != Stage::Released
            && self.window.as_ref().is_some_and(|w| !w.sent.contains(&id))
        {
            return None;
        }
        self.pending
            .iter()
            .position(|i| i.msg.pkid == id && i.msg.qos == qos && i.stage == expected)
    }

    pub fn remove_pending(&mut self, index: usize) -> io::Result<()> {
        if let Some(disk) = &self.disk {
            let started = crate::timing::start();
            disk.remove_pending(self.pending[index].msg.pkid)?;
            crate::timing::record(started, "sql_puback");
        }
        self.forget_pending(index);
        Ok(())
    }

    pub fn forget_pending(&mut self, index: usize) {
        let msg = self.pending.remove(index).msg;
        self.pending_bytes -= delivery_bytes(&msg);
        if let Some(window) = &mut self.window {
            if window.sent.remove(&msg.pkid) {
                window.ready.notify_one();
            }
        }
    }

    pub fn release(&mut self, id: u16) -> io::Result<bool> {
        if let Some(index) = self.pending.iter().position(|i| {
            i.msg.pkid == id && i.msg.qos == QoS::ExactlyOnce && i.stage != Stage::Queued
        }) {
            if self.pending[index].stage == Stage::Released {
                return Ok(true);
            }
            if self.window.as_ref().is_some_and(|w| !w.sent.contains(&id)) {
                return Ok(false);
            }
            if let Some(disk) = &self.disk {
                disk.stage(id, Stage::Released)?;
            }
            // Preserve first PUBREL order for replay, independently of PUBLISH order.
            let mut item = self.pending.remove(index);
            item.stage = Stage::Released;
            self.pending.push(item);
            return Ok(true);
        }
        Ok(false)
    }

    pub fn finish_received(&mut self, id: u16) -> io::Result<bool> {
        if !self.received.contains(&id) {
            return Ok(false);
        }
        if let Some(disk) = &self.disk {
            disk.finish(id)?;
        }
        self.received.remove(&id);
        Ok(true)
    }

    pub fn outgoing(&mut self, msg: &Publish, qos: QoS, retained: bool) -> Publish {
        let mut outgoing = msg.clone();
        outgoing.dup = false;
        outgoing.qos = qos;
        outgoing.retain = retained;
        if qos != QoS::AtMostOnce {
            outgoing.pkid = self.allocate_id();
        } else {
            outgoing.pkid = 0;
        }
        outgoing
    }

    pub fn queue(&mut self, outgoing: &Publish, stage: Stage) {
        if outgoing.qos != QoS::AtMostOnce {
            if let Some(window) = self
                .window
                .as_ref()
                .filter(|w| w.sent.len() < usize::from(w.maximum))
            {
                window.ready.notify_one();
            }
            self.pending_bytes += delivery_bytes(outgoing);
            self.pending.push(Pending {
                msg: outgoing.clone(),
                stage,
            });
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    fn allocate_id(&mut self) -> u16 {
        loop {
            self.last_id = self.last_id.wrapping_add(1).max(1);
            if !self
                .pending
                .iter()
                .any(|item| item.msg.pkid == self.last_id)
            {
                return self.last_id;
            }
        }
    }
}

// MQTT 3.1.1 receiver method B: route on first PUBLISH and retain only its ID until PUBREL.
pub fn receive(sessions: &Sessions, source: &RefCell<Session>, msg: &Publish) -> io::Result<()> {
    if msg.qos != QoS::ExactlyOnce {
        return dispatch(sessions, msg, false, Some(source), None);
    }
    {
        let session = source.borrow();
        if session.received.contains(&msg.pkid) {
            return Ok(());
        }
        if session.received.len() >= usize::from(sessions.config.max_incoming_qos2) {
            sessions.incoming_window_rejections.increment();
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "incoming QoS 2 window full",
            ));
        }
    }
    dispatch(sessions, msg, false, Some(source), None)?;
    source.borrow_mut().received.insert(msg.pkid);
    Ok(())
}

pub fn route(sessions: &Sessions, msg: &Publish) -> io::Result<()> {
    dispatch(sessions, msg, false, None, None)
}

pub fn dispatch_will(sessions: &Sessions, source: &RefCell<Session>, will: Option<Publish>) {
    if let Some(msg) = will {
        if let Err(error) = dispatch(sessions, &msg, true, Some(source), None) {
            eprintln!("will delivery: {error}");
        }
    }
}

pub fn publish_pending_will(
    sessions: &Sessions,
    peer: &RefCell<Session>,
    now: u64,
) -> io::Result<()> {
    let (msg, disk) = {
        let peer = peer.borrow();
        (
            peer.will
                .clone()
                .ok_or_else(|| invalid("missing pending will"))?,
            peer.disk.clone(),
        )
    };
    dispatch(sessions, &msg, true, Some(peer), Some((disk.as_ref(), now)))?;
    let mut peer = peer.borrow_mut();
    peer.will_deadline = None;
    peer.will = None;
    Ok(())
}

#[derive(Default)]
struct PlannedGrants {
    grants: Vec<(u8, bool, Vec<u32>)>,
    reliable: usize,
    pending_bytes: usize,
}

impl PlannedGrants {
    fn slot_bytes(&self, slot: usize, msg: &Publish, bytes: usize) -> usize {
        let (qos, _, ids) = &self.grants[slot];
        if *qos > 0 && msg.qos != QoS::AtMostOnce {
            bytes + 4 * ids.len()
        } else {
            0
        }
    }

    fn can_assign(
        &self,
        peer: &Session,
        config: &super::Config,
        cost: usize,
        replaced: Option<usize>,
    ) -> bool {
        let old = replaced.unwrap_or(0);
        let reliable = self.reliable - usize::from(old > 0) + usize::from(cost > 0);
        let slots = self.grants.len() + usize::from(replaced.is_none())
            - if peer.window.is_some() { reliable } else { 0 };
        let channel_ready = peer
            .link
            .as_ref()
            .is_some_and(|link| link.sender.capacity() >= slots);
        if cost == 0 && !channel_ready {
            return false;
        }
        reliable == 0
            || (peer.pending.len() + reliable <= usize::from(config.max_session_pending_messages)
                && self.pending_bytes - old + cost
                    <= config.max_session_pending_bytes - peer.pending_bytes
                && (peer.persistent || channel_ready))
    }

    fn add(&mut self, qos: u8, retain: bool, ids: Vec<u32>, msg: &Publish, bytes: usize) {
        if qos > 0 && msg.qos != QoS::AtMostOnce {
            self.reliable += 1;
            self.pending_bytes += bytes + 4 * ids.len();
        }
        self.grants.push((qos, retain, ids));
    }
}

fn dispatch(
    sessions: &Sessions,
    msg: &Publish,
    will: bool,
    source: Option<&RefCell<Session>>,
    pending_will: Option<(Option<&super::storage::DiskSession>, u64)>,
) -> io::Result<()> {
    let mut uplink = sessions
        .uplink
        .as_ref()
        .filter(|u| source.is_some() && u.matches(&msg.topic));
    let mut timed_msg;
    let mut expired = false;
    let msg = if let Some(seconds) = source.filter(|_| will).and_then(|s| s.borrow().will_expiry) {
        let now = match pending_will {
            Some((_, now)) => now,
            None => now_ms()?,
        };
        timed_msg = msg.clone();
        timed_msg.expires_at = Some(now + u64::from(seconds) * 1000);
        expired = seconds == 0;
        if expired {
            timed_msg.payload = Default::default();
        }
        // A v3.1.1 upstream cannot carry the will's remaining lifetime.
        uplink = None;
        &timed_msg
    } else if !will && msg.remaining()? == Some(0) {
        timed_msg = msg.clone();
        timed_msg.payload = Default::default();
        expired = true;
        uplink = None;
        &timed_msg
    } else {
        msg
    };
    if let Some(route) = uplink {
        if msg.expires_at.is_some() {
            return Err(invalid("MQTT 3.1.1 uplink cannot preserve message expiry"));
        }
        if let Err(error) = route.check_size(msg, sessions.config.max_remaining_length) {
            if !will {
                return Err(error);
            }
            eprintln!("will uplink skipped: {error}");
            uplink = None;
        }
    }
    let peers = sessions.peers.borrow();
    let mut matched = HashMap::<&str, PlannedGrants>::new();
    let mut groups = HashMap::new();
    let ranking = std::collections::hash_map::RandomState::new();
    let bytes = delivery_bytes(msg);
    let mut remaining = None;
    for (id, session) in peers.iter() {
        if expired {
            break;
        }
        let peer = session.borrow();
        if pending_will.is_some_and(|(_, now)| peer.deadline.is_some_and(|end| end <= now))
            || !peer.persistent && peer.link.is_none()
        {
            continue;
        }
        let mut identifiers = Vec::new();
        let mut granted = None;
        let mut preserve_retain = false;
        for (filter, sub) in &peer.topics {
            if sub.no_local && source.is_some_and(|s| std::ptr::eq(s, session.as_ref())) {
                continue;
            }
            if let Some(inner) = topic::shared_filter(filter) {
                if topic::matches(inner, &msg.topic) {
                    groups
                        .entry(filter.clone())
                        .or_insert_with(Vec::new)
                        .push((id, *sub));
                }
            } else if topic::matches(filter, &msg.topic) {
                identifiers.extend(sub.identifier);
                granted = granted.max(Some(sub.qos as u8));
                preserve_retain |= sub.preserve_retain;
            }
        }
        if let Some(qos) = granted {
            matched
                .entry(id)
                .or_default()
                .add(qos, preserve_retain, identifiers, msg, bytes);
        }
    }
    // Reserve ordinary deliveries first, then assign groups with fewer alternatives first.
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_unstable_by_key(|(_, members)| members.len());
    // Track only shared slots: ordinary subscription deliveries cannot be reassigned.
    let mut shared_slots = HashMap::<&str, Vec<(usize, usize)>>::new();
    let empty = PlannedGrants::default();
    let cost = |sub: &Subscription| {
        if msg.qos != QoS::AtMostOnce && sub.qos != QoS::AtMostOnce {
            bytes + 4 * usize::from(sub.identifier.is_some())
        } else {
            0
        }
    };
    for start in 0..groups.len() {
        use std::hash::BuildHasher;
        let mut queue = VecDeque::from([start]);
        let mut parents = HashMap::new();
        let mut visited_slots = HashSet::new();
        let mut fallback = None;
        let (mut group, id, sub) = loop {
            let Some(group) = queue.pop_front() else {
                break fallback.expect("matching group has members");
            };
            let (filter, members) = &groups[group];
            // Equal-cost swaps leave every peer's capacity unchanged. Revisit checks
            // only matter once the path changes a byte budget or channel count.
            let mut path_peers = HashSet::new();
            let changed = parents
                .get(&group)
                .is_some_and(|&(_, _, _, _, changed)| changed);
            if changed {
                let mut ancestor = group;
                while let Some(&(parent, id, _, _, _)) = parents.get(&ancestor) {
                    path_peers.insert(id);
                    ancestor = parent;
                }
            }
            let best = members
                .iter()
                .filter(|(id, _)| !path_peers.contains(id.as_str()))
                .map(|(id, sub)| {
                    let peer = peers[*id].borrow();
                    let plan = matched.get(id.as_str()).unwrap_or(&empty);
                    let can_accept = plan.can_assign(&peer, &sessions.config, cost(sub), None);
                    (
                        (
                            can_accept,
                            peer.link.is_some(),
                            ranking.hash_one((id, filter)),
                        ),
                        id.as_str(),
                        *sub,
                    )
                })
                .max_by_key(|(rank, _, _)| *rank);
            let Some((rank, id, sub)) = best else {
                continue;
            };
            if rank.0 {
                break (group, id, sub);
            }
            fallback.get_or_insert((group, id, sub));
            for (id, sub) in members {
                let id = id.as_str();
                if path_peers.contains(id) {
                    continue;
                }
                let Some(slots) = shared_slots.get(id) else {
                    continue;
                };
                if !visited_slots.insert((id, cost(sub))) {
                    continue;
                }
                for (position, &(slot, displaced)) in slots.iter().enumerate() {
                    if displaced == start || parents.contains_key(&displaced) {
                        continue;
                    }
                    let plan = &matched[id];
                    let old = plan.slot_bytes(slot, msg, bytes);
                    if plan.can_assign(&peers[id].borrow(), &sessions.config, cost(sub), Some(old))
                    {
                        parents.insert(
                            displaced,
                            (group, id, position, *sub, changed || old != cost(sub)),
                        );
                        queue.push_back(displaced);
                    }
                }
            }
        };
        let plan = matched.entry(id).or_default();
        shared_slots
            .entry(id)
            .or_default()
            .push((plan.grants.len(), group));
        plan.add(
            sub.qos as u8,
            sub.preserve_retain,
            sub.identifier.into_iter().collect(),
            msg,
            bytes,
        );
        while let Some((parent, id, position, sub, _)) = parents.remove(&group) {
            let (slot, occupant) = &mut shared_slots.get_mut(id).unwrap()[position];
            let plan = matched.get_mut(id).unwrap();
            let old = plan.slot_bytes(*slot, msg, bytes);
            let new = cost(&sub);
            plan.pending_bytes = plan.pending_bytes - old + new;
            plan.reliable = plan.reliable - usize::from(old > 0) + usize::from(new > 0);
            plan.grants[*slot] = (
                sub.qos as u8,
                sub.preserve_retain,
                sub.identifier.into_iter().collect(),
            );
            *occupant = parent;
            group = parent;
        }
    }
    let mut targets = Vec::new();
    for (id, planned) in matched {
        let session = &peers[id];
        let peer = session.borrow();
        let reliable = planned.reliable;
        let grants = planned.grants;
        let channel_slots = if peer.window.is_some() {
            grants.len() - reliable
        } else {
            grants.len()
        };
        // Check every destination before accepting any delivery.
        if reliable > 0
            && (peer.pending.len() + reliable
                > usize::from(sessions.config.max_session_pending_messages)
                || (!peer.persistent
                    && peer
                        .link
                        .as_ref()
                        .is_some_and(|link| link.sender.capacity() < channel_slots)))
        {
            sessions.backlog_rejections.increment();
            if will {
                eprintln!("will skipped for full subscriber backlog");
                continue;
            }
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "subscriber backlog full",
            ));
        }
        if reliable > 0 {
            let bytes = planned.pending_bytes;
            let remaining = remaining.get_or_insert_with(|| sessions.remaining_pending_bytes());
            if !sessions.pending_bytes_fit(&peer, bytes, *remaining) {
                if will {
                    eprintln!("will skipped for subscriber: pending byte limit reached");
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::QuotaExceeded,
                    "pending byte limit reached",
                ));
            }
            *remaining -= bytes;
        }
        for (granted, preserve_retain, ids) in grants {
            let qos = mqttbytes::qos(granted.min(msg.qos as u8)).map_err(invalid)?;
            targets.push((session.clone(), qos, msg.retain && preserve_retain, ids));
        }
    }
    let publisher = if msg.retain {
        source.map(|s| s.borrow().client_id.clone())
    } else {
        None
    };
    let mut retain = msg.retain;
    let mut retained_bytes = sessions.retained_bytes.get();
    if retain {
        let retained = sessions.retained.borrow();
        let old = retained.get(&msg.topic);
        retained_bytes -= old.map_or(0, |r| delivery_bytes(&r.msg));
        if !msg.payload.is_empty() {
            retained_bytes += bytes;
            let reason = if old.is_none() && retained.len() >= sessions.config.max_retained_topics {
                sessions.retained_topic_rejections.increment();
                Some("retained topic limit reached")
            } else if retained_bytes > sessions.config.max_retained_bytes {
                sessions.retained_byte_rejections.increment();
                Some("retained byte limit reached")
            } else {
                None
            };
            if let Some(reason) = reason {
                if !will {
                    return Err(io::Error::new(io::ErrorKind::QuotaExceeded, reason));
                }
                eprintln!("will delivered live only: {reason}");
                retain = false;
            }
        }
    }
    let deliveries: Vec<_> = targets
        .into_iter()
        .map(|(session, qos, retain_flag, ids)| {
            let mut outgoing = session.borrow_mut().outgoing(msg, qos, retain_flag);
            outgoing.subscription_ids = ids;
            let peer = session.borrow();
            let permit = peer
                .link
                .as_ref()
                .filter(|_| qos == QoS::AtMostOnce || peer.window.is_none())
                .and_then(|link| link.sender.clone().try_reserve_owned().ok());
            let stage = if permit.is_some() {
                Stage::Published
            } else {
                Stage::Queued
            };
            drop(peer);
            (session, outgoing, stage, permit)
        })
        .collect();
    if let Some(db) = sessions
        .store
        .as_ref()
        .filter(|_| retain || msg.qos != QoS::AtMostOnce || pending_will.is_some())
    {
        let started = crate::timing::start();
        let tx = db.unchecked_transaction().map_err(io::Error::other)?;
        let uplink_expiry = if let Some(uplink) = uplink {
            uplink.enqueue(db, msg, will)?
        } else {
            None
        };
        if retain {
            if let Err(error) = super::storage::save(db, msg, publisher.as_deref()) {
                if !will || pending_will.is_some_and(|(disk, _)| disk.is_some()) {
                    return Err(error);
                }
                eprintln!("will delivered live only: {error}");
                retain = false;
            }
        }
        for (peer, outgoing, stage, _) in &deliveries {
            if let Some(disk) = &peer.borrow().disk {
                disk.enqueue(outgoing, *stage)?;
            }
        }
        if let Some(source) = source.filter(|_| !will && msg.qos == QoS::ExactlyOnce) {
            if let Some(disk) = &source.borrow().disk {
                disk.receive(msg.pkid)?;
            }
        }
        if let Some((Some(disk), _)) = pending_will {
            disk.clear_will()?;
        }
        tx.commit().map_err(io::Error::other)?;
        if let Some(end) = uplink_expiry {
            sessions.schedule_expiry(end);
        }
        crate::timing::record(started, "sql_route");
    }
    if let Some(end) = msg.expires_at {
        sessions.schedule_expiry(end);
    }
    if retain {
        sessions.retained_bytes.set(retained_bytes);
        let mut retained = sessions.retained.borrow_mut();
        if msg.payload.is_empty() {
            retained.remove(&msg.topic);
        } else {
            retained.insert(
                msg.topic.clone(),
                Retained {
                    msg: msg.clone(),
                    publisher,
                },
            );
        }
    }
    for (session, outgoing, stage, permit) in deliveries {
        let mut peer = session.borrow_mut();
        peer.queue(&outgoing, stage);
        if let Some(permit) = permit {
            permit.send(outgoing);
        } else if peer.window.is_none() || outgoing.qos == QoS::AtMostOnce {
            drop(peer.detach());
        }
    }
    if let Some(uplink) = uplink {
        uplink.forward(msg);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "release-mode routing benchmark"]
    fn overlapping_shared_group_load() {
        for count in [64u32, 256] {
            let mut broker = Broker::default();
            broker.config.max_session_pending_messages = 1;
            for member in 0..count {
                let mut peer = Session {
                    persistent: true,
                    ..Default::default()
                };
                for offset in 0..4 {
                    let group = (member + offset) % count + 1;
                    peer.topics.insert(
                        format!("$share/g{group}/jobs"),
                        Subscription {
                            identifier: Some(group),
                            qos: QoS::AtLeastOnce,
                            preserve_retain: false,
                            no_local: false,
                        },
                    );
                }
                broker
                    .peers
                    .get_mut()
                    .insert(member.to_string(), Rc::new(RefCell::new(peer)));
            }
            let sessions = Rc::new(broker);
            let msg = Publish::new("jobs", QoS::AtLeastOnce, vec![1; 64]);
            let mut samples = Vec::new();
            for round in 0..110 {
                let start = std::time::Instant::now();
                route(&sessions, &msg).unwrap();
                let elapsed = start.elapsed();
                if round >= 10 {
                    samples.push(elapsed);
                }
                let mut seen = HashSet::new();
                for peer in sessions.peers.borrow().values() {
                    let mut peer = peer.borrow_mut();
                    assert_eq!(peer.pending.len(), 1);
                    let sent = &peer.pending[0].msg;
                    let [group] = sent.subscription_ids.as_slice() else {
                        panic!("expected one group identifier")
                    };
                    assert!(peer.topics.contains_key(&format!("$share/g{group}/jobs")));
                    assert!(seen.insert(*group));
                    assert_eq!(sent.payload, msg.payload);
                    peer.remove_pending(0).unwrap();
                }
                assert_eq!(seen.len(), count as usize);
            }
            samples.sort_unstable();
            println!(
                "{count} shared groups: route P50 {:?}, P99 {:?}",
                samples[49], samples[98]
            );
        }
    }

    #[test]
    fn shared_grant_replacement_checks_the_new_qos_resources() {
        let broker = Broker::default();
        let (sender, _inbox) = mpsc::channel(1);
        let mut peer = Session {
            link: Some(Link {
                sender,
                taken_over: oneshot::channel().0,
            }),
            ..Default::default()
        };
        peer.open_window(1);
        let msg = Publish::new("jobs", QoS::AtLeastOnce, vec![1]);
        let bytes = delivery_bytes(&msg);
        let mut plan = PlannedGrants::default();
        plan.add(0, false, vec![], &msg, bytes);
        plan.add(1, false, vec![7], &msg, bytes);
        let reliable = plan.slot_bytes(1, &msg, bytes);
        // Two QoS 0 deliveries would need two channel slots; only one is free.
        assert!(!plan.can_assign(&peer, &broker.config, 0, Some(reliable)));
        let mut config = broker.config;
        config.max_session_pending_bytes = reliable + bytes;
        assert!(plan.can_assign(&peer, &config, bytes, Some(0)));
        config.max_session_pending_bytes -= 1;
        assert!(!plan.can_assign(&peer, &config, bytes, Some(0)));
    }

    #[test]
    fn expiry_releases_queue_budget_but_keeps_a_started_delivery() {
        let sessions = Sessions::default();
        let peer = Rc::new(RefCell::new(Session::default()));
        sessions
            .peers
            .borrow_mut()
            .insert("reader".into(), peer.clone());
        let mut msg = Publish::new("jobs", QoS::AtLeastOnce, vec![1]);
        msg.expires_at = Some(20);
        msg.pkid = 1;
        peer.borrow_mut().queue(&msg, Stage::Queued);
        msg.pkid = 2;
        peer.borrow_mut().queue(&msg, Stage::Published);
        let size = delivery_bytes(&msg);
        sessions.schedule_expiry(20);
        sessions.purge_expired_at(19).unwrap();
        assert_eq!(peer.borrow().pending_bytes, 2 * size);
        sessions.purge_expired_at(20).unwrap();
        assert_eq!(peer.borrow().pending_bytes, size);
        assert!(
            matches!(peer.borrow().replay().as_slice(), [Replay::Publish(p)] if p.pkid == 2 && p.dup)
        );
        peer.borrow_mut().acknowledge(2, QoS::AtLeastOnce).unwrap();
        assert_eq!(peer.borrow().pending_bytes, 0);
    }

    #[test]
    fn no_local_filters_do_not_raise_qos_or_propagate_retain_for_own_publish() {
        let sessions = Sessions::default();
        let peer = Rc::new(RefCell::new(Session {
            persistent: true,
            topics: HashMap::from([(
                "edge/#".into(),
                Subscription {
                    identifier: None,
                    qos: QoS::AtLeastOnce,
                    no_local: true,
                    preserve_retain: true,
                },
            )]),
            ..Session::default()
        }));
        sessions
            .peers
            .borrow_mut()
            .insert("vehicle".into(), peer.clone());
        let mut msg = Publish::new("edge/status", QoS::AtLeastOnce, vec![1]);
        msg.retain = true;
        receive(&sessions, &peer, &msg).unwrap();
        assert!(peer.borrow().pending.is_empty());
        let (sender, mut inbox) = mpsc::channel(2);
        let (stop, _stopped) = oneshot::channel();
        peer.borrow_mut().link = Some(Link {
            sender,
            taken_over: stop,
        });
        peer.borrow_mut().topics.insert(
            "edge/status".into(),
            Subscription {
                identifier: None,
                qos: QoS::AtMostOnce,
                no_local: false,
                preserve_retain: false,
            },
        );
        receive(&sessions, &peer, &msg).unwrap();
        let own = inbox.try_recv().unwrap();
        assert_eq!((own.qos, own.retain), (QoS::AtMostOnce, false));
        receive(&sessions, &RefCell::new(Session::default()), &msg).unwrap();
        let other = inbox.try_recv().unwrap();
        assert_eq!((other.qos, other.retain), (QoS::AtLeastOnce, true));
    }

    #[test]
    fn overlapping_filters_combine_maximum_qos_and_retain_as_published() {
        let sessions = Sessions::default();
        let peer = Rc::new(RefCell::new(Session {
            persistent: true,
            topics: HashMap::from([
                (
                    "edge/#".into(),
                    Subscription {
                        identifier: None,
                        qos: QoS::AtLeastOnce,
                        preserve_retain: false,
                        no_local: false,
                    },
                ),
                (
                    "edge/status".into(),
                    Subscription {
                        identifier: None,
                        qos: QoS::AtMostOnce,
                        preserve_retain: true,
                        no_local: false,
                    },
                ),
            ]),
            ..Session::default()
        }));
        sessions
            .peers
            .borrow_mut()
            .insert("observer".into(), peer.clone());
        let mut msg = Publish::new("edge/status", QoS::AtLeastOnce, vec![1]);
        msg.retain = true;
        route(&sessions, &msg).unwrap();
        let peer = peer.borrow();
        assert_eq!(peer.pending_count(), 1);
        assert_eq!(peer.pending[0].msg.qos, QoS::AtLeastOnce);
        assert!(peer.pending[0].msg.retain);
    }

    #[test]
    fn session_expiry_caps_will_delay_and_fires_once_at_the_deadline() {
        let sessions = Sessions::default();
        let mut will = Publish::new("status", QoS::AtLeastOnce, b"offline".to_vec());
        will.retain = true;
        let mut peer = Session {
            persistent: true,
            expiry_interval: Some(3),
            will_delay: 10,
            will: Some(will.clone()),
            ..Session::default()
        };
        sessions.schedule_disconnect(&mut peer, 1000);
        assert_eq!(peer.deadline, Some(4000));
        assert_eq!(peer.will_deadline, Some(4000));
        sessions
            .peers
            .borrow_mut()
            .insert("vehicle".into(), Rc::new(RefCell::new(peer)));
        sessions.purge_expired_at(3999).unwrap();
        assert!(sessions.retained.borrow().is_empty());
        assert!(sessions.peers.borrow().contains_key("vehicle"));
        sessions.purge_expired_at(4000).unwrap();
        assert_eq!(
            sessions
                .retained
                .borrow_mut()
                .remove("status")
                .map(|r| r.msg),
            Some(will)
        );
        assert!(sessions.peers.borrow().is_empty());
        assert_eq!(sessions.next_expiry.get(), None);
        sessions.purge_expired_at(11000).unwrap();
        assert!(sessions.retained.borrow().is_empty());
    }

    #[test]
    fn will_delay_elapses_while_session_is_still_resumable() {
        let sessions = Sessions::default();
        let mut peer = Session {
            persistent: true,
            expiry_interval: Some(10),
            will_delay: 3,
            will: Some(Publish::new("status", QoS::AtMostOnce, vec![1])),
            ..Session::default()
        };
        sessions.schedule_disconnect(&mut peer, 1000);
        assert_eq!(sessions.next_expiry.get(), Some(4000));
        let peer = Rc::new(RefCell::new(peer));
        sessions
            .peers
            .borrow_mut()
            .insert("vehicle".into(), peer.clone());
        sessions.purge_expired_at(4000).unwrap();
        assert!(peer.borrow().will.is_none());
        assert!(sessions.peers.borrow().contains_key("vehicle"));
        assert_eq!(sessions.next_expiry.get(), Some(11000));
        sessions.purge_expired_at(11000).unwrap();
        assert!(sessions.peers.borrow().is_empty());
    }

    #[test]
    fn qos_two_replay_keeps_packet_id_until_pubcomp() {
        let mut peer = Session::default();
        let msg = Publish::new("data", QoS::ExactlyOnce, vec![1, 2]);
        let outgoing = peer.outgoing(&msg, msg.qos, false);
        let id = outgoing.pkid;
        peer.queue(&outgoing, Stage::Queued);
        assert!(!peer.release(id).unwrap());
        assert!(matches!(peer.replay().as_slice(), [Replay::Publish(p)] if *p == outgoing));
        peer.mark_sent(id).unwrap();
        let mut retry = outgoing.clone();
        retry.dup = true;
        assert!(matches!(peer.replay().as_slice(), [Replay::Publish(p)] if *p == retry));
        peer.acknowledge(id, QoS::ExactlyOnce).unwrap();
        for _ in 0..2 {
            assert!(peer.release(id).unwrap());
            assert!(matches!(peer.replay().as_slice(), [Replay::Release(mid)] if *mid == id));
        }
        peer.acknowledge(id, QoS::AtLeastOnce).unwrap();
        assert_eq!(peer.pending_bytes, delivery_bytes(&msg));
        peer.acknowledge(id, QoS::ExactlyOnce).unwrap();
        assert!(peer.replay().is_empty());
        assert_eq!(peer.pending_bytes, 0);
    }

    #[test]
    fn overlapping_subscriptions_choose_highest_qos_and_full_backlog_refuses_publish() {
        let sessions = Sessions::default();
        let peer = Rc::new(RefCell::new(Session {
            persistent: true,
            topics: HashMap::from([
                (
                    "a/#".into(),
                    Subscription {
                        identifier: None,
                        qos: QoS::AtMostOnce,
                        preserve_retain: false,
                        no_local: false,
                    },
                ),
                (
                    "a/b".into(),
                    Subscription {
                        identifier: None,
                        qos: QoS::AtLeastOnce,
                        preserve_retain: false,
                        no_local: false,
                    },
                ),
            ]),
            ..Session::default()
        }));
        sessions
            .peers
            .borrow_mut()
            .insert("receiver".into(), peer.clone());
        let qos1 = Publish::new("a/b", QoS::AtLeastOnce, vec![1]);
        let limit = usize::from(sessions.config.max_session_pending_messages);
        for _ in 0..limit {
            route(&sessions, &qos1).unwrap();
        }
        assert!(route(&sessions, &qos1).is_err());
        let queued: Vec<_> = peer
            .borrow()
            .replay()
            .into_iter()
            .map(|packet| match packet {
                Replay::Publish(msg) => msg,
                _ => panic!("unexpected PUBREL"),
            })
            .collect();
        assert_eq!(queued.len(), limit);
        assert!(queued.iter().all(|msg| msg.pkid != 0 && !msg.dup));
        peer.borrow_mut().mark_sent(queued[0].pkid).unwrap();
        peer.borrow_mut()
            .acknowledge(queued[0].pkid, QoS::AtLeastOnce)
            .unwrap();
        route(&sessions, &qos1).unwrap();
    }

    #[test]
    fn qos_two_publish_is_downgraded_and_completed_only_by_puback() {
        let sessions = Sessions::default();
        let source = RefCell::new(Session::default());
        let (sender, mut receiver) = mpsc::channel(2);
        let (stop, _stopped) = oneshot::channel();
        let peer = Rc::new(RefCell::new(Session {
            link: Some(Link {
                sender,
                taken_over: stop,
            }),
            topics: HashMap::from([(
                "a".into(),
                Subscription {
                    identifier: None,
                    qos: QoS::AtLeastOnce,
                    preserve_retain: false,
                    no_local: false,
                },
            )]),
            ..Session::default()
        }));
        sessions
            .peers
            .borrow_mut()
            .insert("receiver".into(), peer.clone());
        let mut msg = Publish::new("a", QoS::ExactlyOnce, vec![2]);
        msg.pkid = 42;
        receive(&sessions, &source, &msg).unwrap();
        msg.dup = true;
        receive(&sessions, &source, &msg).unwrap();
        let outgoing = receiver.try_recv().unwrap();
        assert_eq!(outgoing.qos, QoS::AtLeastOnce);
        assert!(receiver.try_recv().is_err());
        let mut peer = peer.borrow_mut();
        peer.mark_sent(outgoing.pkid).unwrap();
        assert!(!peer.release(outgoing.pkid).unwrap());
        peer.acknowledge(outgoing.pkid, QoS::ExactlyOnce).unwrap();
        assert_eq!(peer.pending.len(), 1);
        peer.acknowledge(outgoing.pkid, QoS::AtLeastOnce).unwrap();
        assert!(peer.pending.is_empty());
    }

    #[test]
    fn qos_zero_subscriber_receives_downgraded_publish() {
        let sessions = Sessions::default();
        let (sender, mut receiver) = mpsc::channel(1);
        let (stop, _stopped) = oneshot::channel();
        let peer = Rc::new(RefCell::new(Session {
            link: Some(Link {
                sender,
                taken_over: stop,
            }),
            topics: HashMap::from([(
                "a".into(),
                Subscription {
                    identifier: None,
                    qos: QoS::AtMostOnce,
                    preserve_retain: false,
                    no_local: false,
                },
            )]),
            ..Session::default()
        }));
        sessions
            .peers
            .borrow_mut()
            .insert("receiver".into(), peer.clone());
        let mut incoming = Publish::new("a", QoS::AtLeastOnce, vec![1]);
        incoming.pkid = 42;
        incoming.dup = true;
        route(&sessions, &incoming).unwrap();
        let delivery = receiver.try_recv().unwrap();
        assert_eq!(
            (delivery.qos, delivery.pkid, delivery.dup),
            (QoS::AtMostOnce, 0, false)
        );
        assert!(peer.borrow().replay().is_empty());
    }
}
