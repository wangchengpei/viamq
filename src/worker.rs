use crate::session;
use crate::{
    auth, invalid,
    session::{Broker, Session, Sessions, Stage},
    storage, Config,
};
use std::{
    cell::RefCell,
    io,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

pub struct State {
    pub sessions: Sessions,
    pub accounts: Option<auth::Accounts>,
}

impl State {
    pub fn disconnect(&self, key: &str, id: u64) -> io::Result<()> {
        let sessions = &self.sessions;
        let session = sessions.peers.borrow().get(key).cloned();
        if let Some(session) = session.filter(|s| s.borrow().owner == id) {
            let mut peer = session.borrow_mut();
            drop(peer.detach());
            let now = session::now_ms()?;
            sessions.schedule_disconnect(&mut peer, now);
            if peer.disk.is_some() && (peer.deadline.is_some() || peer.will.is_some()) {
                peer.disconnect_dirty = true;
                if peer.will.is_some() && peer.will_deadline.is_none() {
                    peer.will_deadline = Some(now);
                }
                sessions.schedule_expiry(now);
                drop(peer);
                sessions.purge_expired()?;
            } else {
                let persistent = peer.persistent;
                let will = if peer.will_deadline.is_none() {
                    peer.will.take()
                } else {
                    None
                };
                drop(peer);
                session::dispatch_will(sessions, &session, will);
                if !persistent {
                    sessions.peers.borrow_mut().remove(key);
                }
            }
        }
        Ok(())
    }

    pub fn connected_peer(&self, key: &str, owner: u64) -> io::Result<Rc<RefCell<Session>>> {
        self.sessions
            .peers
            .borrow()
            .get(key)
            .cloned()
            .filter(|s| {
                let peer = s.borrow();
                peer.owner == owner && peer.link.is_some()
            })
            .ok_or(io::ErrorKind::NotConnected.into())
    }

    pub fn reload_accounts(&mut self, next: auth::Accounts) -> io::Result<()> {
        let old = self
            .accounts
            .as_ref()
            .ok_or_else(|| invalid("authentication disabled"))?;
        let mut peers = self.sessions.peers.borrow_mut();
        let tx = self
            .sessions
            .store
            .as_ref()
            .map(|db| db.unchecked_transaction())
            .transpose()
            .map_err(io::Error::other)?;
        // Finish all fallible storage work before changing the active sessions or policy.
        for peer in peers.values() {
            let peer = peer.borrow();
            let name = peer
                .principal
                .as_deref()
                .ok_or_else(|| invalid("missing session principal"))?;
            let account = next.get(name);
            if account == old.get(name) {
                continue;
            }
            if let Some(disk) = &peer.disk {
                let Some(account) = account else {
                    disk.delete()?;
                    continue;
                };
                for filter in peer.topics.keys().filter(|f| !account.may_subscribe(f)) {
                    disk.unsubscribe(filter)?;
                }
                for pending in peer
                    .pending
                    .iter()
                    .filter(|p| !account.can_receive(&p.msg.topic))
                {
                    disk.remove_pending(pending.msg.pkid)?;
                }
                if peer
                    .will
                    .as_ref()
                    .is_some_and(|w| !account.may_publish(&w.topic))
                {
                    disk.clear_will()?;
                }
            }
        }
        if let Some(tx) = tx {
            tx.commit().map_err(io::Error::other)?;
        }
        peers.retain(|_, peer| {
            let mut peer = peer.borrow_mut();
            let name = peer
                .principal
                .as_deref()
                .expect("validated session principal");
            let account = next.get(name);
            if account == old.get(name) {
                return true;
            }
            drop(peer.detach());
            let Some(account) = account else {
                return false;
            };
            peer.topics.retain(|f, _| account.may_subscribe(f));
            peer.pending.retain(|p| account.can_receive(&p.msg.topic));
            peer.pending_bytes = peer
                .pending
                .iter()
                .map(|p| crate::session::delivery_bytes(&p.msg))
                .sum();
            if peer
                .will
                .as_ref()
                .is_some_and(|w| !account.may_publish(&w.topic))
            {
                peer.will = None;
                peer.will_deadline = None;
            }
            true
        });
        self.accounts = Some(next);
        Ok(())
    }

    fn open(mut config: Config, uplink: Option<crate::bridge::Uplink>) -> io::Result<Self> {
        let accounts = config
            .auth
            .take()
            .filter(|a| a.enabled)
            .map(auth::Config::into_accounts);
        let mut broker = Broker {
            config,
            uplink,
            ..Default::default()
        };
        let config = &broker.config;
        if config.storage_db.is_none()
            && broker.uplink.as_ref().is_some_and(|u| u.requires_storage())
        {
            return Err(invalid("durable bridge requires storage_db"));
        }
        if let Some(path) = config.storage_db.as_ref().or(config.retained_db.as_ref()) {
            let db = storage::open(path, broker.retained.get_mut(), config)
                .map_err(|err| io::Error::new(err.kind(), format!("open SQLite storage: {err}")))?;
            let db = Rc::new(db);
            if let Some(deadline) = crate::bridge::open_outbox(
                &db,
                broker.uplink.as_ref(),
                config.max_remaining_length,
            )? {
                broker.schedule_expiry(deadline);
            }
            broker.retained_bytes.set(
                broker
                    .retained
                    .get_mut()
                    .values()
                    .map(|r| crate::session::delivery_bytes(&r.msg))
                    .sum(),
            );
            for value in broker.retained.borrow().values() {
                if let Some(end) = value.msg.expires_at {
                    broker.schedule_expiry(end);
                }
            }
            const HAS_SESSIONS: &str =
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='sessions')";
            if config.storage_db.is_some() {
                let limit = config.max_persistent;
                storage::restore(&db, &mut broker, limit, accounts.as_ref())?;
            } else if db
                .query_row(HAS_SESSIONS, [], |row| row.get::<_, bool>(0))
                .map_err(io::Error::other)?
            {
                return Err(invalid("session database requires storage_db"));
            }
            broker.store = Some(db);
        }
        Ok(Self {
            sessions: Rc::new(broker),
            accounts,
        })
    }
}

enum Job {
    Call(Box<dyn FnOnce(&mut State) + Send>),
    PubAck(Ack),
}

struct Ack {
    key: String,
    owner: u64,
    mid: u16,
    queued: Option<Instant>,
    reply: oneshot::Sender<io::Result<()>>,
}

fn apply_acks(state: &State, batch: Vec<Ack>) {
    let mut durable = Vec::new();
    let purge = state.sessions.purge_expired();
    for ack in batch {
        crate::timing::record(ack.queued, "wait_puback");
        let result = purge
            .as_ref()
            .map_err(|e| io::Error::new(e.kind(), e.to_string()))
            .and_then(|_| state.connected_peer(&ack.key, ack.owner));
        let result = match result {
            Ok(peer) => {
                let mut session = peer.borrow_mut();
                if let Some(index) =
                    session.delivery_index(ack.mid, crate::QoS::AtLeastOnce, Stage::Published)
                {
                    if session.disk.is_some() {
                        drop(session);
                        durable.push((ack, peer, index));
                        continue;
                    }
                    session.forget_pending(index);
                }
                Ok(())
            }
            Err(error) => Err(error),
        };
        let _ = ack.reply.send(result);
    }
    if durable.is_empty() {
        return;
    }
    let start = crate::timing::start();
    let result = (|| -> io::Result<()> {
        let db = state
            .sessions
            .store
            .as_ref()
            .expect("durable session database");
        let tx = db.unchecked_transaction().map_err(io::Error::other)?;
        for (ack, peer, _) in &durable {
            peer.borrow()
                .disk
                .as_ref()
                .unwrap()
                .remove_pending(ack.mid)?;
        }
        tx.commit().map_err(io::Error::other)
    })();
    if let Some(start) = start {
        eprintln!(
            "storage_timing sql_puback_batch {} {}",
            start.elapsed().as_nanos(),
            durable.len()
        );
    }
    // Each connection awaits its ack before submitting another job, so these indices stay valid.
    for (ack, peer, index) in durable {
        let reply = match &result {
            Ok(()) => {
                peer.borrow_mut().forget_pending(index);
                Ok(())
            }
            Err(error) => Err(io::Error::new(error.kind(), error.to_string())),
        };
        let _ = ack.reply.send(reply);
    }
}

#[derive(Clone)]
pub struct Worker(mpsc::Sender<Job>);

fn expiry_wait(deadline_ms: u64, now_ms: u64) -> Duration {
    // Wall-clock deadlines can pass during suspend or a clock step while Tokio waits on monotonic time.
    Duration::from_millis(deadline_ms.saturating_sub(now_ms)).min(Duration::from_secs(60))
}

impl Worker {
    pub async fn start(config: Config, uplink: Option<crate::bridge::Uplink>) -> io::Result<Self> {
        let (jobs, mut queue) = mpsc::channel::<Job>(crate::QUEUE_DEPTH);
        let (ready, started) = oneshot::channel();
        let runtime = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name("viamq-state".into())
            .spawn(move || match State::open(config, uplink) {
                Ok(mut state) => {
                    let _ = ready.send(Ok(()));
                    runtime.block_on(async {
                        loop {
                            let next = state.sessions.next_expiry.get();
                            let job = if let Some(deadline) = next {
                                let wait = crate::session::now_ms()
                                    .map(|now| expiry_wait(deadline, now))
                                    .unwrap_or(Duration::from_secs(1));
                                match tokio::time::timeout(wait, queue.recv()).await {
                                    Ok(job) => job,
                                    Err(_) => {
                                        if let Err(error) = state.sessions.purge_expired() {
                                            eprintln!("session expiry: {error}");
                                            tokio::time::sleep(std::time::Duration::from_secs(1))
                                                .await;
                                        }
                                        continue;
                                    }
                                }
                            } else {
                                queue.recv().await
                            };
                            let Some(job) = job else { break };
                            match job {
                                Job::Call(run) => run(&mut state),
                                Job::PubAck(first) => {
                                    let mut batch = vec![first];
                                    let mut following = None;
                                    while batch.len() < crate::QUEUE_DEPTH {
                                        match queue.try_recv() {
                                            Ok(Job::PubAck(ack)) => batch.push(ack),
                                            Ok(Job::Call(run)) => {
                                                following = Some(run);
                                                break;
                                            }
                                            Err(_) => break,
                                        }
                                    }
                                    apply_acks(&state, batch);
                                    if let Some(run) = following {
                                        run(&mut state);
                                    }
                                }
                            }
                        }
                    });
                }
                Err(error) => {
                    let _ = ready.send(Err(error));
                }
            })?;
        started.await.map_err(io::Error::other)??;
        Ok(Self(jobs))
    }

    pub async fn puback(&self, key: String, owner: u64, mid: u16) -> io::Result<()> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Job::PubAck(Ack {
                key,
                owner,
                mid,
                queued: crate::timing::start(),
                reply,
            }))
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        result.await.map_err(io::Error::other)?
    }

    pub async fn call<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut State) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.call_without_expiry(move |state| {
            state.sessions.purge_expired()?;
            op(state)
        })
        .await
    }

    pub async fn call_without_expiry<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut State) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Job::Call(Box::new(move |state| {
                let _ = reply.send(op(state));
            })))
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        result.await.map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_disconnect_write_releases_link_and_retries_original_deadline() {
        let mut broker = Broker::default();
        let db = Rc::new(rusqlite::Connection::open_in_memory().unwrap());
        storage::restore(&db, &mut broker, 2, None).unwrap();
        let disk = storage::DiskSession {
            db: db.clone(),
            id: "edge".into(),
        };
        disk.create(None).unwrap();
        let (sender, _inbox) = mpsc::channel(1);
        let (taken_over, _taken) = oneshot::channel();
        let peer = Rc::new(RefCell::new(Session {
            disk: Some(disk),
            owner: 1,
            expiry_interval: Some(300),
            persistent: true,
            link: Some(session::Link { sender, taken_over }),
            ..Default::default()
        }));
        broker.peers.get_mut().insert("edge".into(), peer.clone());
        let state = State {
            sessions: Rc::new(broker),
            accounts: None,
        };
        db.execute_batch("CREATE TEMP TRIGGER fail BEFORE INSERT ON session_expiry BEGIN SELECT RAISE(ABORT,'disk full'); END").unwrap();
        assert!(state.disconnect("edge", 1).is_err());
        assert!(peer.borrow().link.is_none() && peer.borrow().disconnect_dirty);
        let expected = peer.borrow().deadline.unwrap();
        db.execute_batch("DROP TRIGGER fail").unwrap();
        state.sessions.purge_expired().unwrap();
        assert!(!peer.borrow().disconnect_dirty);
        assert_eq!(
            db.query_row(
                "SELECT deadline FROM session_expiry WHERE id='edge'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            expected
        );
    }

    #[test]
    fn idle_expiry_rechecks_wall_clock_after_time_steps() {
        let deadline = 3_600_000;
        assert_eq!(expiry_wait(deadline, 0), Duration::from_secs(60));
        assert_eq!(
            expiry_wait(deadline, deadline - 250),
            Duration::from_millis(250)
        );
        // A backward correction extends the wait; a forward correction makes it due.
        assert_eq!(
            expiry_wait(deadline, deadline - 90_000),
            Duration::from_secs(60)
        );
        assert_eq!(expiry_wait(deadline, deadline + 1), Duration::ZERO);
    }
}
