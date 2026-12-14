mod auth;
mod bridge;
mod mqtt5;
mod session;
mod storage;
mod timing;
mod tls;
mod topic;
mod websocket;
mod worker;
use mqtt5::Incoming;
use session::Publish;
use session::{Link, Replay, Session, Sessions, Stage, Subscription};
use worker::{State, Worker};

use bytes::BytesMut;
use mqttbytes::{
    v4::{self, ConnAck, ConnectReturnCode, Packet, PubAck, PubComp, PubRec, PubRel, UnsubAck},
    QoS,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::{cell::RefCell, collections::HashMap, io, net::SocketAddr, rc::Rc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::{mpsc, oneshot, Semaphore},
    time::{sleep, timeout, Instant},
};

const DEFAULT_MAX_REMAINING_LENGTH: usize = 64 * 1024;
const QUEUE_DEPTH: usize = 32;
const CONNECTION_HEADROOM: usize = 16;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListenerConfig {
    #[serde(default)]
    websocket: bool,
    listen: SocketAddr,
    tls: Option<tls::Config>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum JournalMode {
    Wal,
}

#[derive(serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    auth: Option<auth::Config>,
    bridge: Option<bridge::Config>,
    experimental_mqtt5: bool,
    mqtt5_max_keep_alive_secs: u16,
    websocket: bool,
    additional_listeners: Vec<ListenerConfig>,
    listen: SocketAddr,
    tls: Option<tls::Config>,
    stats_interval_secs: u32,
    publish_stats: bool,
    max_remaining_length: usize,
    max_online: usize,
    max_persistent: usize,
    max_session_pending_messages: u16,
    max_incoming_qos2: u16,
    max_session_pending_bytes: usize,
    max_total_pending_bytes: usize,
    max_retained_topics: usize,
    max_retained_bytes: usize,
    max_session_subscriptions: Option<usize>,
    storage_journal_mode: Option<JournalMode>,
    storage_db: Option<std::path::PathBuf>,
    retained_db: Option<std::path::PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            auth: None,
            bridge: None,
            experimental_mqtt5: false,
            mqtt5_max_keep_alive_secs: 0,
            websocket: false,
            additional_listeners: Vec::new(),
            listen: ([127, 0, 0, 1], 1883).into(),
            tls: None,
            stats_interval_secs: 0,
            publish_stats: false,
            max_remaining_length: DEFAULT_MAX_REMAINING_LENGTH,
            max_online: 64,
            max_persistent: 128,
            max_session_pending_messages: 32,
            max_incoming_qos2: 32,
            max_session_pending_bytes: 1024 * 1024,
            max_total_pending_bytes: 32 * 1024 * 1024,
            max_session_subscriptions: None,
            max_retained_topics: 1024,
            max_retained_bytes: 64 * 1024 * 1024,
            retained_db: None,
            storage_db: None,
            storage_journal_mode: None,
        }
    }
}

const STATS_TOPIC: &str = "$SYS/broker/stats";

impl Config {
    fn reserved_topic(&self, topic: &str) -> bool {
        self.publish_stats && topic == STATS_TOPIC
    }

    fn load(path: Option<std::ffi::OsString>) -> io::Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let path = std::path::Path::new(&path);
        let contents = std::fs::read_to_string(path)
            .map_err(|err| io::Error::new(err.kind(), format!("{}: {err}", path.display())))?;
        let config: Self = toml::from_str(&contents)
            .map_err(|err| invalid(format!("{}: {err}", path.display())))?;
        if let Some(auth) = &config.auth {
            auth.validate()?;
        }
        if !(1..=268_435_455).contains(&config.max_remaining_length) {
            return Err(invalid("max_remaining_length outside supported range"));
        }
        if config.publish_stats && config.stats_interval_secs == 0 {
            return Err(invalid("publish_stats requires stats_interval_secs > 0"));
        }
        if config.max_online == 0
            || config.max_online > Semaphore::MAX_PERMITS - CONNECTION_HEADROOM
        {
            return Err(invalid("max_online outside supported range"));
        }
        if config.storage_db.is_some() && config.retained_db.is_some() {
            return Err(invalid("select storage_db or retained_db"));
        }
        if config.storage_journal_mode.is_some() && config.storage_db.is_none() {
            return Err(invalid("storage_journal_mode requires storage_db"));
        }
        Ok(config)
    }
}

fn invalid(error: impl std::fmt::Debug) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{error:?}"))
}

fn valid_topic(topic: &str) -> bool {
    !topic.is_empty() && !topic.contains(['#', '+', '\0'])
}

fn valid_client_header(byte: u8) -> bool {
    let flags = byte & 0x0f;
    match byte >> 4 {
        1 | 4 | 5 | 7 | 12 | 14 => flags == 0,
        6 | 8 | 10 => flags == 2,
        3 => {
            let qos = (flags >> 1) & 3;
            qos != 3 && (qos != 0 || flags & 8 == 0)
        }
        _ => false,
    }
}

fn decode_packet(buffer: &mut BytesMut, limit: usize) -> Result<Packet, mqttbytes::Error> {
    if !matches!(buffer.first(), Some(0x10 | 0x82)) {
        return v4::read(buffer, limit);
    }
    let header = mqttbytes::check(buffer.iter(), limit)?;
    let frame = buffer.split_to(header.frame_length()).freeze();
    // check() has already verified that the Remaining Length field terminates.
    let body_start = 2 + frame[1..].iter().position(|byte| byte & 0x80 == 0).unwrap();
    let body = &frame[body_start..];
    if frame[0] == 0x82 {
        let sub = v4::Subscribe::read(header, frame.clone())?;
        // mqttbytes keeps the QoS but discards the six reserved bits.
        let mut offset = 2; // Packet Identifier
        for filter in &sub.filters {
            offset += filter.len();
            if body[offset - 1] > 2 || !topic::valid_subscription(&filter.path) {
                return Err(mqttbytes::Error::IncorrectPacketFormat);
            }
        }
        return Ok(Packet::Subscribe(sub));
    }
    // Negotiate the version before applying the 3.1.1 payload layout.
    if let Some([level, ..]) = body.strip_prefix(b"\0\x04MQTT") {
        if *level != 4 {
            return Err(mqttbytes::Error::InvalidProtocolLevel(*level));
        }
    }
    let mut connect = v4::Connect::read(header, frame.clone())?;
    // The decoder verified the MQTT name, level and keep-alive, but discards
    // credential presence bits and ignores trailing payload bytes.
    let flags = body[7];
    let username = flags & 0x80 != 0;
    let password = flags & 0x40 != 0;
    if flags & 1 != 0 || (password && !username) {
        return Err(mqttbytes::Error::IncorrectPacketFormat);
    }
    if username && connect.login.is_none() {
        connect.login = Some(v4::Login::new("", ""));
    }
    let mut expected = connect.len();
    if let Some(login) = &connect.login {
        if login.username.contains('\0') {
            return Err(mqttbytes::Error::IncorrectPacketFormat);
        }
        // mqttbytes omits the two-byte length of an explicitly empty field.
        expected += 2 * usize::from(username && login.username.is_empty());
        expected += 2 * usize::from(password && login.password.is_empty());
    }
    if body.len() != expected {
        return Err(mqttbytes::Error::IncorrectPacketFormat);
    }
    Ok(Packet::Connect(connect))
}

async fn packet(
    socket: &mut (impl AsyncRead + Unpin),
    buffer: &mut BytesMut,
    max_remaining_length: usize,
    version: &mut mqtt5::Version,
) -> io::Result<Incoming> {
    loop {
        if buffer
            .first()
            .is_some_and(|&byte| !valid_client_header(byte))
        {
            return Err(invalid("invalid MQTT 3.1.1 client fixed header"));
        }
        // These control packets have a fixed, single-byte Remaining Length in MQTT 3.1.1.
        if let [header, length, ..] = buffer.as_ref() {
            let expected = match header {
                0x40 | 0x50 | 0x62 | 0x70 | 0xe0
                    if matches!(version, mqtt5::Version::Five { .. }) =>
                {
                    None
                }
                0x40 | 0x50 | 0x62 | 0x70 => Some(2),
                0xc0 | 0xe0 => Some(0),
                _ => None,
            };
            if expected.is_some_and(|n| n != *length) {
                return Err(invalid("invalid MQTT 3.1.1 control packet length"));
            }
        }
        match version.decode(buffer, max_remaining_length) {
            Ok(packet) => return Ok(packet),
            Err(mqttbytes::Error::InsufficientBytes(_)) => {}
            Err(error @ mqttbytes::Error::PayloadSizeLimitExceeded(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::FileTooLarge,
                    format!("{error:?}"),
                ));
            }
            Err(mqttbytes::Error::InvalidProtocolLevel(level)) => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("unsupported MQTT protocol level {level}"),
                ));
            }
            Err(error) => return Err(invalid(error)),
        }
        let mut chunk = [0; 4096];
        let count = socket.read(&mut chunk).await?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buffer.extend_from_slice(&chunk[..count]);
    }
}

async fn write(socket: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        socket.write_all(bytes).await?;
        socket.flush().await
    })
    .await?
}

struct Attached {
    keep_alive: u16,
    window_ready: Option<Arc<tokio::sync::Notify>>,
    key: String,
    replay: Vec<Replay>,
    inbox: mpsc::Receiver<Publish>,
    taken_over: oneshot::Receiver<()>,
}

fn attach(
    state: &State,
    id: u64,
    connect: v4::Connect,
    will_properties: bytes::Bytes,
    version: mqtt5::Version,
) -> io::Result<(BytesMut, Option<Attached>)> {
    let accounts = state.accounts.as_ref();
    let config = &state.sessions.config;
    let sessions = &state.sessions;
    let account = accounts.and_then(|users| {
        let login = connect.login.as_ref()?;
        auth::authenticate(users, &login.username, &login.password)
    });
    let mut code = if accounts.is_some() && account.is_none()
        || accounts.is_none() && connect.login.is_some()
    {
        ConnectReturnCode::NotAuthorized
    } else if version == mqtt5::Version::Four
        && connect.client_id.is_empty()
        && !connect.clean_session
    {
        ConnectReturnCode::BadClientId
    } else if connect
        .last_will
        .as_ref()
        .is_some_and(|will| !valid_topic(&will.topic))
    {
        return Err(invalid("invalid will topic"));
    } else if connect.last_will.as_ref().is_some_and(|will| {
        sessions.config.reserved_topic(&will.topic)
            || account.is_some_and(|a| !a.may_publish(&will.topic))
    }) {
        sessions.will_acl_rejections.increment();
        ConnectReturnCode::NotAuthorized
    } else {
        ConnectReturnCode::Success
    };
    // A NUL prefix cannot collide with a valid MQTT client identifier.
    if connect.client_id.contains('\0') {
        return Err(invalid("invalid client id"));
    }
    let assign_id = connect.client_id.is_empty() && matches!(version, mqtt5::Version::Five { .. });
    let key = if assign_id {
        loop {
            let mut bytes = [0; 16];
            getrandom::getrandom(&mut bytes).map_err(|err| io::Error::other(err.to_string()))?;
            let candidate = format!("{:032x}", u128::from_be_bytes(bytes));
            if !sessions.peers.borrow().contains_key(&candidate) {
                break candidate;
            }
        }
    } else if connect.client_id.is_empty() {
        format!("\0{id}")
    } else {
        connect.client_id
    };
    let expiry = match version {
        mqtt5::Version::Five {
            expiry: seconds, ..
        } => seconds,
        _ if connect.clean_session => 0,
        _ => u32::MAX,
    };
    let interval = (expiry != 0 && expiry != u32::MAX).then_some(expiry);
    let persistent = expiry != 0;
    let previous = sessions.peers.borrow().get(&key).cloned();
    let principal = connect.login.as_ref().map(|login| login.username.as_str());
    if previous
        .as_ref()
        .is_some_and(|s| s.borrow().principal.as_deref() != principal)
    {
        code = ConnectReturnCode::NotAuthorized;
    }
    let replacing_persistent = previous.as_ref().is_some_and(|s| s.borrow().persistent);
    let present = !connect.clean_session && replacing_persistent;
    if present
        && code == ConnectReturnCode::Success
        && matches!(version, mqtt5::Version::Four)
        && previous
            .as_ref()
            .unwrap()
            .borrow()
            .topics
            .values()
            .any(|sub| sub.preserve_retain || sub.no_local)
    {
        code = ConnectReturnCode::ServiceUnavailable;
    }
    if code == ConnectReturnCode::Success {
        let peers = sessions.peers.borrow();
        let replacing_online = previous.as_ref().is_some_and(|s| s.borrow().link.is_some());
        let limit = if !replacing_online
            && peers.values().filter(|s| s.borrow().link.is_some()).count() >= config.max_online
        {
            sessions.online_rejections.increment();
            Some("online connection limit")
        } else if persistent
            && !replacing_persistent
            && peers.values().filter(|s| s.borrow().persistent).count() >= config.max_persistent
        {
            sessions.persistent_rejections.increment();
            Some("persistent session limit")
        } else {
            None
        };
        if let Some(reason) = limit {
            eprintln!("connection {id}: {reason}");
            if matches!(version, mqtt5::Version::Five { .. }) {
                return Ok((mqtt5::frame(0x20, &[0, 0x97, 0]), None));
            }
            code = ConnectReturnCode::ServiceUnavailable;
        }
    }
    let cap = config.mqtt5_max_keep_alive_secs;
    let server_keep_alive = (matches!(version, mqtt5::Version::Five { .. })
        && cap != 0
        && (connect.keep_alive == 0 || connect.keep_alive > cap))
        .then_some(cap);
    let ack = encode_connack(
        ConnAck::new(code, code == ConnectReturnCode::Success && present),
        version,
        assign_id.then_some(key.as_str()),
        server_keep_alive,
        config.max_remaining_length,
    )?;
    if !version.allows_size(ack.len()) {
        return Err(invalid("CONNACK exceeds client Maximum Packet Size"));
    }
    if code != ConnectReturnCode::Success {
        return Ok((ack, None));
    }
    if let Some(old) = &previous {
        if !present && old.borrow().will_deadline.is_some() {
            // Deliver the offline Will before replacing its SQLite session row.
            session::publish_pending_will(sessions, old, session::now_ms()?)?;
        }
    }
    let session = if present {
        previous.as_ref().unwrap().clone()
    } else {
        Rc::new(RefCell::new(Session::default()))
    };
    let will_expiry = match version {
        mqtt5::Version::Five { will_expiry, .. } => will_expiry,
        _ => None,
    };
    let will_delay = match version {
        mqtt5::Version::Five { will_delay, .. } => will_delay,
        _ => 0,
    };
    let will = connect.last_will.map(|will| {
        let mut msg = Publish::from(v4::Publish {
            topic: will.topic,
            payload: will.message,
            qos: will.qos,
            retain: will.retain,
            dup: false,
            pkid: 0,
        });
        if let mqtt5::Version::Five { will_format, .. } = version {
            msg.payload_format = will_format;
            msg.forwarded_properties = will_properties;
        }
        msg
    });
    if config.storage_db.is_some() && (persistent || replacing_persistent) {
        let db = sessions.store.as_ref().unwrap();
        let disk = storage::DiskSession {
            db: db.clone(),
            id: key.clone(),
        };
        let tx = db.unchecked_transaction().map_err(io::Error::other)?;
        if persistent {
            if !present {
                disk.create(principal)?;
            }
            if let Some(msg) = &will {
                disk.save_will(msg, 0, will_expiry, Some(will_delay))?;
            } else if present {
                disk.clear_will()?;
            }
            disk.expiry(interval, None)?;
        } else if replacing_persistent {
            disk.delete()?;
        }
        tx.commit().map_err(io::Error::other)?;
        session.borrow_mut().disk = persistent.then_some(disk);
    }
    if let Some(old) = &previous {
        // A failed session write must leave the online owner and its Will intact.
        if let Some(link) = old.borrow_mut().detach() {
            let _ = link.taken_over.send(());
        }
        if !present {
            sessions.peers.borrow_mut().remove(&key);
        }
        if old.borrow().will_deadline.is_none() && (!present || old.borrow().will_delay == 0) {
            let will = old.borrow_mut().will.take();
            session::dispatch_will(sessions, old, will);
        }
    }
    let (sender, inbox) = mpsc::channel(QUEUE_DEPTH);
    let (notify_takeover, taken_over) = oneshot::channel();
    {
        let mut peer = session.borrow_mut();
        peer.link = Some(Link {
            sender,
            taken_over: notify_takeover,
        });
        peer.client_id = if key.starts_with('\0') {
            String::new()
        } else {
            key.clone()
        };
        peer.will_deadline = None;
        peer.will_expiry = will_expiry;
        peer.will_delay = will_delay;
        peer.will = will;
        peer.principal = principal.map(str::to_owned);
        peer.expiry_interval = interval;
        peer.deadline = None;
        peer.owner = id;
        peer.persistent = persistent;
    }
    sessions
        .peers
        .borrow_mut()
        .insert(key.clone(), session.clone());
    let window_ready = match version {
        mqtt5::Version::Five {
            receive_maximum, ..
        } if receive_maximum < config.max_session_pending_messages => {
            Some(session.borrow_mut().open_window(receive_maximum))
        }
        _ => None,
    };
    let replay = session.borrow().replay();
    Ok((
        ack,
        Some(Attached {
            keep_alive: server_keep_alive.unwrap_or(connect.keep_alive),
            window_ready,
            key,
            replay,
            inbox,
            taken_over,
        }),
    ))
}

struct Client {
    outbound_aliases: HashMap<String, u16>,
    window_ready: Option<Arc<tokio::sync::Notify>>,
    worker: Worker,
    version: mqtt5::Version,
    key: String,
    id: u64,
}

impl Client {
    async fn apply<T: Send + 'static>(
        &self,
        operation: &'static str,
        op: impl FnOnce(&State, &RefCell<Session>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let key = self.key.clone();
        let id = self.id;
        let queued = timing::start();
        self.worker
            .call(move |state| {
                timing::record(queued, operation);
                let peer = state.connected_peer(&key, id)?;
                op(state, &peer)
            })
            .await
    }
}

fn encode_connack(
    ack: ConnAck,
    version: mqtt5::Version,
    assigned: Option<&str>,
    server_keep_alive: Option<u16>,
    max_remaining_length: usize,
) -> io::Result<BytesMut> {
    if matches!(version, mqtt5::Version::Five { .. }) {
        return Ok(mqtt5::connack(
            ack.code,
            ack.session_present,
            assigned,
            server_keep_alive,
            max_remaining_length,
        ));
    }
    let mut frame = BytesMut::new();
    ack.write(&mut frame).map_err(invalid)?;
    Ok(frame)
}

async fn serve_listener(
    socket: impl AsyncRead + AsyncWrite + Unpin,
    websocket: bool,
    id: u64,
    worker: Worker,
    limit: usize,
    mqtt5: bool,
) -> io::Result<()> {
    if websocket {
        let mut stream =
            timeout(Duration::from_secs(10), websocket::accept(socket, limit)).await??;
        let result = serve(&mut stream, id, worker, limit, mqtt5).await;
        let _ = timeout(Duration::from_secs(1), stream.shutdown()).await;
        result
    } else {
        serve(socket, id, worker, limit, mqtt5).await
    }
}

async fn serve(
    mut socket: impl AsyncRead + AsyncWrite + Unpin,
    id: u64,
    worker: Worker,
    max_remaining_length: usize,
    experimental_mqtt5: bool,
) -> io::Result<()> {
    let mut version = if experimental_mqtt5 {
        mqtt5::Version::Negotiate
    } else {
        mqtt5::Version::Four
    };
    let mut buffer = BytesMut::new();
    let (connect, will_properties) = match timeout(
        Duration::from_secs(10),
        packet(&mut socket, &mut buffer, max_remaining_length, &mut version),
    )
    .await?
    {
        Ok(Incoming::Connect(connect, props)) => (connect, props),
        Ok(Incoming::RefusedConnect(reason)) => {
            let ack = mqtt5::frame(0x20, &[0, reason, 0]);
            if version.allows_size(ack.len()) {
                write(&mut socket, &ack).await?;
            }
            return Ok(());
        }
        Ok(_) => return Err(invalid("expected CONNECT")),
        Err(error) if error.kind() == io::ErrorKind::Unsupported => {
            let ack = encode_connack(
                ConnAck::new(ConnectReturnCode::RefusedProtocolVersion, false),
                mqtt5::Version::Four,
                None,
                None,
                max_remaining_length,
            )?;
            return write(&mut socket, &ack).await;
        }
        Err(error) => return Err(error),
    };
    let (ack, attached) = worker
        .call(move |state| attach(state, id, connect, will_properties, version))
        .await?;
    let Some(Attached {
        keep_alive,
        window_ready,
        key,
        replay,
        inbox,
        mut taken_over,
    }) = attached
    else {
        if version.allows_size(ack.len()) {
            write(&mut socket, &ack).await?;
        }
        return Ok(());
    };
    let mut client = Client {
        outbound_aliases: HashMap::new(),
        window_ready,
        version,
        worker: worker.clone(),
        key: key.clone(),
        id,
    };
    let result = async {
        write(&mut socket, &ack).await?;
        for packet in replay {
            if inbox.is_closed() {
                return Ok(());
            }
            match packet {
                Replay::Publish(msg) => send_publish(&mut socket, &mut client, msg).await?,
                Replay::Release(id) => send_release(&mut socket, id).await?,
            }
        }
        transfer(
            &mut socket,
            buffer,
            keep_alive,
            &mut client,
            inbox,
            max_remaining_length,
        )
        .await
    }
    .await;
    // Finish any in-progress frame before sending the takeover notice.
    let result = if taken_over.try_recv().is_ok()
        && matches!(version, mqtt5::Version::Five { .. })
        && (result.is_ok()
            || result
                .as_ref()
                .is_err_and(|err| err.kind() == io::ErrorKind::NotConnected))
    {
        write(&mut socket, &[0xe0, 1, 0x8e]).await
    } else {
        result
    };
    worker
        .call_without_expiry(move |state| state.disconnect(&key, id))
        .await?;
    result
}

async fn send_release(socket: &mut (impl AsyncWrite + Unpin), id: u16) -> io::Result<()> {
    let mut frame = BytesMut::new();
    PubRel::new(id).write(&mut frame).map_err(invalid)?;
    write(socket, &frame).await
}

async fn send_publish(
    socket: &mut (impl AsyncWrite + Unpin),
    client: &mut Client,
    msg: Publish,
) -> io::Result<()> {
    if msg.qos != QoS::AtMostOnce {
        let id = msg.pkid;
        client
            .apply("wait_mark_sent", move |_, s| s.borrow_mut().mark_sent(id))
            .await?;
    }
    write_publish(socket, msg, client).await
}

async fn write_publish(
    socket: &mut (impl AsyncWrite + Unpin),
    msg: Publish,
    client: &mut Client,
) -> io::Result<()> {
    let remaining = msg.remaining()?;
    let mut topic_alias = None;
    let mut omit_topic = false;
    let property_len = msg
        .subscription_ids
        .iter()
        .map(|id| 1 + mqtt5::varint_size(*id as usize))
        .sum::<usize>()
        + if remaining.is_some() { 5 } else { 0 }
        + if msg.payload_format.is_some() { 2 } else { 0 }
        + msg.forwarded_properties.len();
    let length_with_properties = |len| msg.packet.len() + mqtt5::varint_size(len) + len;
    let mut length = length_with_properties(property_len);
    if let mqtt5::Version::Five {
        topic_alias_maximum,
        ..
    } = client.version
    {
        if let Some(id) = client.outbound_aliases.get(&msg.topic) {
            topic_alias = Some(*id);
            omit_topic = true;
            length = length_with_properties(property_len + 3) - msg.topic.len();
        } else if msg.topic.len() > 3
            && client.outbound_aliases.len()
                < usize::from(topic_alias_maximum.min(mqtt5::TOPIC_ALIAS_MAXIMUM))
            && client
                .version
                .allows_size(mqtt5::packet_size(length_with_properties(property_len + 3)))
        {
            topic_alias = Some(client.outbound_aliases.len() as u16 + 1);
            length = length_with_properties(property_len + 3);
        }
    }
    let oversized = !client.version.allows_size(mqtt5::packet_size(length));
    if oversized || (remaining == Some(0) && !msg.dup) {
        if msg.qos != QoS::AtMostOnce {
            let (id, end) = (msg.pkid, msg.expires_at);
            client
                .apply("discard_delivery", move |_, peer| {
                    let mut peer = peer.borrow_mut();
                    if let Some(index) = peer
                        .pending
                        .iter()
                        .position(|p| p.msg.pkid == id && p.msg.expires_at == end)
                    {
                        peer.remove_pending(index)?;
                    }
                    Ok(())
                })
                .await?;
        }
        return Ok(());
    }
    let version = client.version;
    let mut frame = BytesMut::new();
    if matches!(version, mqtt5::Version::Five { .. }) {
        let properties = if property_len != 0 || topic_alias.is_some() {
            let mut pairs = Vec::new();
            let metadata =
                mqtt5::read_forwarded_properties(&msg.forwarded_properties, |key, value| {
                    pairs.push((key.to_owned(), value.to_owned()));
                })
                .map_err(invalid)?;
            Some(mqttbytes::v5::PublishProperties {
                message_expiry_interval: remaining,
                payload_format_indicator: msg.payload_format,
                topic_alias,
                response_topic: metadata.response_topic.map(str::to_owned),
                correlation_data: metadata.correlation_data.map(bytes::Bytes::copy_from_slice),
                user_properties: pairs,
                subscription_identifiers: msg
                    .subscription_ids
                    .into_iter()
                    .map(|id| id as usize)
                    .collect(),
                content_type: metadata.content_type.map(str::to_owned),
            })
        } else {
            None
        };
        let msg = msg.packet;
        if let Some(id) = topic_alias.filter(|_| !omit_topic) {
            client.outbound_aliases.insert(msg.topic.clone(), id);
        }
        mqttbytes::v5::Publish {
            topic: if omit_topic { String::new() } else { msg.topic },
            qos: msg.qos,
            retain: msg.retain,
            dup: msg.dup,
            pkid: msg.pkid,
            payload: msg.payload,
            properties,
        }
        .write(&mut frame)
        .map_err(invalid)?;
        return write(socket, &frame).await;
    }
    msg.write(&mut frame).map_err(invalid)?;
    write(socket, &frame).await
}

async fn transfer(
    mut socket: impl AsyncRead + AsyncWrite + Unpin,
    mut buffer: BytesMut,
    keep_alive: u16,
    client: &mut Client,
    mut inbox: mpsc::Receiver<Publish>,
    max_remaining_length: usize,
) -> io::Result<()> {
    let mut version = client.version;
    let mut topic_aliases = HashMap::<u16, String>::new();
    let idle_limit = Duration::from_millis(u64::from(keep_alive) * 1500);
    let idle = sleep(idle_limit);
    tokio::pin!(idle);
    loop {
        if inbox.is_closed() {
            return Ok(());
        }
        let mut incoming = tokio::select! {
            _ = async { client.window_ready.as_ref().unwrap().notified().await }, if client.window_ready.is_some() => {
                let msg = client.apply("wait_receive_window", |_, peer| peer.borrow_mut().next_in_window()).await?;
                if let Some(msg) = msg {
                    write_publish(&mut socket, msg, client).await?;
                }
                continue;
            }
            _ = &mut idle, if !idle_limit.is_zero() => {
                if matches!(version, mqtt5::Version::Five { .. }) {
                    write(&mut socket, &[0xe0, 1, 0x8d]).await?;
                }
                return Err(io::ErrorKind::TimedOut.into());
            },
            message = inbox.recv() => match message {
                Some(msg) if !inbox.is_closed() => { write_publish(&mut socket, msg, client).await?; continue; },
                _ => return Ok(()),
            },
            incoming = packet(&mut socket, &mut buffer, max_remaining_length, &mut version) => match incoming {
                Err(err) if err.kind() == io::ErrorKind::FileTooLarge && matches!(version, mqtt5::Version::Five { .. }) => {
                    write(&mut socket, &[0xe0, 1, 0x95]).await?;
                    return Err(err);
                }
                result => result?,
            },
        };
        idle.as_mut().reset(Instant::now() + idle_limit);
        if let Incoming::Publish {
            message,
            alias: Some(id),
            forwarded_properties,
            ..
        } = &mut incoming
        {
            let reason = if !(1..=mqtt5::TOPIC_ALIAS_MAXIMUM).contains(id) {
                Some(0x94)
            } else if message.topic.is_empty() {
                match topic_aliases.get(id) {
                    None => Some(0x82),
                    // Stored publishes must fit the configured limit after alias resolution.
                    Some(topic)
                        if message.len() + topic.len() + forwarded_properties.len()
                            > max_remaining_length =>
                    {
                        Some(0x97)
                    }
                    Some(topic) => {
                        message.topic.clone_from(topic);
                        None
                    }
                }
            } else if valid_topic(&message.topic) {
                topic_aliases.insert(*id, message.topic.clone());
                None
            } else {
                Some(0x90)
            };
            if let Some(reason) = reason {
                write(&mut socket, &[0xe0, 1, reason]).await?;
                return Err(invalid("invalid or oversized aliased publish"));
            }
        }
        if matches!(incoming, Incoming::Packet(Packet::PingReq)) {
            write(&mut socket, &[0xd0, 0]).await?;
            continue;
        }
        if let Incoming::Packet(Packet::PubAck(ack)) = &incoming {
            if ack.pkid == 0 {
                return Err(invalid("zero PUBACK packet identifier"));
            }
            client
                .worker
                .puback(client.key.clone(), client.id, ack.pkid)
                .await?;
            continue;
        }
        let disconnect = matches!(incoming, Incoming::Packet(Packet::Disconnect));
        let operation = match incoming {
            Incoming::Packet(Packet::Publish(_)) | Incoming::Publish { .. } => "wait_publish",
            _ => "wait_other",
        };
        let (ack, retained) = client
            .apply(operation, move |state, session| {
                let principal = session.borrow();
                let account = principal
                    .principal
                    .as_ref()
                    .and_then(|name| state.accounts.as_ref()?.get(name));
                drop(principal);
                handle_packet(&state.sessions, session, account, incoming, version)
            })
            .await?;
        if !ack.is_empty() {
            if !version.allows_size(ack.len()) {
                return Err(invalid("response exceeds client Maximum Packet Size"));
            }
            write(&mut socket, &ack).await?;
        }
        if disconnect || ack.first() == Some(&0xe0) {
            return Ok(());
        }
        for msg in retained {
            if inbox.is_closed() {
                return Ok(());
            }
            if client.window_ready.is_none() || msg.qos == QoS::AtMostOnce {
                send_publish(&mut socket, client, msg).await?;
            }
        }
    }
}

fn handle_packet(
    sessions: &Sessions,
    session: &RefCell<Session>,
    account: Option<&auth::Account>,
    incoming: Incoming,
    version: mqtt5::Version,
) -> io::Result<(BytesMut, Vec<Publish>)> {
    let mut ack = BytesMut::new();
    let mut deadline = None;
    let mut payload_format = None;
    let mut forwarded_properties = bytes::Bytes::new();
    if matches!(version, mqtt5::Version::Five { .. }) {
        // An inbound QoS 2 exchange owns its identifier until PUBREL, including after resume.
        let response = match &incoming {
            Incoming::Publish { message, .. } if message.qos == QoS::AtLeastOnce => {
                Some((message.pkid, 0x40, 1))
            }
            Incoming::Subscribe(sub) => Some((sub.pkid, 0x90, sub.filters.len())),
            Incoming::Packet(Packet::Unsubscribe(sub)) => Some((sub.pkid, 0xb0, sub.topics.len())),
            _ => None,
        };
        if let Some((id, header, count)) = response {
            // A SUBACK or UNSUBACK needs one reason byte per filter, even on rejection.
            if header != 0x40 && !version.allows_size(mqtt5::packet_size(3 + count)) {
                return Err(invalid(
                    "subscription response exceeds client Maximum Packet Size",
                ));
            }
            if session.borrow().received.contains(&id) {
                let mut body = id.to_be_bytes().to_vec();
                if header != 0x40 {
                    body.push(0); // SUBACK and UNSUBACK property length
                }
                body.resize(body.len() + count, 0x91);
                return Ok((mqtt5::frame(header, &body), Vec::new()));
            }
        }
    }
    let packet = match incoming {
        Incoming::Packet(packet) => packet,
        Incoming::Connect(..) | Incoming::RefusedConnect(_) => {
            return Err(invalid("unexpected CONNECT"))
        }
        Incoming::DisconnectError(reason) => {
            ack.extend_from_slice(&[0xe0, 1, reason]);
            return Ok((ack, Vec::new()));
        }
        Incoming::RejectedPubRec(id) => {
            session
                .borrow_mut()
                .finish_delivery(id, QoS::ExactlyOnce, Stage::Published)?;
            return Ok((ack, Vec::new()));
        }
        Incoming::Publish {
            message,
            deadline: end,
            payload_format: format,
            forwarded_properties: props,
            ..
        } => {
            deadline = end;
            payload_format = format;
            forwarded_properties = props;
            Packet::Publish(message)
        }
        Incoming::Subscribe(sub) => {
            if sub.pkid == 0 || sub.filters.is_empty() {
                return Err(invalid("invalid SUBSCRIBE"));
            }
            let identifier = sub
                .properties
                .as_ref()
                .and_then(|p| p.id)
                .map(|id| id as u32);
            let mut codes = Vec::new();
            let mut granted = HashMap::new();
            let mut snapshot = HashMap::<String, (Publish, QoS)>::new();
            let (mut snapshot_count, mut snapshot_bytes) = (0, 0);
            {
                let client = session.borrow();
                let available = sessions.remaining_pending_bytes();
                let mut free_slots = sessions
                    .config
                    .max_session_subscriptions
                    .unwrap_or(usize::MAX)
                    .saturating_sub(client.topics.len());
                for filter in sub.filters {
                    if account.is_some_and(|a| !a.may_subscribe(&filter.path)) {
                        sessions.subscribe_acl_rejections.increment();
                        codes.push(0x87);
                    } else {
                        let new_filter = !client.topics.contains_key(&filter.path)
                            && !granted.contains_key(&filter.path);
                        if new_filter && free_slots == 0 {
                            sessions.subscription_limit_rejections.increment();
                            codes.push(0x97);
                            continue;
                        }
                        let qos = filter.qos;
                        let replay = match filter.retain_forward_rule {
                            mqttbytes::v5::RetainForwardRule::OnEverySubscribe => true,
                            mqttbytes::v5::RetainForwardRule::OnNewSubscribe => new_filter,
                            mqttbytes::v5::RetainForwardRule::Never => false,
                        };
                        if replay && topic::shared_filter(&filter.path).is_none() {
                            let retained = sessions.retained.borrow();
                            let mut changes = Vec::new();
                            let (mut count, mut bytes) = (snapshot_count, snapshot_bytes);
                            let mut stage = |r: &session::Retained| {
                                if filter.nolocal
                                    && r.publisher
                                        .as_ref()
                                        .is_none_or(|id| id == &client.client_id)
                                {
                                    return;
                                }
                                let msg = &r.msg;
                                let requested = if (msg.qos as u8) < qos as u8 {
                                    msg.qos
                                } else {
                                    qos
                                };
                                let previous = snapshot.get(&msg.topic);
                                let level = previous.map_or(requested, |(_, q)| {
                                    if *q as u8 > requested as u8 {
                                        *q
                                    } else {
                                        requested
                                    }
                                });
                                if level != QoS::AtMostOnce {
                                    if previous.is_none_or(|(_, q)| *q == QoS::AtMostOnce) {
                                        count += 1;
                                        bytes += session::delivery_bytes(
                                            previous.map_or(msg, |(m, _)| m),
                                        );
                                    }
                                    bytes += 4 * usize::from(identifier.is_some());
                                }
                                changes.push((msg.topic.clone(), level));
                            };
                            if filter.path.contains(['+', '#']) {
                                for r in retained
                                    .values()
                                    .filter(|r| topic::matches(&filter.path, &r.msg.topic))
                                {
                                    stage(r);
                                }
                            } else if let Some(r) = retained.get(&filter.path) {
                                stage(r);
                            }
                            if count + client.pending_count()
                                > usize::from(sessions.config.max_session_pending_messages)
                            {
                                sessions.backlog_rejections.increment();
                                codes.push(0x97);
                                continue;
                            }
                            if !sessions.pending_bytes_fit(&client, bytes, available) {
                                codes.push(0x97);
                                continue;
                            }
                            for (name, level) in changes {
                                let entry = snapshot
                                    .entry(name.clone())
                                    .or_insert_with(|| (retained[&name].msg.clone(), level));
                                entry.0.subscription_ids.extend(identifier);
                                entry.1 = level;
                            }
                            snapshot_count = count;
                            snapshot_bytes = bytes;
                        }
                        if new_filter {
                            free_slots -= 1;
                        }
                        granted.insert(
                            filter.path,
                            Subscription {
                                qos,
                                identifier,
                                preserve_retain: filter.preserve_retain,
                                no_local: filter.nolocal,
                            },
                        );
                        codes.push(qos as u8);
                    }
                }
            }
            let retained: Vec<_> = snapshot
                .into_values()
                .map(|(msg, qos)| session.borrow_mut().outgoing(&msg, qos, true))
                .collect();
            {
                let mut peer = session.borrow_mut();
                if let Some(disk) = &peer.disk {
                    let tx = disk.db.unchecked_transaction().map_err(io::Error::other)?;
                    for (filter, sub) in &granted {
                        disk.subscribe(filter, *sub)?;
                    }
                    for msg in &retained {
                        disk.enqueue(msg, Stage::Queued)?;
                    }
                    tx.commit().map_err(io::Error::other)?;
                }
                peer.topics.extend(granted);
                for msg in &retained {
                    peer.queue(msg, Stage::Queued);
                }
            }
            let mut body = sub.pkid.to_be_bytes().to_vec();
            if matches!(version, mqtt5::Version::Five { .. }) {
                body.push(0); // Property length
                body.extend(codes);
            } else {
                // MQTT 3.1.1 has one failure code for all rejected filters.
                body.extend(codes.into_iter().map(|code| code.min(0x80)));
            }
            return Ok((mqtt5::frame(0x90, &body), retained));
        }
    };
    match packet {
        Packet::Unsubscribe(unsub) if unsub.pkid != 0 && !unsub.topics.is_empty() => {
            if !unsub
                .topics
                .iter()
                .all(|filter| topic::valid_subscription(filter))
            {
                return Err(invalid("invalid unsubscribe filter"));
            }
            {
                let mut client = session.borrow_mut();
                if let Some(disk) = &client.disk {
                    let tx = disk.db.unchecked_transaction().map_err(io::Error::other)?;
                    for filter in &unsub.topics {
                        disk.unsubscribe(filter)?;
                    }
                    tx.commit().map_err(io::Error::other)?;
                }
                let mut reasons = unsub.pkid.to_be_bytes().to_vec();
                reasons.push(0);
                for filter in unsub.topics {
                    let existed = client.topics.remove(&filter).is_some();
                    if matches!(version, mqtt5::Version::Five { .. }) {
                        reasons.push(if existed { 0 } else { 0x11 });
                    }
                }
                if matches!(version, mqtt5::Version::Five { .. }) {
                    return Ok((mqtt5::frame(0xb0, &reasons), Vec::new()));
                }
            }
            UnsubAck::new(unsub.pkid).write(&mut ack).map_err(invalid)?;
        }
        Packet::Publish(msg)
            if (msg.qos == QoS::AtMostOnce && !msg.dup
                || msg.qos != QoS::AtMostOnce && msg.pkid != 0)
                && valid_topic(&msg.topic) =>
        {
            let reliable_v5 =
                matches!(version, mqtt5::Version::Five { .. }) && msg.qos != QoS::AtMostOnce;
            let response = if msg.qos == QoS::ExactlyOnce {
                0x50
            } else {
                0x40
            };
            if sessions.config.reserved_topic(&msg.topic)
                || account.is_some_and(|a| !a.may_publish(&msg.topic))
            {
                // Finish an exchange accepted before an ACL change without routing it again.
                if msg.qos == QoS::ExactlyOnce && session.borrow().received.contains(&msg.pkid) {
                    PubRec::new(msg.pkid).write(&mut ack).map_err(invalid)?;
                    return Ok((ack, Vec::new()));
                }
                sessions.publish_acl_rejections.increment();
                if reliable_v5 {
                    let [hi, lo] = msg.pkid.to_be_bytes();
                    return Ok((mqtt5::frame(response, &[hi, lo, 0x87]), Vec::new()));
                }
                if matches!(version, mqtt5::Version::Five { .. }) {
                    return Ok((mqtt5::frame(0xe0, &[0x87]), Vec::new()));
                }
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "publish denied",
                ));
            }
            let msg = Publish {
                packet: msg,
                expires_at: deadline,
                forwarded_properties,
                payload_format,
                subscription_ids: Vec::new(),
            };
            if let Err(error) = session::receive(sessions, session, &msg) {
                if reliable_v5 && error.kind() == io::ErrorKind::QuotaExceeded {
                    let [hi, lo] = msg.pkid.to_be_bytes();
                    return Ok((mqtt5::frame(response, &[hi, lo, 0x97]), Vec::new()));
                }
                return Err(error);
            }
            match msg.qos {
                QoS::AtMostOnce => return Ok((ack, Vec::new())),
                QoS::AtLeastOnce => PubAck::new(msg.pkid).write(&mut ack),
                QoS::ExactlyOnce => PubRec::new(msg.pkid).write(&mut ack),
            }
            .map_err(invalid)?;
        }
        Packet::PubRec(rec) if rec.pkid != 0 => {
            if session.borrow_mut().release(rec.pkid)? {
                PubRel::new(rec.pkid).write(&mut ack).map_err(invalid)?;
            } else if matches!(version, mqtt5::Version::Five { .. }) {
                let [hi, lo] = rec.pkid.to_be_bytes();
                ack = mqtt5::frame(0x62, &[hi, lo, 0x92]);
            }
        }
        Packet::PubRel(rel) if rel.pkid != 0 => {
            if !session.borrow_mut().finish_received(rel.pkid)?
                && matches!(version, mqtt5::Version::Five { .. })
            {
                let [hi, lo] = rel.pkid.to_be_bytes();
                return Ok((mqtt5::frame(0x70, &[hi, lo, 0x92]), Vec::new()));
            }
            PubComp::new(rel.pkid).write(&mut ack).map_err(invalid)?;
        }
        Packet::PubComp(comp) if comp.pkid != 0 => session
            .borrow_mut()
            .acknowledge(comp.pkid, QoS::ExactlyOnce)?,
        Packet::Disconnect => {
            let mut peer = session.borrow_mut();
            let publish_will = matches!(
                version,
                mqtt5::Version::Five {
                    publish_will: true,
                    ..
                }
            );
            let disk = peer.disk.clone();
            let tx = disk
                .as_ref()
                .map(|d| d.db.unchecked_transaction())
                .transpose()
                .map_err(io::Error::other)?;
            if !publish_will && peer.will.is_some() {
                if let Some(disk) = &disk {
                    disk.clear_will()?;
                }
            }
            if let mqtt5::Version::Five {
                expiry: seconds, ..
            } = version
            {
                let finite = (seconds != 0 && seconds != u32::MAX).then_some(seconds);
                if let Some(disk) = &peer.disk {
                    if seconds == 0 {
                        disk.delete()?;
                    } else if peer.expiry_interval != finite {
                        disk.expiry(finite, None)?;
                    }
                }
            }
            if let Some(tx) = tx {
                tx.commit().map_err(io::Error::other)?;
            }
            if let mqtt5::Version::Five {
                expiry: seconds, ..
            } = version
            {
                let finite = (seconds != 0 && seconds != u32::MAX).then_some(seconds);
                peer.persistent = seconds != 0;
                peer.expiry_interval = finite;
                if seconds == 0 {
                    peer.disk = None;
                }
            }
            if !publish_will {
                peer.will = None;
            }
        }
        _ => return Err(invalid("unsupported packet")),
    }
    Ok((ack, Vec::new()))
}

fn retry_accept(error: &io::Error) -> bool {
    !matches!(
        error.kind(),
        io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported | io::ErrorKind::NotConnected
    ) && error.raw_os_error() != Some(libc::EBADF)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut config_path = None;
    let mut address: Option<SocketAddr> = None;
    while let Some(arg) = args.next() {
        if arg == "--config" && config_path.is_none() {
            config_path = Some(
                args.next()
                    .ok_or_else(|| invalid("--config requires a TOML path"))?,
            );
        } else if arg == "--help" || arg == "-h" {
            println!("Usage: viamq [--config FILE] [IP:PORT]");
            return Ok(());
        } else if address.is_none() {
            address = Some(
                arg.to_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| invalid("usage: viamq [--config FILE] [IP:PORT]"))?,
            );
        } else {
            return Err(invalid("usage: viamq [--config FILE] [IP:PORT]"));
        }
    }
    if std::env::var_os("VIAMQ_AUTH_FILE").is_some() {
        return Err(invalid(
            "move accounts into [auth] in broker.toml and unset VIAMQ_AUTH_FILE",
        ));
    }
    let config_path = config_path.or_else(|| std::env::var_os("VIAMQ_CONFIG"));
    let mut config = Config::load(config_path.clone())?;
    let address = address.unwrap_or(config.listen);
    let primary = ListenerConfig {
        websocket: config.websocket,
        listen: address,
        tls: config.tls.take(),
    };
    let mut listeners = Vec::new();
    for endpoint in std::iter::once(primary).chain(config.additional_listeners.drain(..)) {
        if !endpoint.listen.ip().is_loopback() && endpoint.tls.is_none() {
            return Err(invalid("non-loopback listener requires TLS"));
        }
        let tls = endpoint
            .tls
            .as_ref()
            .map(tls::Config::acceptor)
            .transpose()?;
        let listener = TcpListener::bind(endpoint.listen).await.map_err(|err| {
            io::Error::new(err.kind(), format!("bind {}: {err}", endpoint.listen))
        })?;
        listeners.push((listener, tls, endpoint.websocket));
    }
    let tcp_rejections = Arc::new(AtomicU64::new(0));
    let slots = Arc::new(Semaphore::new(config.max_online + CONNECTION_HEADROOM));
    let stats_interval = Duration::from_secs(config.stats_interval_secs.into());
    let max_remaining_length = config.max_remaining_length;
    let experimental_mqtt5 = config.experimental_mqtt5;
    let bridge = config
        .bridge
        .take()
        .map(bridge::Config::prepare)
        .transpose()?;
    let uplink = bridge.as_ref().map(|bridge| bridge.uplink.clone());
    let worker = Worker::start(config, uplink).await?;
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut reload = signal(SignalKind::hangup())?;
        let worker = worker.clone();
        tokio::spawn(async move {
            while reload.recv().await.is_some() {
                let Some(path) = config_path.clone() else {
                    eprintln!("authentication reload skipped: broker config path is unset");
                    continue;
                };
                let loaded = tokio::task::spawn_blocking(move || {
                    Config::load(Some(path))?
                        .auth
                        .filter(|a| a.enabled)
                        .map(auth::Config::into_accounts)
                        .ok_or_else(|| invalid("authentication mode changes require restart"))
                })
                .await;
                let result = match loaded.map_err(io::Error::other).and_then(|r| r) {
                    Ok(accounts) => {
                        worker
                            .call(move |state| state.reload_accounts(accounts))
                            .await
                    }
                    Err(error) => Err(error),
                };
                match result {
                    Ok(()) => eprintln!("authentication policy reloaded"),
                    Err(error) => eprintln!("authentication reload failed: {error}"),
                }
            }
        });
    }
    if let Some(bridge) = bridge {
        tokio::spawn(bridge.run(worker.clone(), max_remaining_length));
    }
    if !stats_interval.is_zero() {
        let tcp_rejections = tcp_rejections.clone();
        let worker = worker.clone();
        tokio::spawn(async move {
            loop {
                sleep(stats_interval).await;
                let tcp = tcp_rejections.load(Ordering::Relaxed);
                match worker
                    .call(move |state| {
                        let broker = &state.sessions;
                        let line = format!("{} tcp_rejections={tcp}", broker.stats_line()?);
                        if broker.config.publish_stats {
                            if 2 + STATS_TOPIC.len() + line.len()
                                <= broker.config.max_remaining_length
                            {
                                session::route(
                                    broker,
                                    &Publish::new(STATS_TOPIC, QoS::AtMostOnce, line.as_bytes()),
                                )?;
                            } else {
                                eprintln!("stats publication exceeds max_remaining_length");
                            }
                        }
                        Ok(line)
                    })
                    .await
                {
                    Ok(line) => eprintln!("{line}"),
                    Err(error) => {
                        eprintln!("stats unavailable: {error}");
                    }
                }
            }
        });
    }
    let ids = Arc::new(AtomicU64::new(0));
    let mut accepts = tokio::task::JoinSet::new();
    for (listener, tls, websocket) in listeners {
        eprintln!("ViaMQ listening on {}", listener.local_addr()?);
        let worker = worker.clone();
        let slots = slots.clone();
        let ids = ids.clone();
        let tcp_rejections = tcp_rejections.clone();
        accepts.spawn(async move {
            loop {
                let (socket, _) = match listener.accept().await {
                    Ok(connection) => connection,
                    Err(error) if retry_accept(&error) => {
                        eprintln!("listener accept: {error}");
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(error) => break Err(error),
                };
                let id = ids.fetch_add(1, Ordering::Relaxed);
                let Ok(slot) = slots.clone().try_acquire_owned() else {
                    tcp_rejections.fetch_add(1, Ordering::Relaxed);
                    eprintln!("connection {id}: TCP connection limit");
                    continue;
                };
                let worker = worker.clone();
                let tls = tls.clone();
                tokio::spawn(async move {
                    let _slot = slot;
                    let result = async {
                        if let Some(tls) = tls {
                            let stream =
                                timeout(Duration::from_secs(10), tls.accept(socket)).await??;
                            serve_listener(
                                stream,
                                websocket,
                                id,
                                worker,
                                max_remaining_length,
                                experimental_mqtt5,
                            )
                            .await
                        } else {
                            serve_listener(
                                socket,
                                websocket,
                                id,
                                worker,
                                max_remaining_length,
                                experimental_mqtt5,
                            )
                            .await
                        }
                    }
                    .await;
                    if let Err(error) = result {
                        eprintln!("connection {id}: {error}");
                    }
                });
            }
        });
    }
    accepts
        .join_next()
        .await
        .expect("primary listener exists")
        .map_err(io::Error::other)?
}

#[cfg(test)]
mod header_tests {
    use super::*;

    #[test]
    fn listener_recovers_from_descriptor_pressure() {
        assert!(retry_accept(&io::Error::from_raw_os_error(libc::EMFILE)));
        assert!(!retry_accept(&io::Error::from_raw_os_error(libc::EBADF)));
    }

    #[test]
    fn client_headers_follow_mqtt_311_flag_table() {
        let allowed = [
            0x10, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x3a, 0x3b, 0x3c, 0x3d, 0x40, 0x50, 0x62,
            0x70, 0x82, 0xa2, 0xc0, 0xe0,
        ];
        for byte in 0..=255 {
            assert_eq!(
                valid_client_header(byte),
                allowed.contains(&byte),
                "{byte:#04x}"
            );
        }
    }

    #[tokio::test]
    async fn fixed_length_packets_are_checked_before_reading_the_body() {
        for (header, length) in [
            (0x40, 2),
            (0x50, 2),
            (0x62, 2),
            (0x70, 2),
            (0xc0, 0),
            (0xe0, 0),
        ] {
            let mut frame = vec![header, length];
            if length == 2 {
                frame.extend_from_slice(&[0, 1]);
            }
            let mut stream = frame.as_slice();
            let mut buffer = BytesMut::new();
            packet(&mut stream, &mut buffer, 64, &mut mqtt5::Version::Four)
                .await
                .unwrap();
            assert!(buffer.is_empty());

            for wrong in [1, 3, 128] {
                // The first byte arrived separately. No body is available.
                buffer.extend_from_slice(&[header]);
                let remaining = [wrong];
                let mut stream = remaining.as_slice();
                let error = packet(&mut stream, &mut buffer, 64, &mut mqtt5::Version::Four)
                    .await
                    .unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                buffer.clear();
            }
        }
    }

    #[test]
    fn subscribe_validates_every_filter_before_session_processing() {
        fn decode(last_filter: &[u8], qos: u8) -> Result<Packet, mqttbytes::Error> {
            let mut frame =
                BytesMut::from(&[0x82, (9 + last_filter.len()) as u8, 0, 1, 0, 1, b'a', 1][..]);
            frame.extend_from_slice(&(last_filter.len() as u16).to_be_bytes());
            frame.extend_from_slice(last_filter);
            frame.extend_from_slice(&[qos]);
            decode_packet(&mut frame, 128)
        }
        for qos in 0..=u8::MAX {
            assert_eq!(decode("车辆/+".as_bytes(), qos).is_ok(), qos <= 2);
        }
        for path in [b"".as_slice(), b"a/#/b", b"a+", b"a\0b"] {
            assert!(decode(path, 1).is_err());
        }
    }

    #[test]
    fn connect_validates_flags_and_exact_payload_with_empty_fields() {
        fn decode(flags: u8, credentials: &[u8]) -> Result<Packet, mqttbytes::Error> {
            let mut body = b"\0\x04MQTT\x04".to_vec();
            body.extend_from_slice(&[flags, 0, 0, 0, 1, b'a']);
            body.extend_from_slice(credentials);
            let mut frame = BytesMut::from(&[0x10, body.len() as u8][..]);
            frame.extend_from_slice(&body);
            decode_packet(&mut frame, 128)
        }
        for (flags, fields) in [(0x82, &[0, 0][..]), (0xc2, &[0, 0, 0, 0][..])] {
            let Packet::Connect(connect) = decode(flags, fields).unwrap() else {
                panic!()
            };
            assert!(connect.login.is_some());
        }
        for (flags, fields) in [(3, &[][..]), (0x42, &[0, 0]), (2, &[0]), (0x82, &[0, 1, 0])] {
            assert!(decode(flags, fields).is_err());
        }
    }

    #[tokio::test]
    async fn decoder_checks_each_buffered_packet() {
        let mut stream = &[0xc0, 0, 0xc1, 0][..];
        let mut buffer = BytesMut::new();
        assert_eq!(
            packet(&mut stream, &mut buffer, 64, &mut mqtt5::Version::Four)
                .await
                .unwrap(),
            Incoming::Packet(Packet::PingReq)
        );
        assert_eq!(
            packet(&mut stream, &mut buffer, 64, &mut mqtt5::Version::Four)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}
