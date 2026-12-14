use super::{decode_packet, ConnectReturnCode, Packet};
use bytes::BytesMut;
use mqttbytes::{v5, Error};

pub const TOPIC_ALIAS_MAXIMUM: u16 = 16;

#[derive(Debug, PartialEq)]
pub enum Incoming {
    Connect(mqttbytes::v4::Connect, bytes::Bytes),
    RefusedConnect(u8),
    Packet(Packet),
    Publish {
        message: mqttbytes::v4::Publish,
        deadline: Option<u64>,
        alias: Option<u16>,
        payload_format: Option<u8>,
        forwarded_properties: bytes::Bytes,
    },
    Subscribe(v5::Subscribe),
    RejectedPubRec(u16),
    DisconnectError(u8),
}

impl From<Packet> for Incoming {
    fn from(packet: Packet) -> Self {
        if let Packet::Connect(connect) = packet {
            Self::Connect(connect, bytes::Bytes::new())
        } else if let Packet::Subscribe(sub) = packet {
            let mut shared = v5::Subscribe::new_many(
                sub.filters
                    .into_iter()
                    .map(|filter| v5::SubscribeFilter::new(filter.path, filter.qos)),
            );
            shared.pkid = sub.pkid;
            Self::Subscribe(shared)
        } else {
            Self::Packet(packet)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Four,
    Negotiate,
    Five {
        expiry: u32,
        receive_maximum: u16,
        topic_alias_maximum: u16,
        maximum_packet_size: u32,
        will_delay: u32,
        will_expiry: Option<u32>,
        will_format: Option<u8>,
        publish_will: bool,
    },
}

pub fn frame(header: u8, body: &[u8]) -> BytesMut {
    let mut result = BytesMut::with_capacity(body.len() + 5);
    result.extend_from_slice(&[header]);
    put_length(&mut result, body.len());
    result.extend_from_slice(body);
    result
}

fn put_length(result: &mut BytesMut, mut length: usize) {
    loop {
        let digit = (length % 128) as u8;
        length /= 128;
        result.extend_from_slice(&[digit | if length == 0 { 0 } else { 128 }]);
        if length == 0 {
            break;
        }
    }
}

pub fn connack(
    code: ConnectReturnCode,
    present: bool,
    assigned: Option<&str>,
    server_keep_alive: Option<u16>,
    max_remaining_length: usize,
) -> BytesMut {
    use ConnectReturnCode::*;
    let reason = match code {
        Success => 0,
        RefusedProtocolVersion => 0x84,
        BadClientId => 0x85,
        ServiceUnavailable => 0x88,
        BadUserNamePassword => 0x86,
        NotAuthorized => 0x87,
    };
    if reason != 0 {
        return frame(0x20, &[0, reason, 0]);
    }
    // MQTT 5 defaults already advertise QoS 2, subscription identifiers and shared subscriptions.
    let mut body = vec![u8::from(present), 0, 8, 0x22];
    body.extend_from_slice(&TOPIC_ALIAS_MAXIMUM.to_be_bytes());
    body.push(0x27);
    // Maximum Packet Size includes the first byte and the encoded Remaining Length.
    body.extend_from_slice(&(packet_size(max_remaining_length) as u32).to_be_bytes());
    if let Some(seconds) = server_keep_alive {
        body[2] += 3;
        body.push(0x13);
        body.extend_from_slice(&seconds.to_be_bytes());
    }
    if let Some(id) = assigned {
        // Assigned IDs are 32 ASCII hex digits, so the property length fits in one byte.
        body[2] += 3 + id.len() as u8;
        body.push(0x12);
        body.extend_from_slice(&(id.len() as u16).to_be_bytes());
        body.extend_from_slice(id.as_bytes());
    }
    frame(0x20, &body)
}

pub fn packet_size(remaining: usize) -> usize {
    1 + varint_size(remaining) + remaining
}

pub fn varint_size(value: usize) -> usize {
    (usize::BITS - value.leading_zeros()).div_ceil(7).max(1) as usize
}

fn connect_properties(encoded: &[u8]) -> Result<(usize, u32, u16, u32, u16, bool), Error> {
    let mut alias_maximum = 0;
    let (end, mut props) = property_block(encoded)?;
    let mut seen = 0u64;
    let mut expiry = 0;
    let mut maximum = u16::MAX;
    let mut packet_limit = u32::MAX;
    while let Some(&id) = props.first() {
        if id == 0x26 {
            props = after_user_property(props)?;
            continue;
        }
        props = match props {
            [0x11, a, b, c, d, tail @ ..] => {
                expiry = u32::from_be_bytes([*a, *b, *c, *d]);
                tail
            }
            [0x17 | 0x19, 0 | 1, tail @ ..] => tail,
            [0x15, value @ ..] => after_string(value)?,
            [0x16, value @ ..] => binary_field(value)?.1,
            [0x21, a, b, tail @ ..] => {
                maximum = u16::from_be_bytes([*a, *b]);
                if maximum == 0 {
                    return Err(Error::IncorrectPacketFormat);
                }
                tail
            }
            [0x22, a, b, tail @ ..] => {
                alias_maximum = u16::from_be_bytes([*a, *b]);
                tail
            }
            [0x27, a, b, c, d, tail @ ..] => {
                packet_limit = u32::from_be_bytes([*a, *b, *c, *d]);
                if packet_limit == 0 {
                    return Err(Error::IncorrectPacketFormat);
                }
                tail
            }
            _ => return Err(Error::IncorrectPacketFormat),
        };
        let bit = 1u64 << id;
        if seen & bit != 0 {
            return Err(Error::IncorrectPacketFormat);
        }
        seen |= bit;
    }
    let has_method = seen & (1 << 0x15) != 0;
    if !has_method && seen & (1 << 0x16) != 0 {
        return Err(Error::IncorrectPacketFormat);
    }
    Ok((
        end,
        expiry,
        maximum,
        packet_limit,
        alias_maximum,
        has_method,
    ))
}

fn variable_integer(encoded: &[u8]) -> Result<(usize, usize), Error> {
    let mut len = 0;
    for (i, &byte) in encoded.iter().take(4).enumerate() {
        len |= usize::from(byte & 127) << (7 * i);
        if byte & 128 != 0 {
            continue;
        }
        if i > 0 && byte == 0 {
            return Err(Error::IncorrectPacketFormat);
        }
        return Ok((i + 1, len));
    }
    Err(Error::IncorrectPacketFormat)
}

fn property_block(encoded: &[u8]) -> Result<(usize, &[u8]), Error> {
    let (prefix, len) = variable_integer(encoded)?;
    let end = prefix + len;
    let props = encoded
        .get(prefix..end)
        .ok_or(Error::IncorrectPacketFormat)?;
    Ok((end, props))
}

#[derive(Default)]
pub struct PublishMetadata<'a> {
    pub content_type: Option<&'a str>,
    pub response_topic: Option<&'a str>,
    pub correlation_data: Option<&'a [u8]>,
}

impl<'a> PublishMetadata<'a> {
    fn read(&mut self, props: &'a [u8]) -> Result<&'a [u8], Error> {
        match props {
            [0x03, rest @ ..] if self.content_type.is_none() => {
                let (value, tail) = string_field(rest)?;
                self.content_type = Some(value);
                Ok(tail)
            }
            [0x08, rest @ ..] if self.response_topic.is_none() => {
                let (topic, tail) = string_field(rest)?;
                if !crate::valid_topic(topic) {
                    return Err(Error::IncorrectPacketFormat);
                }
                self.response_topic = Some(topic);
                Ok(tail)
            }
            [0x09, rest @ ..] if self.correlation_data.is_none() => {
                let (data, tail) = binary_field(rest)?;
                self.correlation_data = Some(data);
                Ok(tail)
            }
            _ => after_user_property(props),
        }
    }

    fn collect(&mut self, props: &'a [u8], collected: &mut BytesMut) -> Result<&'a [u8], Error> {
        let tail = self.read(props)?;
        collected.extend_from_slice(&props[..props.len() - tail.len()]);
        Ok(tail)
    }
}

pub fn read_forwarded_properties<'a>(
    mut props: &'a [u8],
    mut on_pair: impl FnMut(&str, &str),
) -> Result<PublishMetadata<'a>, Error> {
    let mut metadata = PublishMetadata::default();
    while !props.is_empty() {
        if props[0] == 0x26 {
            let (key, value, tail) = user_property(props)?;
            on_pair(key, value);
            props = tail;
        } else {
            props = metadata.read(props)?;
        }
    }
    Ok(metadata)
}

pub fn after_user_property(props: &[u8]) -> Result<&[u8], Error> {
    Ok(user_property(props)?.2)
}

fn user_property(props: &[u8]) -> Result<(&str, &str, &[u8]), Error> {
    let pair = props
        .strip_prefix(&[0x26])
        .ok_or(Error::IncorrectPacketFormat)?;
    let (key, rest) = string_field(pair)?;
    let (value, tail) = string_field(rest)?;
    Ok((key, value, tail))
}

fn after_string(props: &[u8]) -> Result<&[u8], Error> {
    Ok(string_field(props)?.1)
}

fn binary_field(props: &[u8]) -> Result<(&[u8], &[u8]), Error> {
    let [hi, lo, rest @ ..] = props else {
        return Err(Error::IncorrectPacketFormat);
    };
    let size = usize::from(u16::from_be_bytes([*hi, *lo]));
    rest.split_at_checked(size)
        .ok_or(Error::IncorrectPacketFormat)
}

fn string_field(props: &[u8]) -> Result<(&str, &[u8]), Error> {
    let (s, tail) = binary_field(props)?;
    if s.contains(&0) {
        return Err(Error::IncorrectPacketFormat);
    }
    Ok((
        std::str::from_utf8(s).map_err(|_| Error::IncorrectPacketFormat)?,
        tail,
    ))
}

fn disconnect_settings(body: &[u8], expiry: u32) -> Result<(u32, bool), u8> {
    let Some((&reason, encoded)) = body.split_first() else {
        return Ok((expiry, false));
    };
    if !matches!(reason, 0 | 4 | 0x80..=0x83 | 0x90 | 0x93..=0x99) {
        return Err(0x82);
    }
    let mut new_expiry = None;
    if !encoded.is_empty() {
        let (end, mut props) = property_block(encoded).map_err(|_| 0x81)?;
        if end != encoded.len() {
            return Err(0x81);
        }
        let mut has_reason = false;
        while let Some((&id, value)) = props.split_first() {
            props = match id {
                0x11 if new_expiry.is_none() => {
                    let (bytes, tail) = value.split_first_chunk::<4>().ok_or(0x81)?;
                    let seconds = u32::from_be_bytes(*bytes);
                    if expiry == 0 && seconds != 0 {
                        return Err(0x82);
                    }
                    new_expiry = Some(seconds);
                    tail
                }
                0x1f if !has_reason => {
                    has_reason = true;
                    after_string(value).map_err(|_| 0x81)?
                }
                0x26 => after_user_property(props).map_err(|_| 0x81)?,
                _ => return Err(0x82),
            };
        }
    }
    Ok((new_expiry.unwrap_or(expiry), reason != 0))
}

fn subscription_properties_length(encoded: &[u8], subscribe: bool) -> Result<usize, Error> {
    let (end, mut props) = property_block(encoded)?;
    let mut has_identifier = false;
    while !props.is_empty() {
        if let Some(value) = props.strip_prefix(&[0x0b]) {
            let (width, id) = variable_integer(value)?;
            if !subscribe || has_identifier || id == 0 {
                return Err(Error::IncorrectPacketFormat);
            }
            has_identifier = true;
            props = &value[width..];
            continue;
        }
        props = after_user_property(props)?;
    }
    Ok(end)
}

impl Version {
    pub fn allows_size(self, size: usize) -> bool {
        !matches!(self, Self::Five { maximum_packet_size, .. } if size > maximum_packet_size as usize)
    }

    pub fn decode(&mut self, buffer: &mut BytesMut, limit: usize) -> Result<Incoming, Error> {
        if *self == Self::Four {
            return decode_packet(buffer, limit).map(Incoming::from);
        }
        let header = mqttbytes::check(buffer.iter(), limit)?;
        let end = header.frame_length();
        let start = 2 + buffer[1..end].iter().position(|b| b & 128 == 0).unwrap();
        let kind = buffer[0];
        let body = &buffer[start..end];
        let handshake = *self == Self::Negotiate;
        if handshake && !(kind == 0x10 && body.starts_with(b"\0\x04MQTT\x05")) {
            *self = Self::Four;
            return decode_packet(buffer, limit).map(Incoming::from);
        }
        if end != packet_size(body.len()) {
            return Err(Error::IncorrectPacketFormat);
        }

        let properties_at = match kind {
            0x10 if handshake => 10,
            0x10 => {
                let _ = buffer.split_to(end);
                return Ok(Incoming::DisconnectError(0x82));
            }
            0x82 if !handshake => {
                let properties_len = subscription_properties_length(
                    body.get(2..).ok_or(Error::IncorrectPacketFormat)?,
                    true,
                )?;
                let frame = buffer.split_to(end).freeze();
                let sub = v5::Subscribe::read(header, frame.clone())
                    .map_err(|_| Error::IncorrectPacketFormat)?;
                let mut offset = start + 2 + properties_len;
                for filter in &sub.filters {
                    offset += 2 + filter.path.len();
                    if frame[offset] & 0xc0 != 0 || !crate::topic::valid_subscription(&filter.path)
                    {
                        return Err(Error::IncorrectPacketFormat);
                    }
                    if filter.nolocal && filter.path.starts_with("$share/") {
                        return Ok(Incoming::DisconnectError(0x82));
                    }
                    offset += 1;
                }
                return Ok(Incoming::Subscribe(sub));
            }
            0xa2 => 2,
            0x30..=0x3f if kind & 6 <= 4 && body.len() >= 2 => {
                2 + usize::from(u16::from_be_bytes([body[0], body[1]]))
                    + if kind & 6 == 0 { 0 } else { 2 }
            }
            0xe0 if !handshake => {
                let Self::Five {
                    expiry,
                    publish_will,
                    ..
                } = self
                else {
                    return Err(Error::IncorrectPacketFormat);
                };
                let settings = disconnect_settings(body, *expiry);
                let _ = buffer.split_to(end);
                let (seconds, will) = match settings {
                    Ok(settings) => settings,
                    Err(reason) => return Ok(Incoming::DisconnectError(reason)),
                };
                *expiry = seconds;
                *publish_will = will;
                return Ok(Incoming::Packet(Packet::Disconnect));
            }
            0x40 | 0x50 | 0x62 | 0x70 if !handshake => {
                let [hi, lo, rest @ ..] = body else {
                    return Err(Error::IncorrectPacketFormat);
                };
                let id = u16::from_be_bytes([*hi, *lo]);
                let reason = rest.first().copied().unwrap_or(0);
                let valid = if matches!(kind, 0x40 | 0x50) {
                    matches!(
                        reason,
                        0 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
                    )
                } else {
                    matches!(reason, 0 | 0x92)
                };
                if id == 0 || !valid {
                    return Err(Error::IncorrectPacketFormat);
                }
                if let [_, encoded @ ..] = rest {
                    if !encoded.is_empty() {
                        let (end, mut props) = property_block(encoded)?;
                        if end != encoded.len() {
                            return Err(Error::IncorrectPacketFormat);
                        }
                        let mut has_reason = false;
                        while !props.is_empty() {
                            if let Some(value) = props.strip_prefix(&[0x1f]) {
                                if has_reason {
                                    return Err(Error::IncorrectPacketFormat);
                                }
                                has_reason = true;
                                props = after_string(value)?;
                            } else {
                                props = after_user_property(props)?;
                            }
                        }
                    }
                }
                let _ = buffer.split_to(end);
                use mqttbytes::v4;
                return Ok(match kind {
                    0x40 => Packet::PubAck(v4::PubAck::new(id)).into(),
                    0x50 if reason >= 0x80 => Incoming::RejectedPubRec(id),
                    0x50 => Packet::PubRec(v4::PubRec::new(id)).into(),
                    0x62 => Packet::PubRel(v4::PubRel::new(id)).into(),
                    _ => Packet::PubComp(v4::PubComp::new(id)).into(),
                });
            }
            0xc0 => return decode_packet(buffer, limit).map(Incoming::from),
            _ => return Err(Error::IncorrectPacketFormat),
        };
        let mut common = body.to_vec();
        let properties = body
            .get(properties_at..)
            .ok_or(Error::IncorrectPacketFormat)?;
        let mut deadline = None;
        let mut alias = None;
        let mut payload_format = None;
        let mut forwarded_properties = BytesMut::new();
        let mut metadata = PublishMetadata::default();
        let (length, expiry, receive_maximum, maximum_packet_size, topic_alias_maximum, has_method) =
            match properties {
                props if handshake => connect_properties(props)?,
                props if kind == 0xa2 => (
                    subscription_properties_length(props, false)?,
                    0,
                    u16::MAX,
                    u32::MAX,
                    0,
                    false,
                ),
                props if kind >> 4 == 3 => {
                    let (length, mut rest) = property_block(props)?;
                    while !rest.is_empty() {
                        rest = match rest {
                            [0x03 | 0x08 | 0x09 | 0x26, ..] => {
                                metadata.collect(rest, &mut forwarded_properties)?
                            }
                            [0x01, value @ 0..=1, tail @ ..] if payload_format.is_none() => {
                                payload_format = Some(*value);
                                tail
                            }
                            [0x02, a, b, c, d, tail @ ..] if deadline.is_none() => {
                                let seconds = u32::from_be_bytes([*a, *b, *c, *d]);
                                deadline = Some(
                                    crate::session::now_ms()
                                        .map_err(|_| Error::IncorrectPacketFormat)?
                                        + u64::from(seconds) * 1000,
                                );
                                tail
                            }
                            [0x23, hi, lo, tail @ ..] if alias.is_none() => {
                                alias = Some(u16::from_be_bytes([*hi, *lo]));
                                tail
                            }
                            _ => return Err(Error::IncorrectPacketFormat),
                        };
                    }
                    (length, 0, u16::MAX, u32::MAX, 0, false)
                }
                _ => return Err(Error::IncorrectPacketFormat),
            };
        let mut will_delay = None;
        let mut will_expiry = None;
        common.drain(properties_at..properties_at + length);
        let mut password_only = false;
        if handshake {
            common[6] = 4;
            if common[7] & 4 != 0 {
                // Will Properties follow the length-prefixed Client Identifier.
                let [hi, lo, ..] = common.get(10..).unwrap_or_default() else {
                    return Err(Error::IncorrectPacketFormat);
                };
                let offset = 12 + usize::from(u16::from_be_bytes([*hi, *lo]));
                let (length, mut props) =
                    property_block(common.get(offset..).ok_or(Error::IncorrectPacketFormat)?)?;
                while !props.is_empty() {
                    props = match props {
                        [0x03 | 0x08 | 0x09 | 0x26, ..] => {
                            metadata.collect(props, &mut forwarded_properties)?
                        }
                        [0x01, value @ 0..=1, tail @ ..] if payload_format.is_none() => {
                            payload_format = Some(*value);
                            tail
                        }
                        [id @ (0x18 | 0x02), a, b, c, d, tail @ ..] => {
                            let slot = if *id == 0x18 {
                                &mut will_delay
                            } else {
                                &mut will_expiry
                            };
                            if slot.replace(u32::from_be_bytes([*a, *b, *c, *d])).is_some() {
                                return Err(Error::IncorrectPacketFormat);
                            }
                            tail
                        }
                        _ => return Err(Error::IncorrectPacketFormat),
                    };
                }
                common.drain(offset..offset + length);
            }
            password_only = common[7] & 0xc0 == 0x40;
            if password_only {
                // MQTT 5 permits a binary password without a username; the v4 decoder does not.
                let mut credentials = after_string(&common[10..])?;
                if common[7] & 4 != 0 {
                    credentials = binary_field(after_string(credentials)?)?.1;
                }
                if !binary_field(credentials)?.1.is_empty() {
                    return Err(Error::IncorrectPacketFormat);
                }
                common.truncate(common.len() - credentials.len());
                common[7] &= !0x40;
            }
        }
        let packet = decode_packet(&mut frame(kind, &common), limit)
            .map_err(|_| Error::IncorrectPacketFormat)?;
        let _ = buffer.split_to(end);
        if handshake {
            *self = Self::Five {
                expiry,
                receive_maximum,
                topic_alias_maximum,
                maximum_packet_size,
                will_delay: will_delay.unwrap_or(0),
                will_expiry,
                will_format: payload_format,
                publish_will: false,
            };
        }
        if let Packet::Connect(connect) = packet {
            if has_method {
                return Ok(Incoming::RefusedConnect(0x8c));
            }
            if password_only {
                return Ok(Incoming::RefusedConnect(0x87));
            }
            return Ok(Incoming::Connect(connect, forwarded_properties.freeze()));
        }
        if let Packet::Publish(message) = packet {
            return Ok(Incoming::Publish {
                message,
                deadline,
                alias,
                payload_format,
                forwarded_properties: forwarded_properties.freeze(),
            });
        }
        Ok(packet.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remaining_length_uses_minimum_width_on_connect_and_publish() {
        let body = b"\0\x04MQTT\x05\x02\0\0\0\0\x01a";
        let mut connect = frame(0x10, body);
        let mut padded = BytesMut::from(&[0x10, body.len() as u8 | 0x80, 0][..]);
        padded.extend_from_slice(body);
        let mut version = Version::Negotiate;
        assert!(matches!(
            version.decode(&mut padded, 1024),
            Err(Error::IncorrectPacketFormat)
        ));
        assert!(matches!(
            version.decode(&mut connect, 1024),
            Ok(Incoming::Connect(..))
        ));

        for size in [127, 128] {
            let mut body = vec![0; size];
            body[..4].copy_from_slice(b"\0\x01a\0");
            let mut packet = frame(0x30, &body);
            let mut header = packet.split_to(1 + varint_size(size));
            let mut padded = header.clone();
            padded[header.len() - 1] |= 0x80;
            padded.extend_from_slice(&[0]);
            padded.extend_from_slice(&packet);
            assert!(matches!(
                version.decode(&mut padded, 1024),
                Err(Error::IncorrectPacketFormat)
            ));
            header.extend_from_slice(&packet);
            assert!(matches!(
                version.decode(&mut header, 1024),
                Ok(Incoming::Publish { .. })
            ));
        }
    }

    #[test]
    fn content_type_accepts_empty_and_rejects_duplicate_or_malformed_strings() {
        let props = read_forwarded_properties(&[3, 0, 0], |_, _| {}).unwrap();
        assert_eq!(props.content_type, Some(""));
        for invalid in [
            &[3, 0, 0, 3, 0, 0][..],
            &[3, 0, 1],
            &[3, 0, 1, 0xff],
            &[3, 0, 1, 0],
        ] {
            assert!(read_forwarded_properties(invalid, |_, _| {}).is_err());
        }
    }

    #[test]
    fn request_properties_reject_invalid_topics_lengths_and_duplicates() {
        for invalid in [
            &[8, 0, 0][..],
            &[8, 0, 1, b'+'],
            &[8, 0, 1, 0xff],
            &[8, 0, 1, b'x', 8, 0, 1, b'y'],
            &[9, 0, 2, 0],
            &[9, 0, 0, 9, 0, 0],
        ] {
            assert!(read_forwarded_properties(invalid, |_, _| {}).is_err());
        }
    }

    #[test]
    fn subscription_user_properties_respect_utf8_and_declared_boundaries() {
        let mut encoded = vec![0x80, 1, 0x26, 0, 123];
        encoded.extend_from_slice(&[b'k'; 123]);
        encoded.extend_from_slice(&[0, 0, 0xff]); // Empty value followed by payload.
        assert_eq!(
            subscription_properties_length(&encoded, false).unwrap(),
            130
        );
        for malformed in [
            &[5, 0x26, 0, 0, 0][..],
            &[5, 0x26, 0, 0, 0, 1, b'x'],
            &[6, 0x26, 0, 1, 0xff, 0, 0],
            &[6, 0x26, 0, 0, 0, 1, 0],
            &[0x80, 0],
            &[2, 0x0b, 1],
        ] {
            assert!(
                subscription_properties_length(malformed, false).is_err(),
                "{malformed:?}"
            );
        }
    }

    #[test]
    fn subscribe_identifier_must_be_single_nonzero_and_canonically_encoded() {
        for props in [
            &[2, 0x0b, 1][..],
            &[5, 0x0b, 255, 255, 255, 127],
            &[7, 0x0b, 1, 0x26, 0, 0, 0, 0],
        ] {
            assert_eq!(
                subscription_properties_length(props, true).unwrap(),
                props.len()
            );
            assert!(subscription_properties_length(props, false).is_err());
        }
        for props in [
            &[2, 0x0b, 0][..],
            &[4, 0x0b, 1, 0x0b, 2],
            &[3, 0x0b, 129, 0],
            &[2, 0x0b, 128, 1],
        ] {
            assert!(subscription_properties_length(props, true).is_err());
        }
    }

    #[test]
    fn connect_user_properties_can_repeat_between_negotiated_settings() {
        let mut props = vec![0x21, 0, 3, 0x26, 0, 1, b'k', 0, 128];
        props.extend_from_slice(&[b'x'; 128]);
        props.extend_from_slice(&[0x11, 0, 0, 0, 60, 0x26, 0, 1, b'k', 0, 0]);
        props.extend_from_slice(&[0x27, 0, 0, 1, 0]);
        let mut encoded = BytesMut::new();
        put_length(&mut encoded, props.len());
        encoded.extend_from_slice(&props);
        assert_eq!(
            connect_properties(&encoded).unwrap(),
            (encoded.len(), 60, 3, 256, 0, false)
        );
        for bad in [
            &[5, 0x26, 0, 0, 0, 1, b'x'][..],
            &[6, 0x26, 0, 1, 0xff, 0, 0],
            &[6, 0x26, 0, 0, 0, 1, 0],
            &[9, 0x17, 0, 0x26, 0, 0, 0, 0, 0x17, 1],
        ] {
            assert!(connect_properties(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn connect_accepts_client_preferences_alongside_session_expiry() {
        for props in [
            &[12, 0x22, 0xff, 0xff, 0x17, 0, 0x11, 0, 0, 0, 60, 0x19, 1][..],
            &[12, 0x19, 0, 0x11, 0, 0, 0, 60, 0x17, 1, 0x22, 0, 0],
        ] {
            let mut body = b"\0\x04MQTT\x05\x02\0\0".to_vec();
            body.extend_from_slice(props);
            body.extend_from_slice(b"\0\x01a");
            let mut version = Version::Negotiate;
            assert!(matches!(
                version.decode(&mut frame(0x10, &body), 128),
                Ok(Incoming::Connect(_, _))
            ));
            assert!(matches!(version, Version::Five { expiry: 60, .. }));
        }
        for bad in [
            &[4, 0x17, 0, 0x17, 1][..],
            &[2, 0x19, 2],
            &[2, 0x17, 2],
            &[2, 0x22, 0, 1],
            &[3, 0x22, 0],
            &[3, 0x21, 0, 0],
            &[6, 0x21, 0, 1, 0x21, 0, 2],
            &[5, 0x27, 0, 0, 0, 0],
            &[10, 0x27, 0, 0, 0, 1, 0x27, 0, 0, 0, 1],
            &[1, 0xff],
            &[0x80, 0],
        ] {
            assert!(connect_properties(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn subscribe_keeps_per_filter_retain_handling_and_validates_all_option_bits() {
        for option in 0..=u8::MAX {
            let body = [0, 7, 0, 0, 1, b'a', 0x10, 0, 1, b'b', option];
            let mut version = Version::Five {
                expiry: 0,
                receive_maximum: u16::MAX,
                topic_alias_maximum: 0,
                maximum_packet_size: u32::MAX,
                will_delay: 0,
                will_expiry: None,
                will_format: None,
                publish_will: false,
            };
            let result = version.decode(&mut frame(0x82, &body), 128);
            let supported = option & 0xc0 == 0 && option & 3 != 3 && option >> 4 <= 2;
            assert_eq!(result.is_ok(), supported, "options {option:#04x}");
            if let Ok(Incoming::Subscribe(sub)) = result {
                assert_eq!(sub.pkid, 7);
                assert_eq!(sub.filters[1].nolocal, option & 4 != 0);
                assert_eq!(sub.filters[1].preserve_retain, option & 8 != 0);
                assert_eq!(
                    sub.filters[0].retain_forward_rule,
                    v5::RetainForwardRule::OnNewSubscribe
                );
                assert_eq!(
                    sub.filters[1].retain_forward_rule,
                    [
                        v5::RetainForwardRule::OnEverySubscribe,
                        v5::RetainForwardRule::OnNewSubscribe,
                        v5::RetainForwardRule::Never
                    ][usize::from(option >> 4)]
                );
            }
        }
    }

    #[test]
    fn puback_checks_reason_and_exact_property_boundaries() {
        let mut version = Version::Five {
            expiry: 0,
            receive_maximum: u16::MAX,
            topic_alias_maximum: 0,
            maximum_packet_size: u32::MAX,
            will_delay: 0,
            will_expiry: None,
            will_format: None,
            publish_will: false,
        };
        for (body, valid) in [
            (&[0, 7][..], true),
            (&[0, 7, 0], true),
            (&[0, 7, 0x97, 0], true),
            (&[0, 7, 0x80, 6, 0x26, 0, 1, b'k', 0, 0], true),
            (&[0, 7, 0, 6, 0x1f, 0, 0, 0x1f, 0, 0], false),
            (&[0, 7, 0, 3, 0x1f, 0, 1, b'x'], false),
            (&[0, 7, 0, 4, 0x1f, 0, 1, 0], false),
            (&[0, 7, 0, 0, 9], false),
            (&[0, 7, 0, 0x80, 0], false),
            (&[0, 7, 0xff], false),
            (&[0, 0], false),
        ] {
            assert_eq!(
                version.decode(&mut frame(0x40, body), 512).is_ok(),
                valid,
                "{body:?}"
            );
        }
        let mut body = vec![0, 7, 0, 0x80, 1, 0x1f, 0, 125];
        body.extend_from_slice(&[b'x'; 125]);
        assert!(version.decode(&mut frame(0x40, &body), 512).is_ok());
    }

    #[test]
    fn will_properties_are_checked_before_the_topic_and_binary_payload() {
        for (properties, valid) in [
            (&[0][..], true),
            (&[5, 0x18, 0, 0, 0, 0][..], true),
            (&[5, 0x18, 0, 0, 0, 1][..], true),
            (&[10, 2, 0, 0, 0, 1, 0x18, 0, 0, 0, 2][..], true),
            (&[10, 0x18, 0, 0, 0, 2, 2, 0, 0, 0, 1][..], true),
            (&[10, 2, 0, 0, 0, 1, 2, 0, 0, 0, 1][..], false),
            (&[4, 2, 0, 0, 1][..], false),
            (&[2, 1, 1][..], true),
            (&[2, 1, 2][..], false),
            (&[4, 1, 0, 1, 1][..], false),
            (&[5, 0x26, 0, 0, 0, 0][..], true),
            (&[6, 0x26, 0, 0, 0, 1, 0xff][..], false),
            (&[5, 0x26, 0, 0, 0, 1][..], false),
        ] {
            let mut body = b"\0\x04MQTT\x05\x2e\0\0\0\0\x03car".to_vec();
            body.extend_from_slice(properties);
            body.extend_from_slice(b"\0\x01w\0\x02\0\xff");
            let result = Version::Negotiate.decode(&mut frame(0x10, &body), 128);
            if valid {
                let Incoming::Connect(connect, _) = result.unwrap() else {
                    panic!()
                };
                let will = connect.last_will.unwrap();
                assert_eq!(will.topic, "w");
                assert_eq!(will.message.as_ref(), &[0, 255]);
                assert!(will.retain);
                assert_eq!(will.qos, mqttbytes::QoS::AtLeastOnce);
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[test]
    fn unsupported_properties_and_options_do_not_reach_sessions() {
        for (kind, body) in [
            (0x82, &[0, 1, 0, 0, 1, b'a', 64][..]),
            (0x32, &[0, 1, b'a', 0, 1, 2, 1, 2]),
            (0x32, &[0, 1, b'a', 0, 1, 4, 1, 0, 1, 1]),
            (0xa2, &[0, 1, 1, 0]),
            (0x30, &[0, 12, b'a']),
        ] {
            assert!((Version::Five {
                expiry: 0,
                receive_maximum: u16::MAX,
                topic_alias_maximum: 0,
                maximum_packet_size: u32::MAX,
                will_delay: 0,
                will_expiry: None,
                will_format: None,
                publish_will: false
            })
            .decode(&mut frame(kind, body), 128)
            .is_err());
        }
        let mut version = Version::Negotiate;
        let mut with_expiry = frame(0x10, b"\0\x04MQTT\x05\x02\0\0\x05\x11\0\0\0\x10\0\x01a");
        assert!(version.decode(&mut with_expiry, 128).is_ok());
        assert!(matches!(version, Version::Five { expiry: 16, .. }));
    }
}
