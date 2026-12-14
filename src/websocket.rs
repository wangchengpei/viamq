use bytes::Bytes;
use futures_util::{Sink, Stream};
use std::{
    io,
    pin::Pin,
    task::{ready, Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        handshake::server::{ErrorResponse, Request, Response},
        http::{header::SEC_WEBSOCKET_PROTOCOL, HeaderValue, StatusCode},
        protocol::WebSocketConfig,
        Message,
    },
    WebSocketStream,
};

pub struct Transport<S> {
    stream: WebSocketStream<S>,
    pending: Bytes,
}

pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    socket: S,
    limit: usize,
) -> io::Result<Transport<S>> {
    let config = WebSocketConfig::default()
        .max_frame_size(Some(limit + 5))
        .max_message_size(Some(limit + 5))
        .read_buffer_size(4096)
        .write_buffer_size(0);
    // Tungstenite requires its HTTP ErrorResponse by value in the upgrade callback.
    #[allow(clippy::result_large_err)]
    let stream = accept_hdr_async_with_config(
        socket,
        |req: &Request, mut res: Response| {
            let offered = req
                .headers()
                .get_all(SEC_WEBSOCKET_PROTOCOL)
                .iter()
                .filter_map(|v| v.to_str().ok())
                .flat_map(|v| v.split(','))
                .any(|s| s.trim() == "mqtt");
            if req.uri().path() != "/mqtt" || !offered {
                let mut err =
                    ErrorResponse::new(Some("expected /mqtt and mqtt subprotocol".into()));
                *err.status_mut() = StatusCode::BAD_REQUEST;
                return Err(err);
            }
            res.headers_mut()
                .insert(SEC_WEBSOCKET_PROTOCOL, HeaderValue::from_static("mqtt"));
            Ok(res)
        },
        Some(config),
    )
    .await
    .map_err(io::Error::other)?;
    Ok(Transport {
        stream,
        pending: Bytes::new(),
    })
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for Transport<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        while self.pending.is_empty() && buf.remaining() > 0 {
            match ready!(Pin::new(&mut self.stream).poll_next(cx))
                .transpose()
                .map_err(io::Error::other)?
            {
                Some(Message::Binary(bytes)) => self.pending = bytes,
                Some(Message::Ping(_) | Message::Pong(_)) => continue,
                Some(Message::Close(_)) | None => return Poll::Ready(Ok(())),
                _ => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "MQTT requires binary WebSocket messages",
                    )))
                }
            }
        }
        let n = self.pending.len().min(buf.remaining());
        buf.put_slice(&self.pending.split_to(n));
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Transport<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut stream = Pin::new(&mut self.stream);
        ready!(stream.as_mut().poll_ready(cx)).map_err(io::Error::other)?;
        stream
            .start_send(Message::Binary(Bytes::copy_from_slice(bytes)))
            .map_err(io::Error::other)?;
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream)
            .poll_flush(cx)
            .map_err(io::Error::other)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream)
            .poll_close(cx)
            .map_err(io::Error::other)
    }
}
