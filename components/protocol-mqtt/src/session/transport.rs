//! Disconnect a fenced socket immediately, even while its last admitted
//! handler is awaiting storage. The handler may finish, but cannot reply.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::CloseDecision;

// Like tokio::io::split, only hold the lock during a synchronous poll. Both
// halves borrow this owner so the deadline can also take the underlying I/O.
pub(super) struct Transport<S>(Mutex<Inner<S>>);

struct Inner<S> {
    stream: Option<S>,
    admitted: bool,
}

impl<S> Transport<S> {
    pub(super) fn new(stream: S) -> Self {
        Self(Mutex::new(Inner {
            stream: Some(stream),
            admitted: false,
        }))
    }

    pub(super) async fn handle<T>(&self, handler: impl Future<Output = T>) -> Option<T> {
        self.0.lock().admitted = true;
        let result = handler.await;
        let mut inner = self.0.lock();
        inner.admitted = false;
        inner.stream.as_ref().map(|_| result)
    }

    pub(super) async fn serve(
        &self,
        session: impl Future<Output = CloseDecision>,
        fence: impl Future<Output = ()>,
        stop_workers: impl FnOnce(),
    ) -> (CloseDecision, Instant) {
        tokio::pin!(session);
        tokio::select! {
            biased;
            _ = fence => {
                let observed = Instant::now();
                let admitted = {
                    let mut inner = self.0.lock();
                    inner.stream.take();
                    inner.admitted
                };
                stop_workers();
                if admitted {
                    // In particular, do not drop a QoS 2 reservation halfway
                    // through routing. handle() returns None at the boundary.
                    session.await;
                }
                (CloseDecision::Trigger, observed)
            }
            decision = &mut session => (decision, Instant::now()),
        }
    }

    fn poll_io<T>(
        &self,
        poll: impl FnOnce(Pin<&mut S>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>>
    where
        S: Unpin,
    {
        match self.0.lock().stream.as_mut() {
            Some(stream) => poll(Pin::new(stream)),
            None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for &Transport<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_io(|s| s.poll_read(cx, buf))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for &Transport<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_io(|s| s.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_io(|s| s.poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_io(|s| s.poll_shutdown(cx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn fence_closes_socket_but_drains_only_the_admitted_handler() {
        let (stream, mut client) = tokio::io::duplex(8);
        let transport = Transport::new(stream);
        let (reserved, ready) = oneshot::channel();
        let (resume, blocked) = oneshot::channel();
        let mut committed = false;
        let session = async {
            let mut writer = &transport;
            let result = transport
                .handle(async {
                    reserved.send(()).unwrap();
                    blocked.await.unwrap();
                    committed = true;
                    assert!(writer.write_all(b"ack").await.is_err());
                })
                .await;
            assert!(result.is_none());
            CloseDecision::Cancel
        };
        let peer = async {
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            resume.send(()).unwrap();
        };
        let ((decision, _), ()) = tokio::join!(
            transport.serve(session, async { ready.await.unwrap() }, || {}),
            peer,
        );
        assert!(committed);
        assert_eq!(decision, CloseDecision::Trigger);
    }
}
