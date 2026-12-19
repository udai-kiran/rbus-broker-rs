//! Connection tasks for one client: the reader and the writer.

use bytes::BytesMut;
use rbus_transport_api::{ClientId, CloseReason};
use rbus_wire::{
    Limits,
    frame::{FrameDecoder, Header, RawFrame},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

use crate::{
    MAX_HEADER_LEN,
    message::{Inbound, TaskExit},
    queue::QueueLimit,
};

pub(crate) fn frame_cost(frame: &RawFrame) -> usize {
    frame.header.encoded_len() + frame.payload.len()
}

pub(crate) async fn read_task<R: AsyncRead + Unpin>(
    mut reader: R,
    client: ClientId,
    inbound: mpsc::Sender<Inbound>,
    max_payload: usize,
) -> TaskExit {
    let mut decoder = FrameDecoder::with_limits(&Limits::default().with_max_payload(max_payload));
    let reason = 'read: loop {
        loop {
            if decoder.buffered() >= 6
                && !matches!(Header::peek_len(decoder.buffer_mut()), Ok(len) if len <= MAX_HEADER_LEN)
            {
                break 'read CloseReason::BadFrame;
            }
            match decoder.next_raw_frame() {
                Ok(Some(frame)) => {
                    if inbound
                        .send(Inbound::Frame { client, frame })
                        .await
                        .is_err()
                    {
                        return TaskExit::Cancelled;
                    }
                }
                Ok(None) => break,
                Err(_) => break 'read CloseReason::BadFrame,
            }
        }
        decoder.buffer_mut().reserve(8192);
        match reader.read_buf(decoder.buffer_mut()).await {
            Ok(0) if decoder.buffered() == 0 => break CloseReason::Eof,
            Ok(0) | Err(_) => break CloseReason::ReadError,
            Ok(_) => {}
        }
    };
    if inbound
        .send(Inbound::ReadEnd { client, reason })
        .await
        .is_ok()
    {
        TaskExit::Reported
    } else {
        TaskExit::Cancelled
    }
}

pub(crate) async fn write_task<W: AsyncWrite + Unpin>(
    mut writer: W,
    client: ClientId,
    mut frames: mpsc::Receiver<RawFrame>,
    queue: QueueLimit,
    inbound: mpsc::Sender<Inbound>,
    close: oneshot::Receiver<Instant>,
) -> TaskExit {
    let work = async {
        let mut header = BytesMut::new();
        while let Some(frame) = frames.recv().await {
            header.clear();
            let result = if frame
                .header
                .encode_into(frame.payload.len(), &mut header)
                .is_err()
            {
                Err(())
            } else {
                async {
                    writer.write_all(&header).await.map_err(|_| ())?;
                    writer.write_all(&frame.payload).await.map_err(|_| ())?;
                    writer.flush().await.map_err(|_| ())
                }
                .await
            };
            if result.is_err() {
                let _ = inbound.send(Inbound::WriteFailed { client }).await;
                return TaskExit::Reported;
            }
            queue.release(frame_cost(&frame));
        }
        if writer.shutdown().await.is_err() {
            let _ = inbound.send(Inbound::WriteFailed { client }).await;
            return TaskExit::Reported;
        }
        TaskExit::Cancelled
    };
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result,
        deadline = close => match deadline {
            Ok(deadline) => timeout_at(deadline, &mut work).await.unwrap_or(TaskExit::Cancelled),
            Err(_) => work.await,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rbus_wire::frame::{Flags, RawHeader};
    use std::time::Duration;
    use tokio::io::duplex;
    use tokio::runtime::Builder;

    fn run(f: impl std::future::Future<Output = ()>) {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f);
    }
    fn frame(seq: u32, topic: &str, payload: &[u8]) -> RawFrame {
        RawFrame::new(
            RawHeader::from(&Header::new(seq, Flags::NONE, topic, "")),
            Bytes::copy_from_slice(payload),
        )
    }
    fn reported(exit: TaskExit) {
        assert!(matches!(exit, TaskExit::Reported));
    }
    fn cancelled(exit: TaskExit) {
        assert!(matches!(exit, TaskExit::Cancelled));
    }
    async fn end(rx: &mut mpsc::Receiver<Inbound>, expected: CloseReason) {
        assert!(
            matches!(rx.recv().await, Some(Inbound::ReadEnd { client: ClientId(1), reason }) if reason == expected)
        );
        assert!(rx.recv().await.is_none());
    }
    #[test]
    fn reader_order_and_eof() {
        run(async {
            let (mut peer, reader) = duplex(4096);
            let (tx, mut rx) = mpsc::channel(16);
            let task = tokio::spawn(read_task(reader, ClientId(1), tx, 1024));
            let a = frame(1, "a", b"a");
            let mut b = frame(2, "b", b"");
            b.header.roundtrip = Some([1, 2, 3, 4, 5]);
            let c = frame(3, "c", b"c");
            let mut bytes = a.encode_unchecked().unwrap().to_vec();
            bytes.extend_from_slice(&b.encode_unchecked().unwrap());
            peer.write_all(&bytes).await.unwrap();
            for byte in c.encode_unchecked().unwrap() {
                peer.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
            drop(peer);
            for expected in [a, b, c] {
                assert!(
                    matches!(rx.recv().await, Some(Inbound::Frame { client: ClientId(1), frame }) if frame == expected)
                );
            }
            end(&mut rx, CloseReason::Eof).await;
            reported(task.await.unwrap());
        });
    }
    async fn read_bytes(bytes: &[u8], limit: usize, reason: CloseReason) {
        let (mut peer, reader) = duplex(4096);
        let (tx, mut rx) = mpsc::channel(4);
        let task = tokio::spawn(read_task(reader, ClientId(1), tx, limit));
        peer.write_all(bytes).await.unwrap();
        drop(peer);
        end(&mut rx, reason).await;
        reported(task.await.unwrap());
    }
    #[test]
    fn reader_rejects_bad_and_truncated_frames() {
        run(async {
            read_bytes(&[0, 0, 0, 2, 0, 32], 10, CloseReason::BadFrame).await;
            read_bytes(
                &frame(1, "", b"1234").encode_unchecked().unwrap(),
                3,
                CloseReason::BadFrame,
            )
            .await;
            read_bytes(&[0xaa, 0xaa, 0, 2, 0], 10, CloseReason::ReadError).await;
            let mut invalid = vec![0; 52];
            invalid[..6].copy_from_slice(&[0xaa, 0xaa, 0, 2, 0, 52]);
            invalid[50..].copy_from_slice(&[0xaa, 0xaa]);
            read_bytes(&invalid, 10, CloseReason::BadFrame).await;
        });
    }
    #[test]
    fn reader_header_boundaries_and_coalesced_preamble() {
        run(async {
            let mut max = frame(1, &"a".repeat(255), b"");
            max.header.reply_topic = Bytes::from(vec![b'b'; 255]);
            max.header.roundtrip = Some([0; 5]);
            assert_eq!(frame_cost(&max), 582);
            let normal = frame(2, &"x".repeat(20), b"");
            assert_eq!(frame_cost(&normal), 52);
            let (mut peer, reader) = duplex(4096);
            let (tx, mut rx) = mpsc::channel(4);
            let task = tokio::spawn(read_task(reader, ClientId(1), tx, 10));
            let mut bytes = max.encode_unchecked().unwrap().to_vec();
            bytes.extend_from_slice(&normal.encode_unchecked().unwrap());
            bytes.extend_from_slice(&[0xaa, 0xaa, 0, 2, 2, 71]);
            peer.write_all(&bytes).await.unwrap();
            for expected in [max, normal] {
                assert!(
                    matches!(rx.recv().await, Some(Inbound::Frame { frame, .. }) if frame == expected)
                );
            }
            end(&mut rx, CloseReason::BadFrame).await;
            reported(task.await.unwrap());
        });
    }
    #[test]
    fn writer_drains_and_releases_after_completion() {
        run(async {
            let (mut peer, writer) = duplex(1);
            let (tx, rx) = mpsc::channel(4);
            let (in_tx, mut in_rx) = mpsc::channel(4);
            let (_close_tx, close_rx) = oneshot::channel();
            let queue = QueueLimit::new(1, 1000);
            let a = frame(1, "", b"");
            assert!(queue.try_admit(frame_cost(&a)));
            tx.send(a.clone()).await.unwrap();
            let task = tokio::spawn(write_task(
                writer,
                ClientId(1),
                rx,
                queue.clone(),
                in_tx,
                close_rx,
            ));
            tokio::task::yield_now().await;
            assert!(!queue.try_admit(1));
            let mut data = vec![0; frame_cost(&a)];
            peer.read_exact(&mut data).await.unwrap();
            tokio::task::yield_now().await;
            assert!(queue.try_admit(1));
            queue.release(1);
            let b = frame(2, "b", b"payload");
            assert!(queue.try_admit(frame_cost(&b)));
            tx.send(b.clone()).await.unwrap();
            drop(tx);
            let mut rest = Vec::new();
            peer.read_to_end(&mut rest).await.unwrap();
            assert_eq!(data, a.encode_unchecked().unwrap());
            assert_eq!(rest, b.encode_unchecked().unwrap());
            cancelled(task.await.unwrap());
            assert!(in_rx.recv().await.is_none());
        });
    }
    #[test]
    fn writer_failure_and_deadline() {
        run(async {
            let (peer, writer) = duplex(1);
            drop(peer);
            let (tx, rx) = mpsc::channel(2);
            let (in_tx, mut in_rx) = mpsc::channel(2);
            let (close_tx, close_rx) = oneshot::channel();
            let queue = QueueLimit::new(2, 100);
            let f = frame(1, "", b"a");
            assert!(queue.try_admit(frame_cost(&f)));
            tx.send(f).await.unwrap();
            close_tx
                .send(Instant::now() + Duration::from_secs(1))
                .unwrap();
            reported(write_task(writer, ClientId(1), rx, queue, in_tx, close_rx).await);
            assert!(matches!(
                in_rx.recv().await,
                Some(Inbound::WriteFailed {
                    client: ClientId(1)
                })
            ));
            assert!(in_rx.recv().await.is_none());

            let (_peer, writer) = duplex(1);
            let (tx, rx) = mpsc::channel(2);
            let (in_tx, _in_rx) = mpsc::channel(2);
            let (close_tx, close_rx) = oneshot::channel();
            let queue = QueueLimit::new(2, 100);
            let f = frame(1, "", b"a");
            assert!(queue.try_admit(frame_cost(&f)));
            tx.send(f).await.unwrap();
            let task = tokio::spawn(write_task(writer, ClientId(1), rx, queue, in_tx, close_rx));
            tokio::task::yield_now().await;
            close_tx
                .send(Instant::now() + Duration::from_millis(20))
                .unwrap();
            cancelled(
                tokio::time::timeout(Duration::from_secs(1), task)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        });
    }
}
