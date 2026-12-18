//! Fan-out of live progress from Redis to SSE connections.
//!
//! The BFF holds a single Redis pub/sub connection, however many browsers
//! are watching. A run's channel is subscribed when its first viewer joins
//! and unsubscribed when its last viewer leaves; in between, each message
//! is handed to every viewer through an in-memory broadcast channel.
//!
//! Messages are complete snapshots, so a viewer that falls behind simply
//! skips to the newest one, and anything lost while Redis is unreachable
//! is made good by the next snapshot (and by the SSE handler's periodic
//! resync).

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use redis::aio::{PubSubSink, PubSubStream};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::StreamExt;

/// Snapshots buffered per run for a slow viewer before it skips ahead.
const BUFFER: usize = 16;

enum Command {
    Join { channel: String, reply: oneshot::Sender<broadcast::Receiver<Bytes>> },
    Leave { channel: String },
}

/// Handle to the hub's background task. Cheap to clone.
#[derive(Clone)]
pub struct ProgressHub {
    commands: mpsc::UnboundedSender<Command>,
}

/// A viewer's place in a run's fan-out. Dropping it leaves.
pub struct Subscription {
    pub updates: broadcast::Receiver<Bytes>,
    channel: String,
    commands: mpsc::UnboundedSender<Command>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Leave { channel: std::mem::take(&mut self.channel) });
    }
}

impl ProgressHub {
    /// Starts the hub. It connects to Redis in the background and keeps
    /// reconnecting, so the BFF starts (and serves snapshots) without Redis.
    pub fn start(client: redis::Client) -> Self {
        let (commands, rx) = mpsc::unbounded_channel();
        tokio::spawn(run(client, rx));
        ProgressHub { commands }
    }

    pub async fn subscribe(&self, channel: String) -> Option<Subscription> {
        let (reply, rx) = oneshot::channel();
        self.commands.send(Command::Join { channel: channel.clone(), reply }).ok()?;
        let updates = rx.await.ok()?;
        Some(Subscription { updates, channel, commands: self.commands.clone() })
    }
}

struct Entry {
    tx: broadcast::Sender<Bytes>,
    viewers: usize,
}

/// The hub's state, kept across Redis reconnects.
#[derive(Default)]
struct Channels {
    entries: HashMap<String, Entry>,
}

impl Channels {
    /// Returns the viewer's receiver, and whether this is the channel's
    /// first viewer (so Redis needs a SUBSCRIBE).
    fn join(&mut self, channel: &str) -> (broadcast::Receiver<Bytes>, bool) {
        if let Some(e) = self.entries.get_mut(channel) {
            e.viewers += 1;
            return (e.tx.subscribe(), false);
        }
        let (tx, rx) = broadcast::channel(BUFFER);
        self.entries.insert(channel.to_owned(), Entry { tx, viewers: 1 });
        (rx, true)
    }

    /// Returns whether that was the channel's last viewer.
    fn leave(&mut self, channel: &str) -> bool {
        let Some(e) = self.entries.get_mut(channel) else { return false };
        e.viewers -= 1;
        if e.viewers == 0 {
            self.entries.remove(channel);
            return true;
        }
        false
    }

    fn deliver(&self, channel: &str, payload: Bytes) {
        if let Some(e) = self.entries.get(channel) {
            // Err only means every receiver is gone; they're leaving.
            let _ = e.tx.send(payload);
        }
    }
}

async fn run(client: redis::Client, mut commands: mpsc::UnboundedReceiver<Command>) {
    let mut channels = Channels::default();
    let mut backoff = Duration::from_millis(200);
    loop {
        // Connected: subscribe to every channel somebody is watching.
        let connected = match tokio::time::timeout(Duration::from_secs(3), client.get_async_pubsub()).await {
            Ok(Ok(pubsub)) => {
                let (mut sink, stream) = pubsub.split();
                let names: Vec<String> = channels.entries.keys().cloned().collect();
                if names.is_empty() || sink.subscribe(&names).await.is_ok() {
                    Some((sink, stream))
                } else {
                    None
                }
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "redis unavailable; live progress paused");
                None
            }
            Err(_) => {
                tracing::warn!("redis connection timed out; live progress paused");
                None
            }
        };
        match connected {
            Some((sink, stream)) => {
                backoff = Duration::from_millis(200);
                if !serve(&mut channels, &mut commands, sink, stream).await {
                    return; // the BFF is shutting down
                }
                tracing::warn!("redis connection lost; reconnecting");
            }
            None => {
                // Keep answering joins and leaves while disconnected.
                let deadline = tokio::time::sleep(backoff);
                tokio::pin!(deadline);
                loop {
                    tokio::select! {
                        () = &mut deadline => break,
                        cmd = commands.recv() => match cmd {
                            Some(cmd) => { apply(&mut channels, cmd); }
                            None => return,
                        },
                    }
                }
                backoff = (backoff * 2).min(Duration::from_secs(5));
            }
        }
    }
}

/// Applies a command to the local state; returns the Redis change it needs.
enum Change {
    Subscribe(String),
    Unsubscribe(String),
}

fn apply(channels: &mut Channels, cmd: Command) -> Option<Change> {
    match cmd {
        Command::Join { channel, reply } => {
            let (rx, first) = channels.join(&channel);
            if reply.send(rx).is_err() {
                // The viewer gave up before joining; undo. If it was the
                // first, Redis was never subscribed; if not, others remain.
                channels.leave(&channel);
                return None;
            }
            first.then_some(Change::Subscribe(channel))
        }
        Command::Leave { channel } => channels.leave(&channel).then_some(Change::Unsubscribe(channel)),
    }
}

/// Runs until the connection drops (`true`) or the hub is dropped (`false`).
async fn serve(
    channels: &mut Channels,
    commands: &mut mpsc::UnboundedReceiver<Command>,
    mut sink: PubSubSink,
    mut stream: PubSubStream,
) -> bool {
    loop {
        tokio::select! {
            cmd = commands.recv() => {
                let Some(cmd) = cmd else { return false };
                let result = match apply(channels, cmd) {
                    Some(Change::Subscribe(c)) => sink.subscribe(&c).await,
                    Some(Change::Unsubscribe(c)) => sink.unsubscribe(&c).await,
                    None => Ok(()),
                };
                if let Err(e) = result {
                    tracing::warn!(error = %e, "redis subscription change failed");
                    return true;
                }
            }
            msg = stream.next() => {
                let Some(msg) = msg else { return true };
                channels.deliver(msg.get_channel_name(), Bytes::copy_from_slice(msg.get_payload_bytes()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_join_and_last_leave_change_the_redis_subscription() {
        let mut c = Channels::default();
        let (_a, first) = c.join("run:1:progress");
        assert!(first);
        let (_b, first) = c.join("run:1:progress");
        assert!(!first, "second viewer shares the subscription");
        assert!(!c.leave("run:1:progress"));
        assert!(c.leave("run:1:progress"), "last viewer out unsubscribes");
        assert!(!c.leave("run:1:progress"), "leaving twice is harmless");
    }

    #[tokio::test]
    async fn every_viewer_gets_each_message() {
        let mut c = Channels::default();
        let (mut a, _) = c.join("ch");
        let (mut b, _) = c.join("ch");
        c.deliver("ch", Bytes::from_static(b"snapshot"));
        c.deliver("other", Bytes::from_static(b"ignored"));
        assert_eq!(a.recv().await.unwrap(), "snapshot");
        assert_eq!(b.recv().await.unwrap(), "snapshot");
        assert!(a.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_slow_viewer_skips_ahead() {
        let mut c = Channels::default();
        let (mut slow, _) = c.join("ch");
        for i in 0..(BUFFER + 5) {
            c.deliver("ch", Bytes::from(i.to_string()));
        }
        assert!(matches!(slow.recv().await, Err(broadcast::error::RecvError::Lagged(5))));
        assert_eq!(slow.recv().await.unwrap(), "5", "then continues from the oldest kept");
    }
}
