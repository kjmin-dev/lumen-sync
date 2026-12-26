//! Who is in which presence room, and the fan-out of their frames.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use hyper::body::Bytes;
use lumen_sync_core::{PresenceState, SyncError, SyncFrame};
use tokio::sync::mpsc;

/// Presence frames buffered per WebSocket session before a slow session starts skipping them.
/// Presence is ephemeral, so dropping stale cursor positions is the intended behavior.
const PRESENCE_BUFFER: usize = 256;

/// A session's end of the hub: where frames for it go, already encoded.
pub(crate) type Outbox = mpsc::Sender<Bytes>;

pub(crate) fn mailbox() -> (Outbox, mpsc::Receiver<Bytes>) {
    mpsc::channel(PRESENCE_BUFFER)
}

struct Member {
    client_id: String,
    outbox: Outbox,
}

/// Members per room, by session id. Rooms exist while someone is in them.
#[derive(Default)]
pub(crate) struct PresenceHub {
    rooms: Mutex<HashMap<String, HashMap<u64, Member>>>,
}

impl PresenceHub {
    fn rooms(&self) -> MutexGuard<'_, HashMap<String, HashMap<u64, Member>>> {
        // Every update below is a single map operation, so a panic cannot leave it half done.
        self.rooms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn join(&self, session: u64, room: &str, client_id: &str, outbox: &Outbox) {
        self.rooms().entry(room.to_owned()).or_default().insert(
            session,
            Member {
                client_id: client_id.to_owned(),
                outbox: outbox.clone(),
            },
        );
    }

    /// Takes `session` out of `room`. The others are told when it was the client's last session
    /// there: after a reconnect, the old session can end long after the new one joined.
    pub(crate) fn leave(&self, session: u64, room: &str) -> Result<(), SyncError> {
        let left = {
            let mut rooms = self.rooms();
            let Some(members) = rooms.get_mut(room) else {
                return Ok(());
            };
            let left = members.remove(&session);
            let left = left.filter(|m| members.values().all(|o| o.client_id != m.client_id));
            if members.is_empty() {
                rooms.remove(room);
            }
            left
        };
        let Some(member) = left else {
            return Ok(());
        };
        self.publish(
            None,
            PresenceState {
                room: room.to_owned(),
                client_id: member.client_id,
                cursor_x: 0,
                cursor_y: 0,
                selection_id: None,
                left: true,
            },
        )
    }

    /// Sends `state` to everyone in its room except `from_session` (`None` for HTTP callers).
    pub(crate) fn publish(
        &self,
        from_session: Option<u64>,
        state: PresenceState,
    ) -> Result<(), SyncError> {
        let room = state.room.clone();
        let bytes = Bytes::from(SyncFrame::Presence { state }.encode()?);
        if let Some(members) = self.rooms().get(&room) {
            for (session, member) in members {
                if Some(*session) != from_session {
                    // Full: a slow session skips stale cursors. Closed: it is about to leave.
                    let _ = member.outbox.try_send(bytes.clone());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(client_id: &str, cursor_x: i32) -> PresenceState {
        PresenceState {
            room: "r".to_owned(),
            client_id: client_id.to_owned(),
            cursor_x,
            cursor_y: 0,
            selection_id: None,
            left: false,
        }
    }

    fn next(inbox: &mut mpsc::Receiver<Bytes>) -> Option<PresenceState> {
        let bytes = inbox.try_recv().ok()?;
        match SyncFrame::decode(&bytes).expect("frame") {
            SyncFrame::Presence { state } => Some(state),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn leaving_is_announced_once_the_clients_last_session_is_gone() {
        let hub = PresenceHub::default();
        let (watcher, mut seen) = mailbox();
        let (own, mut echoed) = mailbox();
        hub.join(1, "r", "watcher", &watcher);
        // The client reconnected before the authority noticed that its first socket was dead.
        hub.join(2, "r", "c", &own);
        hub.join(3, "r", "c", &own);
        hub.publish(Some(3), state("c", 7)).expect("publish");
        assert_eq!(next(&mut seen), Some(state("c", 7)));

        hub.leave(2, "r").expect("leave");
        assert_eq!(next(&mut seen), None);
        hub.leave(3, "r").expect("leave");
        let gone = next(&mut seen).expect("announced");
        assert!(gone.left && gone.client_id == "c");
        hub.leave(3, "r").expect("again");
        assert_eq!(next(&mut seen), None);

        hub.leave(1, "r").expect("leave");
        assert!(hub.rooms().is_empty(), "empty rooms are dropped");
        assert_eq!(
            next(&mut echoed),
            Some(state("c", 7)),
            "only the other session"
        );
        assert_eq!(next(&mut echoed), None);
    }

    #[test]
    fn a_slow_session_skips_presence_instead_of_holding_it_up() {
        let hub = PresenceHub::default();
        let (slow, mut inbox) = mailbox();
        hub.join(1, "r", "slow", &slow);
        for x in 0..1_000 {
            hub.publish(None, state("fast", x)).expect("publish");
        }
        let mut received = 0;
        while next(&mut inbox).is_some() {
            received += 1;
        }
        assert_eq!(received, PRESENCE_BUFFER);
    }
}
