//! Where this bot is in voice, said the way a member's app says it.
//!
//! A member's sidebar draws who is in which voice channel from two things: a
//! roster read from LiveKit when the app connects, and a broadcast on
//! `voice:<server id>` each time somebody moves. A bot used to say nothing, so
//! it was drawn from the roster read alone. A member whose app connected before
//! the bot arrived did not see it come in, and one whose app read the roster
//! while the bot was there saw it stay after it left (online, so still
//! believed) until that member restarted the app. So a bot says where it is on
//! joining and on leaving, like everybody else.
//!
//! The message is the app's own (`VoiceLocations` in `rift-app`): `here`, with
//! `{v: 1, userId, channelId}`, a null channel meaning "in none", and `t` and
//! `sig`: the bot's signature over it, dated by the server's clock
//! (`WIRE.md` §9). The apps take an unsigned one only from an older SDK, and
//! will stop.

use serde_json::{Value, json};

use crate::session::BotSession;

pub(crate) const VOICE_LOCATION_EVENT: &str = "here";
pub(crate) const VOICE_LOCATION_VERSION: u32 = 1;

pub(crate) fn voice_location_topic(server_id: &str) -> String {
    format!("voice:{server_id}")
}

pub(crate) fn voice_location(user_id: &str, channel_id: Option<&str>, at: i64, sig: &str) -> Value {
    json!({
        "v": VOICE_LOCATION_VERSION,
        "userId": user_id,
        "channelId": channel_id,
        "t": at,
        "sig": sig,
    })
}

/// How far from a reader's clock a signed `here` may be (`WIRE.md` §9).
const HERE_WINDOW_MS: i64 = 120_000;

/// The voice channels one session is connected to, oldest first.
///
/// A member's app holds one channel per person, so a bot in two calls at once
/// can only be drawn in one of them. It is the newest: leaving that one moves
/// it to the one before, and only leaving the last says "in none".
#[derive(Debug, Default)]
pub(crate) struct VoicePlaces {
    channels: Vec<String>,
    last_at: i64,
}

impl VoicePlaces {
    /// Joined `channel_id`: where to say this bot is now.
    pub(crate) fn enter(&mut self, channel_id: &str) -> Option<String> {
        self.channels.push(channel_id.to_string());
        Some(channel_id.to_string())
    }

    /// The time to sign the next message with, given `now` by the server's
    /// clock: always later than the last, or a reader takes it for a replay.
    /// Unless the last is further ahead than any reader takes (`WIRE.md` §9's
    /// two minutes): dated by a clock since put right, nobody took it, and
    /// every one after it would be refused too.
    pub(crate) fn next_at(&mut self, now: i64) -> i64 {
        self.last_at = if now > self.last_at || self.last_at - now > HERE_WINDOW_MS {
            now
        } else {
            self.last_at + 1
        };
        self.last_at
    }

    /// Left `channel_id`: where to say this bot is now, or `None` for nowhere.
    pub(crate) fn leave(&mut self, channel_id: &str) -> Option<String> {
        if let Some(at) = self.channels.iter().rposition(|c| c == channel_id) {
            self.channels.remove(at);
        }
        self.channels.last().cloned()
    }
}

/// Move this bot's place with `change` and tell the server's members.
///
/// One message at a time per session, in order: the lock is held across the
/// send, so a join and a quick leave cannot arrive the wrong way round and
/// leave the bot drawn in a call it had already left.
///
/// Never fails. Losing this message is what every bot did before it existed,
/// and a member's next roster read puts it right; failing a join or a leave
/// over it would be worse.
pub(crate) async fn announce_place(
    session: &BotSession,
    change: impl FnOnce(&mut VoicePlaces) -> Option<String>,
) {
    let mut places = session.voice_places().lock().await;
    let channel_id = change(&mut places);
    let Some(user_id) = session.user_id() else {
        return;
    };
    let topic = voice_location_topic(session.server_id());
    let at = places.next_at(session.server_now_ms());
    let sig = session.identity().sign(&crate::crypto::claim_here(
        session.server_id(),
        &user_id,
        at,
        channel_id.as_deref(),
        false,
        None,
    ));
    let payload = voice_location(&user_id, channel_id.as_deref(), at, &sig);
    let mut result = session
        .broadcast(&topic, VOICE_LOCATION_EVENT, &payload)
        .await;
    // An hour into a song the session has run out. Once more, signed in again.
    if matches!(&result, Err(e) if e.is_expired_session()) {
        result = match session.login().await {
            Ok(()) => {
                session
                    .broadcast(&topic, VOICE_LOCATION_EVENT, &payload)
                    .await
            }
            Err(e) => Err(e),
        };
    }
    if let Err(e) = result {
        log::warn!("voice: could not tell members where the bot is: {e}");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::test_server::TestServer;

    #[test]
    fn the_message_is_the_apps() {
        assert_eq!(VOICE_LOCATION_EVENT, "here");
        assert_eq!(voice_location_topic("s"), "voice:s");
        assert_eq!(
            voice_location("u", Some("c"), 5, "c2ln"),
            json!({ "v": 1, "userId": "u", "channelId": "c", "t": 5, "sig": "c2ln" })
        );
        assert_eq!(
            voice_location("u", None, 6, "c2ln"),
            json!({ "v": 1, "userId": "u", "channelId": null, "t": 6, "sig": "c2ln" })
        );
    }

    #[test]
    fn a_bot_in_two_calls_is_drawn_in_the_newest_and_leaves_to_the_one_before() {
        let mut places = VoicePlaces::default();
        assert_eq!(places.enter("a").as_deref(), Some("a"));
        assert_eq!(places.enter("b").as_deref(), Some("b"));
        assert_eq!(places.leave("b").as_deref(), Some("a"));
        assert_eq!(places.leave("a"), None);
        // Leaving somewhere it never was moves nothing.
        assert_eq!(places.leave("z"), None);
    }

    #[test]
    fn two_connections_to_one_channel_leaving_one_keeps_it_there() {
        let mut places = VoicePlaces::default();
        places.enter("a");
        places.enter("a");
        assert_eq!(places.leave("a").as_deref(), Some("a"));
        assert_eq!(places.leave("a"), None);
    }

    #[tokio::test]
    async fn the_message_is_the_apps_signed() {
        let server = TestServer::start(|_| (202, Value::Null)).await;
        let session = server.session("bot-1");
        announce_place(&session, |p| p.enter("chan")).await;
        let sent = server.requests.lock().unwrap()[0].body["messages"][0]["payload"].clone();
        let at = sent["t"].as_i64().unwrap();
        assert!((at - session.server_now_ms()).abs() < 5_000);
        assert!(crate::crypto::verify_signature(
            &crate::crypto::claim_here("server-1", "bot-1", at, Some("chan"), false, None),
            sent["sig"].as_str().unwrap(),
            &session.identity().public_key,
        ));
    }

    #[test]
    fn times_only_go_up() {
        let mut places = VoicePlaces::default();
        let first = places.next_at(1_000);
        let second = places.next_at(1_000);
        let third = places.next_at(900);
        assert_eq!(first, 1_000);
        assert!(second > first);
        assert!(third > second);
    }

    #[test]
    fn a_time_far_ahead_of_the_clock_starts_again_from_now() {
        // Dated by a clock since put right: no reader took it.
        let mut places = VoicePlaces::default();
        places.next_at(1_000 + 5 * 3_600_000);
        assert_eq!(places.next_at(1_000), 1_000);
        // A little ahead still only goes up.
        let mut places = VoicePlaces::default();
        places.next_at(2_000);
        assert_eq!(places.next_at(1_000), 2_001);
    }

    #[tokio::test]
    async fn joining_then_leaving_says_both_in_order_on_the_voice_topic() {
        let server = TestServer::start(|_| (202, Value::Null)).await;
        let session = server.session("bot-1");
        announce_place(&session, |p| p.enter("chan")).await;
        announce_place(&session, |p| p.leave("chan")).await;
        let sent: Vec<Value> = server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path == "/realtime/v1/api/broadcast")
            .map(|r| r.body["messages"][0].clone())
            .collect();
        let said: Vec<(Value, Value, Value)> = sent
            .iter()
            .map(|m| (m["topic"].clone(), m["event"].clone(), m["payload"]["channelId"].clone()))
            .collect();
        assert_eq!(
            said,
            vec![
                (json!("voice:server-1"), json!("here"), json!("chan")),
                (json!("voice:server-1"), json!("here"), Value::Null),
            ]
        );
        assert!(sent[1]["payload"]["t"].as_i64() > sent[0]["payload"]["t"].as_i64());
    }

    #[tokio::test]
    async fn a_refused_message_does_not_fail_the_caller() {
        let refused = Arc::new(AtomicBool::new(false));
        let seen = refused.clone();
        let server = TestServer::start(move |_| {
            seen.store(true, Ordering::SeqCst);
            (500, json!({}))
        })
        .await;
        announce_place(&server.session("bot-1"), |p| p.enter("chan")).await;
        assert!(refused.load(Ordering::SeqCst));
    }
}
