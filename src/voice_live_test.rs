//! A bot's sound, played into a real room and heard by a real listener.
//!
//! Ignored by default: it needs a LiveKit server. Run it with the server's
//! credentials in the environment:
//!
//! ```text
//! LIVEKIT_URL=ws://localhost:7880 LIVEKIT_API_KEY=… LIVEKIT_API_SECRET=… \
//!   cargo test --features voice live_ -- --ignored --nocapture
//! ```
//!
//! What it proves: the bot's two channels reach a listener as two, through
//! the call's encryption, in the slot members read a bot's key from. A tone
//! fed into only the left ear has to come out of only the left ear. Without
//! our fork of LiveKit (`Cargo.toml`) it comes out of both.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use livekit::e2ee::key_provider::{KeyProvider, KeyProviderOptions};
use livekit::e2ee::{E2eeOptions, EncryptionType};
use livekit::prelude::*;
use livekit::webrtc::audio_stream::native::NativeAudioStream;
use livekit_api::access_token::{AccessToken, VideoGrants};
use tokio::time::timeout;

use crate::voice::{BOT_KEY_INDEX, CHANNELS, Quality, SAMPLE_RATE, connect};

/// Each ear has the tone alone for this long, in turn.
const SIDE_MS: usize = 1_000;
const PLAY_MS: usize = 8_000;
const LISTEN: Duration = Duration::from_secs(6);
/// The quiet ear must sit this far under the loud one: 20 dB. A mono stream
/// puts the same level in both.
const SEPARATION: f64 = 10.0;

struct Server {
    url: String,
    key: String,
    secret: String,
}

impl Server {
    fn from_env() -> Self {
        let var = |name: &str| {
            std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set; see the module doc"))
        };
        Self {
            url: var("LIVEKIT_URL"),
            key: var("LIVEKIT_API_KEY"),
            secret: var("LIVEKIT_API_SECRET"),
        }
    }

    /// A bot's token publishes and does not subscribe, as `get_channel_token`
    /// mints one for a bot with no listening grant.
    fn token(&self, room: &str, identity: &str, subscribe: bool) -> String {
        AccessToken::with_api_key(&self.key, &self.secret)
            .with_identity(identity)
            .with_name(identity)
            .with_grants(VideoGrants {
                room_join: true,
                room: room.to_string(),
                can_publish: Some(true),
                can_subscribe: Some(subscribe),
                ..Default::default()
            })
            .to_jwt()
            .expect("token")
    }
}

fn media_key() -> Vec<u8> {
    (100..132).collect()
}

/// Interleaved 16-bit stereo: a 1 kHz tone in the left ear for a second, then
/// in the right, and so on.
fn tones() -> Vec<u8> {
    let rate = SAMPLE_RATE as usize;
    let mut out = Vec::with_capacity(rate * PLAY_MS / 1000 * 4);
    for i in 0..rate * PLAY_MS / 1000 {
        let left = (i * 1000 / rate / SIDE_MS).is_multiple_of(2);
        let v = ((i as f64 / rate as f64 * 1_000.0 * std::f64::consts::TAU).sin() * 8_000.0) as i16;
        let (l, r) = if left { (v, 0) } else { (0, v) };
        out.extend(l.to_le_bytes());
        out.extend(r.to_le_bytes());
    }
    out
}

fn levels(data: &[i16]) -> (f64, f64) {
    let (mut l, mut r) = (0.0, 0.0);
    for &[left, right] in data.as_chunks::<2>().0 {
        l += (left as f64).powi(2);
        r += (right as f64).powi(2);
    }
    let n = (data.len() / 2).max(1) as f64;
    ((l / n).sqrt(), (r / n).sqrt())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a LiveKit server"]
async fn live_a_bot_plays_into_a_call_in_stereo() {
    let server = Server::from_env();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let room = format!("rift-bot-test-{now}");

    let bot = connect(
        "channel",
        &server.url,
        &server.token(&room, "bot", false),
        &media_key(),
    )
    .await
    .expect("the bot joins");
    assert!(!bot.can_hear(), "a bot's token here does not subscribe");

    // A listener holding the bot's key in slot 0, where members read it.
    let key_provider = KeyProvider::with_shared_key(KeyProviderOptions::default(), media_key());
    key_provider.set_shared_key(media_key(), BOT_KEY_INDEX);
    let mut options = RoomOptions::default();
    options.encryption = Some(E2eeOptions {
        encryption_type: EncryptionType::Gcm,
        key_provider,
    });
    let (listener, mut events) =
        Room::connect(&server.url, &server.token(&room, "listener", true), options)
            .await
            .expect("the listener joins");

    let pcm = tones();
    let bot = std::sync::Arc::new(bot);
    let player = bot.clone();
    let playing = tokio::spawn(async move { player.play(pcm.as_slice(), Quality::Music).await });

    let track = timeout(Duration::from_secs(20), async {
        loop {
            if let RoomEvent::TrackSubscribed {
                track: RemoteTrack::Audio(track),
                ..
            } = events.recv().await.expect("room events")
            {
                break track;
            }
        }
    })
    .await
    .expect("the listener gets the sound");

    let mut stream = NativeAudioStream::new(track.rtc_track(), SAMPLE_RATE as i32, CHANNELS as i32);
    let (mut left_only, mut right_only, mut loud) = (0, 0, 0);
    let _ = timeout(LISTEN, async {
        while let Some(frame) = stream.next().await {
            let (l, r) = levels(&frame.data);
            if l.max(r) < 500.0 {
                continue;
            }
            loud += 1;
            if l > r * SEPARATION {
                left_only += 1;
            } else if r > l * SEPARATION {
                right_only += 1;
            }
        }
    })
    .await;
    let fmtp = bot.opus_fmtp().await;
    println!(
        "sent with {fmtp:?}; {loud} loud frames, {left_only} left only, {right_only} right only"
    );

    bot.stop();
    playing
        .await
        .unwrap()
        .expect("play ends cleanly when stopped");
    bot.leave().await.ok();
    listener.close().await.ok();

    assert!(loud > 100, "the listener heard {loud} frames of the tone");
    assert!(
        left_only > loud / 4 && right_only > loud / 4,
        "each ear should have the tone alone a good part of the time: \
         {left_only} left only, {right_only} right only, of {loud}"
    );
}

/// A bot allowed to hear holds the channel key, and has to read a member's
/// frames from the slot the member encrypts in, `version % 16`: version 3
/// here. It held it in slot 0 alone, subscribed to everyone and decrypted no
/// one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a LiveKit server"]
async fn live_a_listening_bot_hears_a_member() {
    use livekit::options::TrackPublishOptions;
    use livekit::webrtc::audio_frame::AudioFrame;
    use livekit::webrtc::audio_source::native::NativeAudioSource;
    use livekit::webrtc::audio_source::{AudioSourceOptions, RtcAudioSource};

    const VERSION: i64 = 3;
    let server = Server::from_env();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let room = format!("rift-bot-listen-{now}");
    let channel_key = media_key();

    let bot = connect(
        "channel",
        &server.url,
        &server.token(&room, "bot", true),
        &channel_key,
    )
    .await
    .expect("the bot joins");
    assert!(bot.can_hear());
    bot.hold_for_test(&channel_key, VERSION, true);

    // A member: the channel key in the version's slot, its frames stamped
    // with it, as `livekit_e2ee.dart` does.
    let index = (VERSION % 16) as i32;
    let key_provider =
        KeyProvider::with_shared_key(KeyProviderOptions::default(), channel_key.clone());
    key_provider.set_shared_key(channel_key.clone(), index);
    let mut options = RoomOptions::default();
    options.encryption = Some(E2eeOptions {
        encryption_type: EncryptionType::Gcm,
        key_provider,
    });
    let (member, _events) =
        Room::connect(&server.url, &server.token(&room, "member", true), options)
            .await
            .expect("the member joins");
    let source = NativeAudioSource::new(AudioSourceOptions::default(), SAMPLE_RATE, CHANNELS, 100);
    let track = LocalAudioTrack::create_audio_track("mic", RtcAudioSource::Native(source.clone()));
    member
        .local_participant()
        .publish_track(LocalTrack::Audio(track), TrackPublishOptions::default())
        .await
        .expect("the member publishes");
    for (_, cryptor) in member.e2ee_manager().frame_cryptors() {
        cryptor.set_key_index(index);
    }
    let pcm = tones();
    let talking = tokio::spawn(async move {
        let samples: Vec<i16> = pcm
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&b| i16::from_le_bytes(b))
            .collect();
        for frame in samples.chunks(crate::voice::FRAME_SAMPLES * CHANNELS as usize) {
            let frame = AudioFrame {
                data: frame.into(),
                sample_rate: SAMPLE_RATE,
                num_channels: CHANNELS,
                samples_per_channel: (frame.len() / CHANNELS as usize) as u32,
            };
            let _ = source.capture_frame(&frame).await;
        }
    });

    let heard = timeout(Duration::from_secs(20), async {
        loop {
            for participant in bot.room().remote_participants().values() {
                for publication in participant.track_publications().values() {
                    if let Some(RemoteTrack::Audio(track)) = publication.track() {
                        return track;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the bot subscribes to the member");
    let mut stream = NativeAudioStream::new(heard.rtc_track(), SAMPLE_RATE as i32, CHANNELS as i32);
    let mut loud = 0;
    let _ = timeout(LISTEN, async {
        while let Some(frame) = stream.next().await {
            let (l, r) = levels(&frame.data);
            if l.max(r) >= 500.0 {
                loud += 1;
            }
        }
    })
    .await;
    println!("the listening bot heard {loud} loud frames");
    talking.abort();
    bot.leave().await.ok();
    member.close().await.ok();
    assert!(
        loud > 100,
        "the bot heard {loud} frames of the member's tone"
    );
}

/// `stop()` then `play()` at once, the obvious skip: the old play must end
/// and the new one play out, never both together and never the new one cut
/// short by the old one's end.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a LiveKit server"]
async fn live_stop_then_play_is_a_skip() {
    let server = Server::from_env();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let room = format!("rift-bot-skip-{now}");
    let bot = std::sync::Arc::new(
        connect(
            "channel",
            &server.url,
            &server.token(&room, "bot", false),
            &media_key(),
        )
        .await
        .expect("the bot joins"),
    );
    // A source that never ends and never sends: a stalled ffmpeg.
    let (_held, stalled) = tokio::io::duplex(64);
    let first = {
        let bot = bot.clone();
        tokio::spawn(async move { bot.play(stalled, Quality::Music).await })
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(bot.playing());
    bot.stop();
    let second = {
        let bot = bot.clone();
        let pcm = tones();
        tokio::spawn(async move { bot.play(std::io::Cursor::new(pcm), Quality::Music).await })
    };
    timeout(Duration::from_secs(3), first)
        .await
        .expect("a stopped play on a stalled source ends")
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(bot.playing(), "the new song is still playing");
    let publications = bot.room().local_participant().track_publications().len();
    assert_eq!(publications, 1, "one track, the new song's");
    bot.stop();
    timeout(Duration::from_secs(3), second)
        .await
        .expect("the new play ends when stopped")
        .unwrap()
        .unwrap();
    bot.leave().await.ok();
}
