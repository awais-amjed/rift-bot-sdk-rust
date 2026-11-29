//! A running bot: hear what it is addressed, answer it.
//!
//! **It only ever sees what it was addressed.** That is not this module being
//! careful: `messages_select` will not return anything else, so a bug here
//! cannot widen it, and neither can a bug in a bot.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::channel::{ChannelMessage, ChannelReader};
use crate::crypto::{b64, random_bytes, signed_payload};
use crate::dm::{DirectMessage, DirectMessages};
use crate::error::{BotError, Result};
use crate::image::image_info;
use crate::panel::Block;
use crate::realtime::{Heard, RealtimeListener, RealtimeOptions};
use crate::senders::SenderKeys;
use crate::session::BotSession;
use crate::suggest::{
    SUGGEST_EVENT, SUGGESTIONS_EVENT, SuggestRequest, Suggestion, parse_suggest_request,
    suggestions_payload,
};

/// One command, or one press, as the bot receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotMessage {
    pub id: i64,
    pub channel_id: String,
    pub sender_id: String,
    /// The whole line typed, slash included. The SDK does not split arguments,
    /// because only the bot knows what its arguments mean.
    pub text: String,
    /// Set when this is a press on a panel: the button's own action id.
    pub action_id: Option<String>,
    /// The chosen option's value, for a menu. `None` for a button.
    pub action_value: Option<String>,
    /// The panel that was pressed, for editing it back.
    pub panel_id: Option<i64>,
}

impl BotMessage {
    /// Whether somebody pressed something rather than typed something.
    pub fn is_action(&self) -> bool {
        self.action_id.is_some()
    }

    /// The verb, lower-cased and without the slash: `/Play a song` → `play`.
    pub fn command(&self) -> String {
        let body = self.text.trim();
        let Some(rest) = body.strip_prefix('/') else {
            return String::new();
        };
        rest.split(char::is_whitespace)
            .next()
            .unwrap_or("")
            .to_lowercase()
    }

    /// Everything after the verb, trimmed. Empty for a bare command.
    pub fn args(&self) -> &str {
        let body = self.text.trim();
        body.find(char::is_whitespace)
            .map_or("", |at| body[at..].trim())
    }
}

/// Who a panel shows to, and whether it is the bot's current one.
#[derive(Debug, Clone, Default)]
pub struct PanelOptions {
    /// A member's user id: only they see the panel. Check a press on it came
    /// from them all the same: nothing stops another member naming a panel id
    /// they cannot see.
    pub only_for: Option<String>,
    /// This is the bot's current panel, a player while it plays. Rift draws it
    /// in the bar above the channel's message box rather than in the history,
    /// while the bot is connected, so it does not scroll away. Redraw with
    /// [`Bot::edit_panel_live`] to keep it there. WIRE.md §5.
    pub live: bool,
    /// The voice channel a live panel plays to. It is then the call's: everyone
    /// who can see that channel may read and press it, even from outside the
    /// channel it was posted in, and Rift shows it to the people in the call
    /// in every channel they read. Check a press came from somebody in the
    /// call all the same. Ignored without `live`; a server from before it
    /// ignores it too. Redraw with [`Bot::edit_panel_in_call`]. WIRE.md §5.
    pub call: Option<String>,
}

/// A panel row's `blocks` column: `live` only when it is, and `call` only on a
/// live one.
fn panel_blocks(blocks: &[Block], live: bool, call: Option<&str>) -> Value {
    match (live, call) {
        (true, Some(call)) => json!({ "v": 1, "live": true, "call": call, "blocks": blocks }),
        (true, None) => json!({ "v": 1, "live": true, "blocks": blocks }),
        (false, _) => json!({ "v": 1, "blocks": blocks }),
    }
}

/// What a handler may return: nothing, or a result whose error is reported
/// through [`Bot::on_error`], so `?` works inside one.
pub trait HandlerOutput: Send {
    fn into_error(self) -> Option<BotError>;
}

impl HandlerOutput for () {
    fn into_error(self) -> Option<BotError> {
        None
    }
}

impl<E: std::fmt::Display + Send + 'static> HandlerOutput for std::result::Result<(), E> {
    /// A [`BotError`] arrives as it was, its status and code with it.
    fn into_error(self) -> Option<BotError> {
        self.err().map(|e| {
            let any: &dyn std::any::Any = &e;
            any.downcast_ref::<BotError>()
                .cloned()
                .unwrap_or_else(|| BotError::new(e.to_string()))
        })
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Handler<T> = Arc<dyn Fn(T) -> BoxFuture<Option<BotError>> + Send + Sync>;
type SuggestHandler = Arc<dyn Fn(SuggestRequest) -> BoxFuture<Vec<Suggestion>> + Send + Sync>;
type ErrorHandler = Arc<dyn Fn(BotError) + Send + Sync>;

/// A handler runs in a task of its own, so one that panics is reported like
/// one that failed. Run inside the SDK's own tasks, a panic ended the poller,
/// and from then on nothing was read but what Realtime rang.
fn boxed<T, F, Fut>(handler: F) -> Handler<T>
where
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future + Send + 'static,
    Fut::Output: HandlerOutput + 'static,
{
    Arc::new(move |value| {
        let fut = handler(value);
        Box::pin(async move {
            match tokio::spawn(fut).await {
                Ok(output) => output.into_error(),
                Err(e) => Some(BotError::new(format!(
                    "a handler panicked: {}",
                    panic_text(e)
                ))),
            }
        })
    })
}

fn panic_text(error: tokio::task::JoinError) -> String {
    if !error.is_panic() {
        return error.to_string();
    }
    let panic = error.into_panic();
    panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "(no message)".into())
}

/// How far behind its cursor a command or DM read looks again. Ids are taken
/// when a row is inserted and seen when it commits, so 101 can be read before
/// 100 commits; a cursor at 101 skipped 100 for good. Smaller than [`PAGE`],
/// so the stretch looked at again can never fill a read: at most one row an
/// id.
const OVERLAP: i64 = 100;

/// The most command rows one read asks for.
const PAGE: usize = 500;

/// A cursor that looks back [`OVERLAP`] ids and remembers what it handed on
/// there, so nothing is delivered twice. Never behind where it started:
/// what was there before `listen` is a backlog, not news.
#[derive(Default)]
struct Cursor {
    start: i64,
    after: i64,
    delivered: BTreeSet<i64>,
}

impl Cursor {
    fn starting_at(after: i64) -> Self {
        Self {
            start: after,
            after,
            delivered: BTreeSet::new(),
        }
    }

    /// Where the next read starts.
    fn floor(&self) -> i64 {
        (self.after - OVERLAP).max(self.start)
    }

    /// Move on past rows a read looked at and left out: they never open, and
    /// a cursor held behind them by what opened stood still for good.
    fn read_to(&mut self, id: i64) {
        self.after = self.after.max(id);
    }

    /// Whether `id` is new: false for one delivered already, or one from
    /// before the cursor started.
    fn take(&mut self, id: i64) -> bool {
        if id <= self.floor() || !self.delivered.insert(id) {
            return false;
        }
        self.after = self.after.max(id);
        let floor = self.floor();
        self.delivered = self.delivered.split_off(&(floor + 1));
        true
    }
}

/// At most this many askers' suggestions are worked out at once. Who asks is
/// the asking client's claim, and one member naming a fresh asker each time
/// started a lookup for every one.
const MAX_SUGGESTING: usize = 8;

struct Watch {
    reader: ChannelReader,
    last_seen: i64,
    handler: Handler<ChannelMessage>,
    edits: Edits,
}

/// The edit each message was last handed on at, so a ring for something
/// else about it (a reaction, a pin) does not hand it on again. Forgets
/// everything past a thousand; the worst that costs is one edit handed on
/// twice.
#[derive(Default)]
struct Edits(HashMap<i64, String>);

impl Edits {
    /// Whether `edited_at` is news for message `id`.
    fn is_new(&mut self, id: i64, edited_at: &str) -> bool {
        if self.0.get(&id).is_some_and(|seen| seen == edited_at) {
            return false;
        }
        if self.0.len() >= 1000 {
            self.0.clear();
        }
        self.0.insert(id, edited_at.to_string());
        true
    }
}

/// Edits rung since the last pass: channel messages by channel, and DMs.
#[derive(Default)]
struct Rung {
    messages: Vec<(String, i64)>,
    dms: Vec<i64>,
}

/// Cursors, one per source, advanced by what was delivered. Behind one async
/// lock, which is also what keeps two drains from running at once: a slow
/// handler would otherwise let two passes read the same rows before either
/// advanced, and a button pressed once would count twice.
#[derive(Default)]
struct Cursors {
    commands: Cursor,
    dms: Cursor,
    dm_edits: Edits,
    watched: Vec<Watch>,
}

#[derive(Default)]
struct Running {
    tasks: Vec<JoinHandle<()>>,
    realtime: Option<RealtimeListener>,
    presence: Option<RealtimeListener>,
    /// Set while a drain is queued from a broadcast, so a burst of them costs
    /// one pass rather than one each.
    queued: bool,
}

struct Inner {
    session: BotSession,
    dms: DirectMessages,
    poll: Duration,
    use_realtime: bool,
    cursors: tokio::sync::Mutex<Cursors>,
    /// Set by a pass that found another running, for that one to run again
    /// before it lets go: a row committed after its read would otherwise
    /// wait for the next poll, half a minute.
    again: AtomicBool,
    /// Channels [`Bot::watch_channel`] added, taken up at the start of the
    /// next pass. Not the cursors' lock, which a pass holds across its
    /// handlers: a handler adding a watch waited on itself.
    new_watches: Mutex<Vec<Watch>>,
    /// Edits the database rang, for the next pass to read.
    rung: Mutex<Rung>,
    senders: SenderKeys,
    running: Mutex<Running>,
    on_message: Mutex<Option<Handler<BotMessage>>>,
    on_dm: Mutex<Option<Handler<DirectMessage>>>,
    on_suggest: Mutex<Option<SuggestHandler>>,
    on_error: Mutex<Option<ErrorHandler>>,
    /// Per asker: whether a suggestion is being worked out, and the newest
    /// request that came in meanwhile. Only the last is worth answering.
    suggesting: Mutex<HashMap<String, Option<SuggestRequest>>>,
    /// The channels a member just sealed this bot a media key in (088), for
    /// the calls it is in to take up; see [`crate::voice`].
    voice_keys: tokio::sync::broadcast::Sender<String>,
    stopped: watch::Sender<bool>,
}

/// A running bot. Cheap to clone; clones are the same bot, which is how a
/// handler gets hold of it to answer.
#[derive(Clone)]
pub struct Bot {
    inner: Arc<Inner>,
}

/// How often the backstop poll runs with Realtime on. Not how messages
/// normally arrive, which is why it is half a minute.
pub const DEFAULT_POLL: Duration = Duration::from_secs(30);

/// What the database rings on the bot's own topic when a member seals it a
/// media key (self-host 088): `{channel_id, key_version}`, never the key.
pub(crate) const VOICE_KEY_EVENT: &str = "voice_key";

/// What the database rings when a channel message is edited or deleted:
/// `{message_id, channel_id}`.
const MESSAGE_CHANGED_EVENT: &str = "message_changed";

/// The same for a DM: `{message_id}`.
const DM_CHANGED_EVENT: &str = "dm_changed";

#[derive(Deserialize)]
struct CommandRow {
    id: i64,
    channel_id: String,
    sender_id: String,
    ciphertext: Option<String>,
    nonce: Option<String>,
    key_version: Option<i64>,
    signature: Option<String>,
    action_id: Option<String>,
    action_value: Option<String>,
    reply_to: Option<i64>,
}

#[derive(Deserialize)]
struct IdRow {
    id: i64,
}

impl Bot {
    /// A bot that hears the server over Realtime, with a slow poll behind it.
    pub fn new(session: BotSession) -> Self {
        Self::with_options(session, DEFAULT_POLL, true)
    }

    /// `poll` is the backstop, not the delivery, while `realtime` is on: the
    /// poll catches what a dropped frame lost. With `realtime` off the poll is
    /// all there is, and a short one is what you want.
    pub fn with_options(session: BotSession, poll: Duration, realtime: bool) -> Self {
        let (stopped, _) = watch::channel(false);
        Self {
            inner: Arc::new(Inner {
                dms: DirectMessages::new(session.clone()),
                senders: SenderKeys::new(session.clone()),
                session,
                poll,
                use_realtime: realtime,
                cursors: tokio::sync::Mutex::new(Cursors::default()),
                again: AtomicBool::new(false),
                new_watches: Mutex::new(Vec::new()),
                rung: Mutex::new(Rung::default()),
                running: Mutex::new(Running::default()),
                on_message: Mutex::new(None),
                on_dm: Mutex::new(None),
                on_suggest: Mutex::new(None),
                on_error: Mutex::new(None),
                suggesting: Mutex::new(HashMap::new()),
                voice_keys: tokio::sync::broadcast::channel(16).0,
                stopped,
            }),
        }
    }

    pub fn session(&self) -> &BotSession {
        &self.inner.session
    }

    /// Direct messages, the one thing a bot both opens and seals.
    pub fn dms(&self) -> &DirectMessages {
        &self.inner.dms
    }

    /// Answer direct messages too. Best before [`listen`](Self::listen);
    /// added after, it hears what arrives from then on.
    ///
    /// A DM to a bot is private from the *server* as well as from every member
    /// (BOTS.md §3): sealed to the two of you and nothing else can read it.
    pub fn on_direct_message<F, Fut>(&self, handler: F)
    where
        F: Fn(DirectMessage) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: HandlerOutput,
    {
        *self.inner.on_dm.lock().unwrap() = Some(boxed(handler));
    }

    /// Offer suggestions while somebody types one of this bot's commands, for
    /// a command the manifest marks `"suggest": true`. Return up to ten; picking
    /// one sends `/<command> <value>`, which then arrives like anything typed.
    ///
    /// **Look things up; do nothing.** Who asked is the asking client's claim
    /// (WIRE.md §7), so a handler that queued a song would do it for anybody
    /// who said they were somebody. Needs Realtime. Call before `listen`.
    pub fn on_suggest<F, Fut>(&self, handler: F)
    where
        F: Fn(SuggestRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Vec<Suggestion>> + Send + 'static,
    {
        *self.inner.on_suggest.lock().unwrap() =
            Some(Arc::new(move |request| Box::pin(handler(request))));
    }

    /// Hear about a pass that failed on its merits, or a handler's error. Not
    /// an expired session, which is recovered silently. Without a handler they
    /// go to the `log` crate at `warn`.
    pub fn on_error(&self, handler: impl Fn(BotError) + Send + Sync + 'static) {
        *self.inner.on_error.lock().unwrap() = Some(Arc::new(handler));
    }

    fn report(&self, error: BotError) {
        let handler = self.inner.on_error.lock().unwrap().clone();
        match handler {
            Some(handler) => handler(error),
            None => log::warn!("[rift] {error}"),
        }
    }

    /// Read a channel this bot has been **granted** (BOTS.md §6), the one
    /// place a bot sees what it was not addressed. Call before `listen`.
    ///
    /// Returns the grant's `from_key_version`, or `None` when this bot was
    /// never granted this channel, which is worth checking: an ungranted bot
    /// polls forever and receives nothing, and that looks like a quiet channel.
    /// Reading starts from now. Safe from inside a handler (a `/watch`
    /// command): the watch is taken up by the next pass.
    pub async fn watch_channel<F, Fut>(&self, channel_id: &str, handler: F) -> Result<Option<i64>>
    where
        F: Fn(ChannelMessage) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: HandlerOutput,
    {
        if self.inner.session.user_id().is_none() {
            self.inner.session.login().await?;
        }
        let reader = ChannelReader::new(self.inner.session.clone(), channel_id);
        let Some(granted_from) = reader.granted_from().await? else {
            return Ok(None);
        };
        let last_seen = reader.newest_id().await?;
        self.inner.new_watches.lock().unwrap().push(Watch {
            reader,
            last_seen,
            handler: boxed(handler),
            edits: Edits::default(),
        });
        Ok(Some(granted_from))
    }

    /// Start answering: `handler` is called once per command or press, in id
    /// order. Returns once listening; [`wait`](Self::wait) for the end.
    ///
    /// Starts from *now*: a bot restarting does not replay a backlog of
    /// commands people gave up on minutes ago. What arrives over Realtime is
    /// ids, so every read still goes through the same queries and policies.
    ///
    /// Everything that can fail is done before anything starts, so an error
    /// here leaves nothing running. A second `listen` is refused.
    pub async fn listen<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(BotMessage) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: HandlerOutput + 'static,
    {
        if !self.inner.running.lock().unwrap().tasks.is_empty() {
            return Err(BotError::new("this bot is already listening"));
        }
        let session = &self.inner.session;
        session.login().await?;
        // So members can seal this bot things: today, its media key for an
        // encrypted call.
        session.publish_chat_key().await?;
        let newest_command = self.newest_command_id().await?;
        // Read whether or not a DM handler is set yet, so one added later
        // starts from here rather than from every DM the bot ever had.
        let newest_dm = self.inner.dms.newest_id().await?;
        let presence = if self.inner.use_realtime {
            Some(self.presence_entry().await?)
        } else {
            None
        };
        {
            let mut cursors = self.inner.cursors.lock().await;
            cursors.commands = Cursor::starting_at(newest_command);
            cursors.dms = Cursor::starting_at(newest_dm);
        }
        *self.inner.on_message.lock().unwrap() = Some(boxed(handler));

        let bot = self.clone();
        let poll = self.inner.poll;
        let poller = tokio::spawn(async move {
            let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + poll, poll);
            loop {
                interval.tick().await;
                bot.drain().await;
            }
        });
        self.inner.running.lock().unwrap().tasks.push(poller);

        // Sign in again before the session runs out, so the sockets' topics
        // never close under it. Waits again from whatever token is newest, a
        // 401's renewal included; a failed one is tried again shortly, and the
        // poll's 401 still backs it up.
        let bot = self.clone();
        let renewer = tokio::spawn(async move {
            loop {
                let token = bot.inner.session.token().unwrap_or_default();
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0.0, |d| d.as_secs_f64());
                tokio::time::sleep(crate::session::renew_delay(&token, now)).await;
                if let Err(error) = bot.renew_session().await {
                    bot.report(error);
                }
            }
        });
        self.inner.running.lock().unwrap().tasks.push(renewer);

        if let Some(presence) = presence {
            self.start_realtime();
            self.start_presence(presence);
        }
        Ok(())
    }

    /// Resolves once [`stop`](Self::stop) is called. What a bot's `main`
    /// awaits after `listen`.
    pub async fn wait(&self) {
        let mut stopped = self.inner.stopped.subscribe();
        let _ = stopped.wait_for(|s| *s).await;
    }

    /// Sign in again after the session expired, and hand the new token to the
    /// realtime sockets.
    ///
    /// [`listen`](Self::listen) does this itself five minutes before the
    /// session runs out, and the poll on a 401. Call it when one of *your*
    /// calls gets one, [`BotError::is_expired_session`] (the machine slept
    /// through the renewal), and retry the call. `session().login()` alone would leave the sockets on the old
    /// token, and the server closes a topic whose token runs out.
    pub async fn renew_session(&self) -> Result<()> {
        self.inner.session.login().await?;
        let token = self.inner.session.token().unwrap_or_default();
        let running = self.inner.running.lock().unwrap();
        for listener in running.realtime.iter().chain(running.presence.iter()) {
            listener.set_token(&token);
        }
        Ok(())
    }

    pub fn stop(&self) {
        let mut running = self.inner.running.lock().unwrap();
        for task in running.tasks.drain(..) {
            task.abort();
        }
        running.realtime = None;
        running.presence = None;
        self.inner.stopped.send_replace(true);
    }

    /// Whether the bot is hearing the server rather than asking it.
    pub fn listening(&self) -> bool {
        self.inner
            .running
            .lock()
            .unwrap()
            .realtime
            .as_ref()
            .is_some_and(RealtimeListener::connected)
    }

    fn start_realtime(&self) {
        let Some(user_id) = self.inner.session.user_id() else {
            return;
        };
        let (listener, mut heard) =
            RealtimeListener::start(self.realtime_options(format!("user:{user_id}"), None));
        let bot = self.clone();
        let task = tokio::spawn(async move {
            while let Some(heard) = heard.recv().await {
                match heard {
                    // A request for suggestions carries what it asks and reads
                    // nothing. Every other event means "something you can read
                    // changed", and one drain answers all of them.
                    Heard::Event(event) if event.event == SUGGEST_EVENT => {
                        bot.suggest(&event.payload)
                    }
                    // A new media key: news for a call, not for the messages,
                    // so no drain. Nobody listening is a bot in no call.
                    Heard::Event(event) if event.event == VOICE_KEY_EVENT => {
                        if let Some(channel) = event.payload["channel_id"].as_str() {
                            let _ = bot.inner.voice_keys.send(channel.to_owned());
                        }
                    }
                    // An edit: read that one row again in the next pass.
                    Heard::Event(event) if event.event == MESSAGE_CHANGED_EVENT => {
                        let p = &event.payload;
                        if let (Some(channel), Some(id)) =
                            (p["channel_id"].as_str(), p["message_id"].as_i64())
                        {
                            let mut rung = bot.inner.rung.lock().unwrap();
                            rung.messages.push((channel.to_owned(), id));
                        }
                        bot.soon();
                    }
                    Heard::Event(event) if event.event == DM_CHANGED_EVENT => {
                        if let Some(id) = event.payload["message_id"].as_i64() {
                            bot.inner.rung.lock().unwrap().dms.push(id);
                        }
                        bot.soon();
                    }
                    Heard::Event(_) => bot.soon(),
                    Heard::Error(error) => bot.report(error),
                }
            }
        });
        let mut running = self.inner.running.lock().unwrap();
        running.realtime = Some(listener);
        running.tasks.push(task);
    }

    /// What this bot announces on the server's presence topic: the entry a
    /// member's app reads `userId` and `displayName` from.
    async fn presence_entry(&self) -> Result<Value> {
        #[derive(Deserialize)]
        struct NameRow {
            display_name: Option<String>,
        }
        let user_id = self.inner.session.require_user_id()?;
        let rows: Vec<NameRow> = self
            .inner
            .session
            .select(&format!("users?select=display_name&id=eq.{user_id}"))
            .await?;
        let display_name = rows
            .into_iter()
            .next()
            .and_then(|r| r.display_name)
            .unwrap_or_default();
        Ok(json!({ "userId": user_id, "displayName": display_name }))
    }

    /// Be online: announce `presence` on the server's presence topic.
    fn start_presence(&self, presence: Value) {
        let topic = format!("presence:{}", self.inner.session.server_id());
        let (listener, mut heard) =
            RealtimeListener::start(self.realtime_options(topic, Some(presence)));
        let bot = self.clone();
        let task = tokio::spawn(async move {
            while let Some(heard) = heard.recv().await {
                if let Heard::Error(error) = heard {
                    bot.report(error);
                }
            }
        });
        let mut running = self.inner.running.lock().unwrap();
        running.presence = Some(listener);
        running.tasks.push(task);
    }

    fn realtime_options(&self, topic: String, presence: Option<Value>) -> RealtimeOptions {
        let session = &self.inner.session;
        RealtimeOptions {
            url: session.url().to_string(),
            anon_key: session.anon_key(),
            token: session.token().unwrap_or_default(),
            topic,
            presence,
        }
    }

    /// Coalesce a burst of announcements (a message, its reaction, an edit)
    /// into one pass, a moment from now.
    fn soon(&self) {
        {
            let mut running = self.inner.running.lock().unwrap();
            if running.queued {
                return;
            }
            running.queued = true;
        }
        let bot = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            bot.inner.running.lock().unwrap().queued = false;
            bot.drain().await;
        });
    }

    fn suggest(&self, payload: &Value) {
        let Some(request) = parse_suggest_request(payload) else {
            return;
        };
        if self.inner.on_suggest.lock().unwrap().is_none() {
            return;
        }
        {
            let mut suggesting = self.inner.suggesting.lock().unwrap();
            if let Some(waiting) = suggesting.get_mut(&request.from) {
                *waiting = Some(request);
                return;
            }
            if suggesting.len() >= MAX_SUGGESTING {
                return; // The next keystroke asks again.
            }
            suggesting.insert(request.from.clone(), None);
        }
        let bot = self.clone();
        tokio::spawn(async move { bot.answer(request).await });
    }

    async fn answer(&self, mut request: SuggestRequest) {
        loop {
            let handler = self.inner.on_suggest.lock().unwrap().clone();
            if let Some(handler) = handler {
                // In a task of its own: a panic in it left this asker's entry
                // behind, and they were never answered again.
                let items = match tokio::spawn(handler(request.clone())).await {
                    Ok(items) => items,
                    Err(e) => {
                        self.report(BotError::new(format!(
                            "a suggestion handler panicked: {}",
                            panic_text(e)
                        )));
                        Vec::new()
                    }
                };
                let bot_id = self.inner.session.user_id().unwrap_or_default();
                let payload = suggestions_payload(&request, &bot_id, &items);
                let topic = format!("user:{}", request.from);
                if let Err(error) = self
                    .inner
                    .session
                    .broadcast(&topic, SUGGESTIONS_EVENT, &payload)
                    .await
                {
                    self.report(BotError::new(format!(
                        "suggestions for /{}: {error}",
                        request.command
                    )));
                }
            }
            let mut suggesting = self.inner.suggesting.lock().unwrap();
            match suggesting.get_mut(&request.from).and_then(Option::take) {
                Some(next) => request = next,
                None => {
                    suggesting.remove(&request.from);
                    return;
                }
            }
        }
    }

    /// One pass over everything this bot can hear.
    ///
    /// One at a time: a pass that finds another running asks that one to go
    /// round again before it lets go, rather than reading the same rows
    /// beside it. Skipped outright, a command that committed after the
    /// running pass had read waited for the next poll, half a minute, however
    /// soon its ring came.
    async fn drain(&self) {
        let mut renewed = false;
        loop {
            let mut cursors = match self.inner.cursors.try_lock() {
                Ok(cursors) => cursors,
                Err(_) => {
                    self.inner.again.store(true, Ordering::SeqCst);
                    // Asked again, in case the running pass let go between
                    // the two: then nobody would have seen the flag.
                    match self.inner.cursors.try_lock() {
                        Ok(cursors) => cursors,
                        Err(_) => return,
                    }
                }
            };
            self.inner.again.store(false, Ordering::SeqCst);
            let errors = self.drain_with(&mut cursors).await;
            drop(cursors);
            // A session expires an hour after it is minted, and the only
            // recovery needs no state: sign again with the key the seed
            // derives, and go round once more for what the refusal held up.
            // An expired session and nothing else: a 403 is the database
            // refusing on the merits, and an error with no status is this
            // SDK's own. Sending those round the login path is how a bot that
            // could not do what it was asked looked exactly like a bot nobody
            // had asked.
            let mut expired = false;
            for error in errors {
                if error.is_expired_session() {
                    expired = true;
                } else {
                    self.report(error);
                }
            }
            if expired && !renewed {
                renewed = true;
                match self.renew_session().await {
                    Ok(()) => continue,
                    Err(error) => self.report(error),
                }
            }
            if !self.inner.again.load(Ordering::SeqCst) {
                return;
            }
        }
    }

    /// Every source, each on its own: one that fails is reported, and the
    /// others are still read.
    async fn drain_with(&self, cursors: &mut Cursors) -> Vec<BotError> {
        let mut errors = Vec::new();
        loop {
            match self.drain_commands(&mut cursors.commands).await {
                Ok(true) => continue,
                Ok(false) => break,
                Err(e) => {
                    errors.push(e);
                    break;
                }
            }
        }

        // The same pass, not a second timer: one cursor per source, but one
        // drain, so a slow handler cannot let them overlap.
        let dm_handler = self.inner.on_dm.lock().unwrap().clone();
        if let Some(handler) = dm_handler {
            loop {
                let page = match self.inner.dms.read_since(cursors.dms.floor()).await {
                    Ok(page) => page,
                    Err(e) => {
                        errors.push(e);
                        break;
                    }
                };
                for dm in page.messages {
                    if !cursors.dms.take(dm.id) {
                        continue;
                    }
                    if let Some(error) = handler(dm).await {
                        self.report(error);
                    }
                }
                cursors.dms.read_to(page.read_to);
                if !page.more {
                    break;
                }
            }
        }

        cursors
            .watched
            .append(&mut self.inner.new_watches.lock().unwrap());
        for watch in &mut cursors.watched {
            // Advanced by what was settled, not by the newest row: a read
            // stops at a message whose key has not been sealed yet, and
            // jumping past it would drop that stretch of conversation for
            // good.
            loop {
                let page = match watch.reader.read_since(watch.last_seen).await {
                    Ok(page) => page,
                    Err(e) => {
                        errors.push(e);
                        break;
                    }
                };
                for problem in watch.reader.take_problems() {
                    self.report(BotError::new(problem));
                }
                watch.last_seen = page.read_to;
                for message in page.messages {
                    if let Some(error) = (watch.handler)(message).await {
                        self.report(error);
                    }
                }
                if !page.more {
                    break;
                }
            }
        }
        self.drain_edits(cursors, &mut errors).await;
        errors
    }

    /// Hand on again what was edited since it was delivered, with its
    /// `edited_at` set. Only behind the cursor: a row past it arrives with
    /// the next read, edited or not.
    async fn drain_edits(&self, cursors: &mut Cursors, errors: &mut Vec<BotError>) {
        let rung = std::mem::take(&mut *self.inner.rung.lock().unwrap());
        for (channel, id) in rung.messages {
            let Some(watch) = cursors
                .watched
                .iter_mut()
                .find(|w| w.reader.channel_id() == channel && id <= w.last_seen)
            else {
                continue;
            };
            match watch.reader.read_one(id).await {
                Ok(Some(message)) => {
                    let edited = message.edited_at.clone();
                    if edited.is_some_and(|at| watch.edits.is_new(id, &at))
                        && let Some(error) = (watch.handler)(message).await
                    {
                        self.report(error);
                    }
                }
                Ok(None) => {}
                Err(e) => errors.push(e),
            }
        }
        let handler = self.inner.on_dm.lock().unwrap().clone();
        let Some(handler) = handler else {
            return;
        };
        for id in rung.dms {
            if id > cursors.dms.after || id <= cursors.dms.start {
                continue;
            }
            match self.inner.dms.read_one(id).await {
                Ok(Some(dm)) => {
                    let edited = dm.edited_at.clone();
                    if edited.is_some_and(|at| cursors.dm_edits.is_new(id, &at))
                        && let Some(error) = handler(dm).await
                    {
                        self.report(error);
                    }
                }
                Ok(None) => {}
                Err(e) => errors.push(e),
            }
        }
    }

    /// Commands and presses. Each is checked against its sender's signature,
    /// as channel rows and DMs are: the one thing every bot acts on rested on
    /// the server's insert policy alone, which a bot cannot see. One that
    /// fails is dropped without a word, as the app drops one. True when the
    /// page was full and more may wait.
    async fn drain_commands(&self, cursor: &mut Cursor) -> Result<bool> {
        let me = self.inner.session.require_user_id()?;
        let rows: Vec<CommandRow> = self
            .inner
            .session
            .select(&format!(
                "messages?select=id,channel_id,sender_id,ciphertext,nonce,key_version,signature,\
                 action_id,action_value,reply_to&to_bot=eq.{me}&id=gt.{}&order=id.asc&limit={PAGE}",
                cursor.floor()
            ))
            .await?;
        let full = rows.len() >= PAGE;
        let handler = self.inner.on_message.lock().unwrap().clone();
        for row in rows {
            if row.id <= cursor.floor() || cursor.delivered.contains(&row.id) {
                continue;
            }
            let text = row.ciphertext.unwrap_or_default();
            let payload = signed_payload(
                &row.channel_id,
                row.key_version.unwrap_or(0),
                row.nonce.as_deref().unwrap_or(""),
                &text,
            );
            let signed = match row.signature.as_deref() {
                Some(signature) => {
                    self.inner
                        .senders
                        .signed_by(&row.sender_id, &payload, signature)
                        .await?
                }
                None => false,
            };
            // Settled either way: a forged row does not become genuine.
            cursor.take(row.id);
            if !signed {
                continue;
            }
            let message = BotMessage {
                id: row.id,
                channel_id: row.channel_id,
                sender_id: row.sender_id,
                text,
                action_id: row.action_id,
                action_value: row.action_value,
                panel_id: row.reply_to,
            };
            if let Some(handler) = &handler
                && let Some(error) = handler(message).await
            {
                self.report(error);
            }
        }
        Ok(full)
    }

    async fn newest_command_id(&self) -> Result<i64> {
        let me = self.inner.session.require_user_id()?;
        let rows: Vec<IdRow> = self
            .inner
            .session
            .select(&format!(
                "messages?select=id&to_bot=eq.{me}&order=id.desc&limit=1"
            ))
            .await?;
        Ok(rows.first().map_or(0, |r| r.id))
    }

    // ── Writing ──────────────────────────────────────────────────────

    /// Signed but not sealed, which is the whole shape of a bot's message.
    ///
    /// Not sealed: a bot holds no channel key to seal with. Signed: the reply
    /// carries the bot's name in a room full of people, and clients drop what
    /// they cannot verify.
    fn envelope(&self, channel_id: &str, text: &str) -> Value {
        json!({
            "channel_id": channel_id,
            "ciphertext": text,
            "nonce": "",
            "key_version": 0,
            "signature": self.inner.session.identity().sign(&signed_payload(channel_id, 0, "", text)),
        })
    }

    /// Answer in the channel, where everybody can see it.
    pub async fn reply(&self, to: &BotMessage, text: &str) -> Result<()> {
        self.post_reply(to, text, None).await
    }

    /// Answer only the person who asked. Private from the *channel* (no member
    /// ever receives the row) and not from the server, which stores it in the
    /// clear like everything else a bot writes.
    pub async fn reply_privately(&self, to: &BotMessage, text: &str) -> Result<()> {
        self.post_reply(to, text, Some(&to.sender_id)).await
    }

    async fn post_reply(&self, to: &BotMessage, text: &str, only_for: Option<&str>) -> Result<()> {
        let mut row = self.envelope(&to.channel_id, text);
        row["reply_to"] = json!(to.id);
        if let Some(member) = only_for {
            row["ephemeral_for"] = json!(member);
        }
        self.inner.session.insert("messages", &row).await
    }

    /// Say something in a channel that nobody asked for: a watching bot
    /// noticed something rather than being addressed.
    pub async fn post(&self, channel_id: &str, text: &str) -> Result<()> {
        self.inner
            .session
            .insert("messages", &self.envelope(channel_id, text))
            .await
    }

    /// Post a panel, and return its id. Hold on to it: a queue that posts a
    /// new panel per track is the log a panel exists to replace.
    pub async fn panel(
        &self,
        channel_id: &str,
        blocks: &[Block],
        options: &PanelOptions,
    ) -> Result<Option<i64>> {
        // Signed over the empty body, not the blocks: the signature attests
        // who wrote the row, and the panel is structure the client validates
        // itself. Signing a JSON encoding would make a whitespace change break
        // every panel.
        let mut row = self.envelope(channel_id, "");
        row["blocks"] = panel_blocks(blocks, options.live, options.call.as_deref());
        if let Some(member) = &options.only_for {
            row["ephemeral_for"] = json!(member);
        }
        let rows: Vec<IdRow> = self
            .inner
            .session
            .insert_returning("messages", &row)
            .await?;
        Ok(rows.first().map(|r| r.id))
    }

    /// Redraw a panel in place. Only the bot that posted it may; the database
    /// announces the edit to everyone who may see the channel.
    ///
    /// The redraw is not live: a live panel redrawn here leaves the bar and is
    /// back in the history. Use [`Bot::edit_panel_live`] to keep it there.
    pub async fn edit_panel(&self, panel_id: i64, blocks: &[Block]) -> Result<()> {
        self.edit_panel_live(panel_id, blocks, false).await
    }

    /// Redraw a panel in place, saying whether it is still the bot's current
    /// one ([`PanelOptions::live`]). Pass `true` on every redraw of a player
    /// while it plays, and `false` on its last.
    pub async fn edit_panel_live(&self, panel_id: i64, blocks: &[Block], live: bool) -> Result<()> {
        self.patch_panel(panel_id, panel_blocks(blocks, live, None))
            .await
    }

    /// Redraw a live panel that plays to the voice channel [call]
    /// ([`PanelOptions::call`]), keeping it the call's. Its last redraw, when
    /// it stops, is [`Bot::edit_panel_live`] with `false`.
    pub async fn edit_panel_in_call(
        &self,
        panel_id: i64,
        blocks: &[Block],
        call: &str,
    ) -> Result<()> {
        self.patch_panel(panel_id, panel_blocks(blocks, true, Some(call)))
            .await
    }

    /// Fails, with the code `not_found`, when the panel is gone (a
    /// moderator deleted it) or is not this bot's: post a new one.
    async fn patch_panel(&self, panel_id: i64, blocks: Value) -> Result<()> {
        self.inner
            .session
            .patch_one(
                &format!("messages?id=eq.{panel_id}"),
                &json!({ "blocks": blocks }),
            )
            .await
    }

    /// Take a panel away, for one whose job is done. Fails, with the code
    /// `not_found`, when there was no such panel of this bot's.
    pub async fn delete_panel(&self, panel_id: i64) -> Result<()> {
        self.inner
            .session
            .remove_one(&format!("messages?id=eq.{panel_id}"))
            .await
    }

    /// Store a picture for a panel in `channel_id`, and get the block that
    /// shows it.
    ///
    /// It goes to this server's own attachment bucket, under the channel,
    /// never a URL, so no member's client fetches from wherever a URL pointed
    /// (BOTS.md §5). **Stored unencrypted**, like the panel. PNG, JPEG, WebP or
    /// GIF. Every call stores a new file: [`delete_image`](Self::delete_image)
    /// the old one when a panel moves on.
    pub async fn upload_image(
        &self,
        channel_id: &str,
        bytes: Vec<u8>,
        alt: Option<&str>,
    ) -> Result<Block> {
        let info = image_info(&bytes)
            .ok_or_else(|| BotError::new("upload_image: not a PNG, JPEG, WebP or GIF"))?;
        let name: String = random_bytes::<16>()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let path = format!("{channel_id}/{name}.{}", info.extension);
        let sha256 = b64(&Sha256::digest(&bytes));
        self.inner
            .session
            .upload_object(&self.bucket(), &path, bytes, info.content_type)
            .await?;
        let mut block = json!({ "type": "image", "path": path, "sha256": sha256 });
        if let Some((width, height)) = info.size {
            block["width"] = json!(width);
            block["height"] = json!(height);
        }
        if let Some(alt) = alt {
            block["text"] = json!(alt);
        }
        Ok(block)
    }

    /// Delete a picture [`upload_image`](Self::upload_image) stored, by the
    /// block's `path`.
    pub async fn delete_image(&self, path: &str) -> Result<()> {
        self.inner.session.remove_object(&self.bucket(), path).await
    }

    /// The server's attachment bucket: one per server, `chat-<server id>`.
    fn bucket(&self) -> String {
        format!("chat-{}", self.inner.session.server_id())
    }

    /// The voice channels this bot has been summoned to, newest first, with
    /// who summoned it.
    ///
    /// A bot cannot see a voice channel it was not asked into, so this row is
    /// the only way it learns the id. The usual shape: take the command, read
    /// this, join the newest. Empty means nobody has asked.
    pub async fn summons(&self) -> Result<Vec<(String, Option<String>)>> {
        #[derive(Deserialize)]
        struct Row {
            channel_id: String,
            summoned_by: Option<String>,
        }
        let me = self.inner.session.require_user_id()?;
        let rows: Vec<Row> = self
            .inner
            .session
            .select(&format!(
                "bot_voice_summons?select=channel_id,summoned_by&bot_id=eq.{me}&order=summoned_at.desc"
            ))
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.channel_id, r.summoned_by))
            .collect())
    }

    /// Join a voice channel, and get something to play through.
    ///
    /// **The bot publishes; it does not hear**, unless an admin granted it
    /// listening on this channel: check
    /// [`can_hear`](crate::voice::VoiceConnection::can_hear) rather than
    /// wondering why nothing arrives.
    #[cfg(feature = "voice")]
    pub async fn join_voice(
        &self,
        channel_id: &str,
        options: &crate::voice::VoiceOptions,
    ) -> Result<crate::voice::VoiceConnection> {
        crate::voice::join_voice_following(
            &self.inner.session,
            channel_id,
            options,
            Some(self.inner.voice_keys.subscribe()),
        )
        .await
    }

    /// Leave, and give back the welcome. Dropping the summon drops the media
    /// key with it; a row left behind is a bot that looks present and is not.
    pub async fn dismiss_self(&self, channel_id: &str) -> Result<()> {
        let me = self.inner.session.require_user_id()?;
        self.inner
            .session
            .rpc::<Value>(
                "dismiss_bot_from_voice",
                &json!({ "p_bot": me, "p_channel": channel_id }),
            )
            .await
            .map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{ServerIdentity, verify_signature};
    use crate::test_server::{TestServer, member};

    fn message(text: &str) -> BotMessage {
        BotMessage {
            id: 1,
            channel_id: "c".into(),
            sender_id: "s".into(),
            text: text.into(),
            action_id: None,
            action_value: None,
            panel_id: None,
        }
    }

    #[test]
    fn the_verb_and_its_arguments() {
        assert_eq!(message("/Play  a song ").command(), "play");
        assert_eq!(message("/Play  a song ").args(), "a song");
        assert_eq!(message("/skip").args(), "");
        assert_eq!(message("hello").command(), "");
    }

    /// A reply is signed over `chatmsg:v1:<channel>:0::<text>`, with the empty
    /// nonce between two colons, or nobody ever sees it.
    #[tokio::test]
    async fn a_reply_is_signed_but_not_sealed() {
        let inserted = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seen = inserted.clone();
        let server = TestServer::start(move |req| {
            seen.lock().unwrap().push(req.body.clone());
            (201, json!(null))
        })
        .await;
        let bot = Bot::new(server.session("bot"));
        let mut to = message("/echo hi");
        to.id = 42;
        bot.reply_privately(&to, "hi").await.unwrap();

        let row = inserted.lock().unwrap()[0].clone();
        assert_eq!(
            (row["nonce"].as_str(), row["key_version"].as_i64()),
            (Some(""), Some(0))
        );
        assert_eq!(
            (row["reply_to"].as_i64(), row["ephemeral_for"].as_str()),
            (Some(42), Some("s"))
        );
        assert!(verify_signature(
            "chatmsg:v1:c:0::hi",
            row["signature"].as_str().unwrap(),
            &bot.session().identity().public_key
        ));
    }

    /// The panel rows a bot writes, as the server sees them.
    async fn panel_rows(write: impl AsyncFnOnce(&Bot)) -> Vec<Value> {
        let written = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seen = written.clone();
        let server = TestServer::start(move |req| {
            seen.lock().unwrap().push(req.body.clone());
            (201, json!([{ "id": 7 }]))
        })
        .await;
        let bot = Bot::new(server.session("bot"));
        write(&bot).await;
        written.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn a_live_panel_is_written_with_live_true() {
        let blocks = [crate::panel::heading("Now playing")];
        let rows = panel_rows(async |bot: &Bot| {
            let live = PanelOptions {
                live: true,
                ..Default::default()
            };
            bot.panel("c", &blocks, &live).await.unwrap();
            bot.edit_panel_live(7, &blocks, true).await.unwrap();
        })
        .await;
        assert_eq!(
            rows[0]["blocks"],
            json!({ "v": 1, "live": true, "blocks": blocks })
        );
        assert_eq!(
            rows[1],
            json!({ "blocks": { "v": 1, "live": true, "blocks": blocks } })
        );
    }

    #[tokio::test]
    async fn a_live_panel_names_its_call() {
        let blocks = [crate::panel::heading("Now playing")];
        let rows = panel_rows(async |bot: &Bot| {
            let live = PanelOptions {
                live: true,
                call: Some("v".into()),
                ..Default::default()
            };
            bot.panel("c", &blocks, &live).await.unwrap();
            bot.edit_panel_in_call(7, &blocks, "v").await.unwrap();
            let not_live = PanelOptions {
                call: Some("v".into()),
                ..Default::default()
            };
            bot.panel("c", &blocks, &not_live).await.unwrap();
        })
        .await;
        assert_eq!(
            rows[0]["blocks"],
            json!({ "v": 1, "live": true, "call": "v", "blocks": blocks })
        );
        assert_eq!(
            rows[1],
            json!({ "blocks": { "v": 1, "live": true, "call": "v", "blocks": blocks } })
        );
        assert_eq!(rows[2]["blocks"], json!({ "v": 1, "blocks": blocks }));
    }

    #[tokio::test]
    async fn an_edit_without_live_leaves_it_out() {
        let blocks = [crate::panel::heading("Left the call")];
        let rows = panel_rows(async |bot: &Bot| {
            bot.panel("c", &blocks, &PanelOptions::default())
                .await
                .unwrap();
            bot.edit_panel(7, &blocks).await.unwrap();
            bot.edit_panel_live(7, &blocks, false).await.unwrap();
        })
        .await;
        assert_eq!(rows[0]["blocks"], json!({ "v": 1, "blocks": blocks }));
        for row in &rows[1..] {
            assert_eq!(row, &json!({ "blocks": { "v": 1, "blocks": blocks } }));
        }
    }

    /// A member's command row, signed the way the app signs one: over the
    /// text in the clear, at version 0 with no nonce.
    fn command_row(id: i64, signer: &ServerIdentity, text: &str, action: Option<&str>) -> Value {
        json!({
            "id": id, "channel_id": "c", "sender_id": "m", "ciphertext": text,
            "nonce": "", "key_version": 0,
            "signature": signer.sign(&signed_payload("c", 0, "", text)),
            "action_id": action, "action_value": null,
            "reply_to": action.map(|_| 3),
        })
    }

    /// A server holding `rows` for this bot, answering as PostgREST would:
    /// only rows past the cursor, and the member's signing key.
    async fn command_server(rows: Arc<Mutex<Vec<Value>>>, signer: &ServerIdentity) -> TestServer {
        let public = b64(&signer.public_key);
        TestServer::start(move |req| {
            if req.path.contains("/users?") {
                return (200, json!([{ "public_key": public }]));
            }
            let after: i64 = req
                .path
                .split("id=gt.")
                .nth(1)
                .and_then(|s| s.split('&').next()?.parse().ok())
                .unwrap_or(0);
            let mut fresh: Vec<Value> = rows
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r["id"].as_i64().unwrap() > after)
                .cloned()
                .collect();
            fresh.sort_by_key(|r| r["id"].as_i64());
            (200, Value::Array(fresh))
        })
        .await
    }

    fn recording(bot: &Bot) -> Arc<Mutex<Vec<BotMessage>>> {
        let got = Arc::new(Mutex::new(Vec::new()));
        let g = got.clone();
        *bot.inner.on_message.lock().unwrap() = Some(boxed(move |m: BotMessage| {
            g.lock().unwrap().push(m);
            async {}
        }));
        got
    }

    /// One pass at a time, and each command once: a press counted twice is a
    /// wrong answer, not a duplicate.
    #[tokio::test]
    async fn each_command_is_delivered_once_in_order() {
        let signer = member();
        let rows = Arc::new(Mutex::new(vec![
            command_row(5, &signer, "/a", None),
            command_row(6, &signer, "skip", Some("skip")),
        ]));
        let server = command_server(rows, &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let got = recording(&bot);

        tokio::join!(bot.drain(), bot.drain());
        bot.drain().await;
        let got = got.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].command(), "a");
        assert!(got[1].is_action());
        assert_eq!(got[1].panel_id, Some(3));
    }

    /// A command is attributed to its sender, so one the sender did not sign
    /// is dropped, as the app drops one: the server's word is not enough.
    #[tokio::test]
    async fn a_command_its_sender_did_not_sign_is_dropped() {
        let signer = member();
        let mut forged = command_row(5, &member(), "/ban everyone", None);
        forged["sender_id"] = json!("m");
        let mut unsigned = command_row(6, &signer, "/ban everyone", None);
        unsigned["signature"] = Value::Null;
        let rows = Arc::new(Mutex::new(vec![
            forged,
            unsigned,
            command_row(7, &signer, "/hello", None),
        ]));
        let server = command_server(rows, &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let got = recording(&bot);
        bot.drain().await;
        let got = got.lock().unwrap();
        assert_eq!(got.iter().map(|m| m.id).collect::<Vec<_>>(), [7]);
    }

    /// Ids are taken at insert and seen at commit: 11 can be read before 10
    /// commits. Read again behind the cursor, 10 is delivered once it lands,
    /// and 11 is not delivered twice.
    #[tokio::test]
    async fn a_row_that_commits_late_is_still_delivered() {
        let signer = member();
        let rows = Arc::new(Mutex::new(vec![command_row(11, &signer, "/b", None)]));
        let server = command_server(rows.clone(), &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        bot.inner.cursors.lock().await.commands = Cursor::starting_at(5);
        let got = recording(&bot);
        bot.drain().await;
        rows.lock()
            .unwrap()
            .push(command_row(10, &signer, "/a", None));
        bot.drain().await;
        let ids: Vec<i64> = got.lock().unwrap().iter().map(|m| m.id).collect();
        assert_eq!(ids, [11, 10]);
    }

    /// What was there before `listen` is a backlog, not news, however near.
    #[tokio::test]
    async fn nothing_from_before_the_start_is_delivered() {
        let signer = member();
        let rows = Arc::new(Mutex::new(vec![
            command_row(4, &signer, "/old", None),
            command_row(6, &signer, "/new", None),
        ]));
        let server = command_server(rows, &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        bot.inner.cursors.lock().await.commands = Cursor::starting_at(5);
        let got = recording(&bot);
        bot.drain().await;
        let ids: Vec<i64> = got.lock().unwrap().iter().map(|m| m.id).collect();
        assert_eq!(ids, [6]);
    }

    /// A ring that lands while a handler runs, for a row the running pass
    /// read too early to see: that pass goes round again rather than leaving
    /// the row for the next poll.
    #[tokio::test]
    async fn a_ring_during_a_pass_is_not_lost() {
        let signer = Arc::new(member());
        let rows = Arc::new(Mutex::new(vec![command_row(5, &signer, "/play", None)]));
        let server = command_server(rows.clone(), &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let got = Arc::new(Mutex::new(Vec::new()));
        let (g, b, r, k) = (got.clone(), bot.clone(), rows.clone(), signer.clone());
        *bot.inner.on_message.lock().unwrap() = Some(boxed(move |m: BotMessage| {
            g.lock().unwrap().push(m.id);
            let (b, r, k) = (b.clone(), r.clone(), k.clone());
            async move {
                if m.id == 5 {
                    // Somebody presses Stop while /play is still joining.
                    r.lock().unwrap().push(command_row(6, &k, "/stop", None));
                    b.drain().await;
                }
            }
        }));
        bot.drain().await;
        assert_eq!(*got.lock().unwrap(), [5, 6]);
    }

    /// A handler that panics is reported, and the bot goes on reading.
    #[tokio::test]
    async fn a_panicking_handler_is_reported_and_the_rest_delivered() {
        let signer = member();
        let rows = Arc::new(Mutex::new(vec![
            command_row(5, &signer, "/boom", None),
            command_row(6, &signer, "/fine", None),
        ]));
        let server = command_server(rows, &signer).await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let errors = Arc::new(Mutex::new(Vec::new()));
        let e = errors.clone();
        bot.on_error(move |error| e.lock().unwrap().push(error.message));
        let got = Arc::new(Mutex::new(Vec::new()));
        let g = got.clone();
        *bot.inner.on_message.lock().unwrap() = Some(boxed(move |m: BotMessage| {
            let g = g.clone();
            async move {
                if m.command() == "boom" {
                    panic!("the handler fell over");
                }
                g.lock().unwrap().push(m.id);
            }
        }));
        bot.drain().await;
        assert_eq!(*got.lock().unwrap(), [6]);
        let errors = errors.lock().unwrap();
        assert!(errors[0].contains("the handler fell over"), "{errors:?}");
    }

    /// A `BotError` a handler returns keeps its status and code on the way
    /// to `on_error`.
    #[test]
    fn a_handlers_bot_error_arrives_as_it_was() {
        let error = BotError::with_status("refused", 403).with_code(Some("not_authorized".into()));
        let out: std::result::Result<(), BotError> = Err(error);
        let reported = out.into_error().unwrap();
        assert_eq!(reported.status, Some(403));
        assert_eq!(reported.code.as_deref(), Some("not_authorized"));
    }

    /// `/watch` from inside a handler: the pass holds the cursors while its
    /// handler runs, and a watch that took them waited on itself for good.
    #[tokio::test]
    async fn a_watch_added_from_a_handler_does_not_deadlock() {
        let signer = member();
        let rows = Arc::new(Mutex::new(vec![command_row(5, &signer, "/watch", None)]));
        let public = b64(&signer.public_key);
        let server = TestServer::start(move |req| {
            let path = req.path.as_str();
            if path.contains("/bot_channel_keys?") {
                return (200, json!([{ "from_key_version": 1 }]));
            }
            if path.contains("/rpc/channel_messages") || path.contains("channel_id=eq.") {
                return (200, json!([]));
            }
            if path.contains("/users?") {
                return (200, json!([{ "public_key": public }]));
            }
            let after: i64 = path
                .split("id=gt.")
                .nth(1)
                .and_then(|s| s.split('&').next()?.parse().ok())
                .unwrap_or(0);
            let fresh: Vec<Value> = rows
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r["id"].as_i64().unwrap() > after)
                .cloned()
                .collect();
            (200, Value::Array(fresh))
        })
        .await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let b = bot.clone();
        *bot.inner.on_message.lock().unwrap() = Some(boxed(move |_m: BotMessage| {
            let b = b.clone();
            async move {
                b.watch_channel("w", |_m: ChannelMessage| async {})
                    .await
                    .map(drop)
            }
        }));
        tokio::time::timeout(Duration::from_secs(5), bot.drain())
            .await
            .expect("the pass finished");
        bot.drain().await;
        assert_eq!(bot.inner.cursors.lock().await.watched.len(), 1);
    }

    /// An edit is handed on once, and a ring for something else about the
    /// message (a reaction, a pin) hands nothing on.
    #[test]
    fn an_edit_is_news_once() {
        let mut edits = Edits::default();
        assert!(edits.is_new(7, "t1"));
        assert!(!edits.is_new(7, "t1"), "the same edit again is not news");
        assert!(edits.is_new(7, "t2"));
    }

    #[test]
    fn a_cursor_forgets_what_falls_behind_its_overlap() {
        let mut cursor = Cursor::starting_at(0);
        assert!(cursor.take(10));
        assert!(!cursor.take(10));
        assert!(cursor.take(500));
        assert!(!cursor.take(10), "behind the overlap now");
        assert_eq!(cursor.delivered.len(), 1);
    }

    /// A refusal on its merits is reported, never swallowed by signing in
    /// again; a handler's own error is reported too.
    #[tokio::test]
    async fn a_refusal_is_reported_not_retried_as_a_login() {
        let server = TestServer::start(|req| {
            if req.path.contains("/functions/v1/login") {
                panic!("a 403 must not send the bot round the login path");
            }
            (403, json!({ "message": "permission denied" }))
        })
        .await;
        let bot = Bot::with_options(server.session("bot"), Duration::from_secs(3600), false);
        let errors = Arc::new(Mutex::new(Vec::new()));
        let e = errors.clone();
        bot.on_error(move |error| e.lock().unwrap().push(error));
        bot.drain().await;
        let errors = errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].status, Some(403));
    }
}
