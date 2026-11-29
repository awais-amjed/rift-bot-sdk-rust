/// Anything the server refused, or a request that never got an answer.
#[derive(Debug, Clone)]
pub struct BotError {
    pub message: String,
    /// The HTTP status, when there was one.
    ///
    /// The polling loop has to tell two failures apart: a session that expired
    /// an hour after it was minted (401), recovered by signing again and
    /// nobody's business, and a request refused on its merits, which a bot
    /// must hear about. Treating the second as the first meant a bot that
    /// could not do what it was asked looked like a bot nobody had asked.
    pub status: Option<u16>,
    /// The refusal's code, when the server gave one: an edge function's
    /// `code` (`token_invalid`, `not_authorized`, …) or PostgREST's
    /// (`PGRST202`, `42501`, …). An edge function answers 200 whatever went
    /// wrong, so this, not the status, is what says which refusal it was.
    pub code: Option<String>,
}

impl BotError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            code: None,
        }
    }

    pub(crate) fn with_status(message: impl Into<String>, status: u16) -> Self {
        Self {
            message: message.into(),
            status: Some(status),
            code: None,
        }
    }

    pub(crate) fn with_code(mut self, code: Option<String>) -> Self {
        self.code = code;
        self
    }

    /// Whether this is a session that ran out, which signing in again
    /// recovers: a 401 from the database, or an edge function's
    /// `token_invalid`, which arrives at 200 like every answer they give.
    /// What [`Bot::renew_session`](crate::Bot::renew_session) is for.
    pub fn is_expired_session(&self) -> bool {
        self.status == Some(401) || self.code.as_deref() == Some("token_invalid")
    }
}

impl std::fmt::Display for BotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BotError {}

pub type Result<T, E = BotError> = std::result::Result<T, E>;
