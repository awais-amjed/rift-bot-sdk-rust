use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::crypto::{unb64, verify_signature};
use crate::error::Result;
use crate::session::BotSession;

/// How long a sender's key is trusted from the cache before a signature that
/// fails against it sends the bot to ask again.
const RECHECK_AFTER: Duration = Duration::from_secs(60);

/// Ed25519 public keys, by user, fetched once.
///
/// Every message is verified before a bot acts on it, so this is asked for on
/// every row of every poll, and a member's signing key rarely changes under a
/// running process. A miss is cached too, so an author who has published no
/// key is not re-fetched forever. When it does change (an account moved to
/// a new identity), a signature that fails sends the bot to ask once more,
/// no more than once a minute per member.
pub(crate) struct SenderKeys {
    session: BotSession,
    keys: Mutex<HashMap<String, Cached>>,
}

/// A member's key, or that they have none, and when it was read.
type Cached = (Option<Vec<u8>>, Instant);

#[derive(Deserialize)]
struct Row {
    public_key: Option<String>,
}

impl SenderKeys {
    pub(crate) fn new(session: BotSession) -> Self {
        Self {
            session,
            keys: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn public_key_for(&self, user_id: &str) -> Result<Option<Vec<u8>>> {
        if let Some((cached, _)) = self.keys.lock().unwrap().get(user_id) {
            return Ok(cached.clone());
        }
        self.fetch(user_id).await
    }

    async fn fetch(&self, user_id: &str) -> Result<Option<Vec<u8>>> {
        let rows: Vec<Row> = self
            .session
            .select(&format!("users?select=public_key&id=eq.{user_id}"))
            .await?;
        let key = rows
            .into_iter()
            .next()
            .and_then(|r| r.public_key)
            .and_then(|k| unb64(&k));
        self.keys
            .lock()
            .unwrap()
            .insert(user_id.to_string(), (key.clone(), Instant::now()));
        Ok(key)
    }

    /// Whether `user_id` signed `payload`. False for a member with no key.
    pub(crate) async fn signed_by(
        &self,
        user_id: &str,
        payload: &str,
        signature: &str,
    ) -> Result<bool> {
        let key = self.public_key_for(user_id).await?;
        if key
            .as_deref()
            .is_some_and(|k| verify_signature(payload, signature, k))
        {
            return Ok(true);
        }
        let stale = self
            .keys
            .lock()
            .unwrap()
            .get(user_id)
            .is_some_and(|(_, at)| at.elapsed() >= RECHECK_AFTER);
        if !stale {
            return Ok(false);
        }
        let fresh = self.fetch(user_id).await?;
        Ok(fresh != key
            && fresh
                .as_deref()
                .is_some_and(|k| verify_signature(payload, signature, k)))
    }
}
