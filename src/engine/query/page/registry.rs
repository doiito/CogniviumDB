use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::execute::CursorState;
use super::{QueryPageConfig, expired};
use crate::model::QueryPageExecution;
use crate::{Error, Result};

#[derive(Debug, Clone)]
pub(in crate::engine) struct QueryPageRegistry {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    config: QueryPageConfig,
    state: Mutex<RegistryState>,
    issued_sessions: AtomicU64,
    issued_tokens: AtomicU64,
    replayed_pages: AtomicU64,
    expired_sessions: AtomicU64,
    capacity_rejections: AtomicU64,
    materialized_sessions: AtomicU64,
    streaming_sessions: AtomicU64,
    materialized_pages: AtomicU64,
    streaming_pages: AtomicU64,
    auto_fallbacks: AtomicU64,
    streaming_rejections: AtomicU64,
}

#[derive(Debug, Default)]
struct RegistryState {
    sessions: HashMap<Uuid, Session>,
    tokens: HashMap<Uuid, Arc<TokenState>>,
}

#[derive(Debug)]
struct Session {
    tenant: Arc<str>,
    identity: Option<[u8; 32]>,
    expires_at: Instant,
    tokens: HashSet<Uuid>,
}

#[derive(Debug)]
pub(super) struct TokenState {
    id: Uuid,
    session_id: Uuid,
    predecessor: Option<Uuid>,
    pub(super) cursor: CursorState,
    execution: Mutex<()>,
    successor: Mutex<Option<String>>,
}

#[derive(Debug)]
pub(super) struct SessionReservation {
    registry: QueryPageRegistry,
    session_id: Uuid,
    active: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct QueryPageRegistrySnapshot {
    pub(in crate::engine) active_sessions: usize,
    pub(in crate::engine) active_tokens: usize,
    pub(in crate::engine) issued_sessions: u64,
    pub(in crate::engine) issued_tokens: u64,
    pub(in crate::engine) replayed_pages: u64,
    pub(in crate::engine) expired_sessions: u64,
    pub(in crate::engine) capacity_rejections: u64,
    pub(in crate::engine) materialized_sessions: u64,
    pub(in crate::engine) streaming_sessions: u64,
    pub(in crate::engine) materialized_pages: u64,
    pub(in crate::engine) streaming_pages: u64,
    pub(in crate::engine) auto_fallbacks: u64,
    pub(in crate::engine) streaming_rejections: u64,
}

impl QueryPageRegistry {
    pub(in crate::engine) fn new(config: QueryPageConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            shared: Arc::new(Shared {
                config,
                state: Mutex::new(RegistryState::default()),
                issued_sessions: AtomicU64::new(0),
                issued_tokens: AtomicU64::new(0),
                replayed_pages: AtomicU64::new(0),
                expired_sessions: AtomicU64::new(0),
                capacity_rejections: AtomicU64::new(0),
                materialized_sessions: AtomicU64::new(0),
                streaming_sessions: AtomicU64::new(0),
                materialized_pages: AtomicU64::new(0),
                streaming_pages: AtomicU64::new(0),
                auto_fallbacks: AtomicU64::new(0),
                streaming_rejections: AtomicU64::new(0),
            }),
        })
    }

    pub(super) fn config(&self) -> QueryPageConfig {
        self.shared.config
    }

    pub(super) fn record_session(&self, execution: QueryPageExecution) {
        match execution {
            QueryPageExecution::Materialized | QueryPageExecution::Auto => {
                increment(&self.shared.materialized_sessions);
            }
            QueryPageExecution::Streaming => increment(&self.shared.streaming_sessions),
        }
    }

    pub(super) fn record_page(&self, execution: QueryPageExecution) {
        match execution {
            QueryPageExecution::Materialized | QueryPageExecution::Auto => {
                increment(&self.shared.materialized_pages);
            }
            QueryPageExecution::Streaming => increment(&self.shared.streaming_pages),
        }
    }

    pub(super) fn record_auto_fallback(&self) {
        increment(&self.shared.auto_fallbacks);
    }

    pub(super) fn record_streaming_rejection(&self) {
        increment(&self.shared.streaming_rejections);
    }

    pub(super) fn reserve(
        &self,
        tenant: &str,
        identity: Option<[u8; 32]>,
        maximum_ttl: Option<Duration>,
    ) -> Result<SessionReservation> {
        let now = Instant::now();
        let mut state = self.lock()?;
        self.reap_expired(&mut state, now);
        if state.sessions.len() >= self.shared.config.maximum_sessions {
            increment(&self.shared.capacity_rejections);
            return Err(Error::Backpressure {
                code: "QUERY_PAGE_CAPACITY".into(),
                message: "query page session capacity is exhausted".into(),
            });
        }
        let session_id = unique_id(&state.sessions);
        let ttl = Duration::from_millis(self.shared.config.session_ttl_millis)
            .min(maximum_ttl.unwrap_or(Duration::MAX));
        let expires_at = now
            .checked_add(ttl)
            .ok_or_else(|| Error::InvalidInput("query page session TTL overflows".into()))?;
        state.sessions.insert(
            session_id,
            Session {
                tenant: Arc::from(tenant),
                identity,
                expires_at,
                tokens: HashSet::new(),
            },
        );
        increment(&self.shared.issued_sessions);
        Ok(SessionReservation {
            registry: self.clone(),
            session_id,
            active: true,
        })
    }

    pub(super) fn resolve(
        &self,
        tenant: &str,
        token: &str,
        identity: Option<[u8; 32]>,
    ) -> Result<Arc<TokenState>> {
        if token.len() > self.shared.config.maximum_token_bytes {
            return Err(expired());
        }
        let token_id = Uuid::parse_str(token).map_err(|_| expired())?;
        let now = Instant::now();
        let mut state = self.lock()?;
        self.reap_expired(&mut state, now);
        let resolved = state.tokens.get(&token_id).cloned().ok_or_else(expired)?;
        let session = state
            .sessions
            .get(&resolved.session_id)
            .ok_or_else(expired)?;
        if session.tenant.as_ref() != tenant
            || session.identity != identity
            || session.expires_at <= now
        {
            return Err(expired());
        }
        if let Some(predecessor) = resolved.predecessor {
            state.tokens.remove(&predecessor);
            if let Some(session) = state.sessions.get_mut(&resolved.session_id) {
                session.tokens.remove(&predecessor);
            }
        }
        Ok(resolved)
    }

    pub(super) fn publish_successor(
        &self,
        current: &TokenState,
        cursor: CursorState,
    ) -> Result<(String, bool)> {
        let mut successor = current.successor.lock().map_err(lock_error)?;
        if let Some(token) = successor.as_ref() {
            increment(&self.shared.replayed_pages);
            return Ok((token.clone(), false));
        }
        let mut state = self.lock()?;
        let now = Instant::now();
        self.reap_expired(&mut state, now);
        let session = state
            .sessions
            .get(&current.session_id)
            .ok_or_else(expired)?;
        if session.expires_at <= now || !state.tokens.contains_key(&current.id) {
            return Err(expired());
        }
        let token_id = unique_id(&state.tokens);
        let encoded = token_id.to_string();
        state.tokens.insert(
            token_id,
            Arc::new(TokenState {
                id: token_id,
                session_id: current.session_id,
                predecessor: Some(current.id),
                cursor,
                execution: Mutex::new(()),
                successor: Mutex::new(None),
            }),
        );
        state
            .sessions
            .get_mut(&current.session_id)
            .ok_or_else(expired)?
            .tokens
            .insert(token_id);
        increment(&self.shared.issued_tokens);
        *successor = Some(encoded.clone());
        Ok((encoded, true))
    }

    pub(in crate::engine) fn rollback_successor(&self, predecessor: Option<&str>, token: &str) {
        let Ok(token_id) = Uuid::parse_str(token) else {
            return;
        };
        let Some(predecessor) = predecessor else {
            if let Ok(mut state) = self.shared.state.lock()
                && let Some(token) = state.tokens.get(&token_id)
            {
                let session_id = token.session_id;
                remove_session(&mut state, session_id);
            }
            return;
        };
        let Ok(predecessor_id) = Uuid::parse_str(predecessor) else {
            return;
        };
        let predecessor_state = self
            .shared
            .state
            .lock()
            .ok()
            .and_then(|state| state.tokens.get(&predecessor_id).cloned());
        let Some(predecessor_state) = predecessor_state else {
            return;
        };
        let Ok(mut published) = predecessor_state.successor.lock() else {
            return;
        };
        if published.as_deref() != Some(token) {
            return;
        }
        if let Ok(mut state) = self.shared.state.lock()
            && let Some(successor) = state.tokens.get(&token_id)
            && successor.predecessor == Some(predecessor_id)
            && successor.session_id == predecessor_state.session_id
        {
            state.tokens.remove(&token_id);
            if let Some(session) = state.sessions.get_mut(&predecessor_state.session_id) {
                session.tokens.remove(&token_id);
            }
            *published = None;
        }
    }

    pub(in crate::engine) fn snapshot(&self) -> Result<QueryPageRegistrySnapshot> {
        let now = Instant::now();
        let mut state = self.lock()?;
        self.reap_expired(&mut state, now);
        Ok(QueryPageRegistrySnapshot {
            active_sessions: state.sessions.len(),
            active_tokens: state.tokens.len(),
            issued_sessions: self.shared.issued_sessions.load(Ordering::Relaxed),
            issued_tokens: self.shared.issued_tokens.load(Ordering::Relaxed),
            replayed_pages: self.shared.replayed_pages.load(Ordering::Relaxed),
            expired_sessions: self.shared.expired_sessions.load(Ordering::Relaxed),
            capacity_rejections: self.shared.capacity_rejections.load(Ordering::Relaxed),
            materialized_sessions: self.shared.materialized_sessions.load(Ordering::Relaxed),
            streaming_sessions: self.shared.streaming_sessions.load(Ordering::Relaxed),
            materialized_pages: self.shared.materialized_pages.load(Ordering::Relaxed),
            streaming_pages: self.shared.streaming_pages.load(Ordering::Relaxed),
            auto_fallbacks: self.shared.auto_fallbacks.load(Ordering::Relaxed),
            streaming_rejections: self.shared.streaming_rejections.load(Ordering::Relaxed),
        })
    }

    fn publish_initial(&self, session_id: Uuid, cursor: CursorState) -> Result<String> {
        let mut state = self.lock()?;
        let token_id = unique_id(&state.tokens);
        let encoded = token_id.to_string();
        state.tokens.insert(
            token_id,
            Arc::new(TokenState {
                id: token_id,
                session_id,
                predecessor: None,
                cursor,
                execution: Mutex::new(()),
                successor: Mutex::new(None),
            }),
        );
        state
            .sessions
            .get_mut(&session_id)
            .ok_or_else(expired)?
            .tokens
            .insert(token_id);
        increment(&self.shared.issued_tokens);
        Ok(encoded)
    }

    fn cancel(&self, session_id: Uuid) {
        if let Ok(mut state) = self.shared.state.lock() {
            remove_session(&mut state, session_id);
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, RegistryState>> {
        self.shared.state.lock().map_err(lock_error)
    }

    fn reap_expired(&self, state: &mut RegistryState, now: Instant) {
        let expired: Vec<_> = state
            .sessions
            .iter()
            .filter_map(|(id, session)| (session.expires_at <= now).then_some(*id))
            .collect();
        for session_id in expired {
            remove_session(state, session_id);
            increment(&self.shared.expired_sessions);
        }
    }
}

impl TokenState {
    pub(super) fn lock_execution(&self) -> Result<MutexGuard<'_, ()>> {
        self.execution.lock().map_err(lock_error)
    }
}

impl SessionReservation {
    pub(super) fn publish(mut self, cursor: CursorState) -> Result<String> {
        let token = self.registry.publish_initial(self.session_id, cursor)?;
        self.active = false;
        Ok(token)
    }
}

impl Drop for SessionReservation {
    fn drop(&mut self) {
        if self.active {
            self.registry.cancel(self.session_id);
        }
    }
}

fn unique_id<T>(existing: &HashMap<Uuid, T>) -> Uuid {
    loop {
        let id = Uuid::new_v4();
        if !existing.contains_key(&id) {
            return id;
        }
    }
}

fn remove_session(state: &mut RegistryState, session_id: Uuid) {
    if let Some(session) = state.sessions.remove(&session_id) {
        for token in session.tokens {
            state.tokens.remove(&token);
        }
    }
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> Error {
    Error::Conflict("query page registry lock poisoned".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn witnessed_session_releases_capacity_before_long_configured_ttl() {
        let registry = QueryPageRegistry::new(QueryPageConfig {
            session_ttl_millis: 300_000,
            maximum_sessions: 1,
            ..QueryPageConfig::default()
        })
        .unwrap();
        let _reservation = registry
            .reserve("tenant-a", Some([7; 32]), Some(Duration::from_millis(10)))
            .unwrap();
        assert_eq!(registry.snapshot().unwrap().active_sessions, 1);
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(registry.snapshot().unwrap().active_sessions, 0);
        assert_eq!(registry.snapshot().unwrap().expired_sessions, 1);
    }
}
