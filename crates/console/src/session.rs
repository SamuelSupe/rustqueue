use rand::distributions::{Alphanumeric, DistString};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_SESSIONS: usize = 1_024;
const MAX_CHALLENGES_PER_SESSION: usize = 64;
const UNLOCK_RATE_LIMIT_MAX: usize = 10;
const UNLOCK_RATE_WINDOW: Duration = Duration::from_secs(60);
const MAX_TRACKED_UNLOCK_IPS: usize = 4_096;

#[derive(Clone, Debug)]
pub struct SessionView {
    pub csrf: String,
    pub expires_at_ms: u64,
}

#[derive(Clone, Debug)]
pub struct ActionChallenge {
    pub token: String,
    pub kind: String,
    pub action: String,
    pub topic: String,
    pub channel: Option<String>,
    pub delivery_mode: Option<String>,
    pub message_ttl_seconds: Option<u64>,
    pub subject_uid: String,
    pub resource_version: String,
    pub subject_kind: String,
    pub owners: Vec<String>,
    pub confirmation: Option<String>,
    pub expires_at_ms: u64,
}

pub struct SessionStore {
    ttl: Duration,
    inner: Mutex<HashMap<String, Session>>,
    unlock_attempts: Mutex<HashMap<IpAddr, VecDeque<Instant>>>,
}

struct Session {
    csrf: String,
    expires_at_ms: u64,
    challenges: HashMap<String, ActionChallenge>,
}

impl SessionStore {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            inner: Mutex::new(HashMap::new()),
            unlock_attempts: Mutex::new(HashMap::new()),
        }
    }

    pub fn check_unlock_rate_limit(&self, peer_ip: IpAddr) -> bool {
        self.check_unlock_rate_limit_at(peer_ip, Instant::now())
    }

    fn check_unlock_rate_limit_at(&self, peer_ip: IpAddr, now: Instant) -> bool {
        let mut attempts = self
            .unlock_attempts
            .lock()
            .expect("unlock rate limiter lock poisoned");
        if attempts.len() >= MAX_TRACKED_UNLOCK_IPS && !attempts.contains_key(&peer_ip) {
            attempts.retain(|_, window| {
                while window
                    .front()
                    .is_some_and(|at| now.saturating_duration_since(*at) >= UNLOCK_RATE_WINDOW)
                {
                    window.pop_front();
                }
                !window.is_empty()
            });
            if attempts.len() >= MAX_TRACKED_UNLOCK_IPS {
                if let Some(oldest_ip) = attempts
                    .iter()
                    .min_by_key(|(_, window)| window.back().copied())
                    .map(|(ip, _)| *ip)
                {
                    attempts.remove(&oldest_ip);
                }
            }
        }
        let window = attempts.entry(peer_ip).or_default();
        while window
            .front()
            .is_some_and(|at| now.saturating_duration_since(*at) >= UNLOCK_RATE_WINDOW)
        {
            window.pop_front();
        }
        if window.len() >= UNLOCK_RATE_LIMIT_MAX {
            return false;
        }
        window.push_back(now);
        true
    }

    pub fn create(&self) -> Option<(String, SessionView)> {
        let mut sessions = self.inner.lock().expect("session lock poisoned");
        purge_expired(&mut sessions);
        if sessions.len() >= MAX_SESSIONS {
            return None;
        }
        let id = random_token(48);
        let view = SessionView {
            csrf: random_token(48),
            expires_at_ms: now_ms().saturating_add(self.ttl.as_millis() as u64),
        };
        sessions.insert(
            id.clone(),
            Session {
                csrf: view.csrf.clone(),
                expires_at_ms: view.expires_at_ms,
                challenges: HashMap::new(),
            },
        );
        Some((id, view))
    }

    pub fn get(&self, id: &str) -> Option<SessionView> {
        let mut sessions = self.inner.lock().expect("session lock poisoned");
        purge_expired(&mut sessions);
        sessions.get(id).map(|session| SessionView {
            csrf: session.csrf.clone(),
            expires_at_ms: session.expires_at_ms,
        })
    }

    pub fn remove(&self, id: &str) {
        self.inner.lock().expect("session lock poisoned").remove(id);
    }

    pub fn validate_csrf(&self, id: &str, csrf: &str) -> bool {
        self.get(id)
            .is_some_and(|session| constant_time_eq(session.csrf.as_bytes(), csrf.as_bytes()))
    }

    pub fn issue_challenge(
        &self,
        id: &str,
        mut challenge: ActionChallenge,
    ) -> Option<ActionChallenge> {
        let mut sessions = self.inner.lock().expect("session lock poisoned");
        purge_expired(&mut sessions);
        let session = sessions.get_mut(id)?;
        session
            .challenges
            .retain(|_, item| item.expires_at_ms > now_ms());
        if session.challenges.len() >= MAX_CHALLENGES_PER_SESSION {
            if let Some(oldest) = session
                .challenges
                .iter()
                .min_by_key(|(_, challenge)| challenge.expires_at_ms)
                .map(|(token, _)| token.clone())
            {
                session.challenges.remove(&oldest);
            }
        }
        challenge.token = random_token(48);
        session
            .challenges
            .insert(challenge.token.clone(), challenge.clone());
        Some(challenge)
    }

    pub fn take_challenge(&self, id: &str, token: &str) -> Option<ActionChallenge> {
        let mut sessions = self.inner.lock().expect("session lock poisoned");
        purge_expired(&mut sessions);
        sessions
            .get_mut(id)?
            .challenges
            .remove(token)
            .filter(|challenge| challenge.expires_at_ms > now_ms())
    }
}

fn purge_expired(sessions: &mut HashMap<String, Session>) {
    let now = now_ms();
    sessions.retain(|_, session| session.expires_at_ms > now);
}

use rustqueue_telemetry::constant_time_eq;
pub use rustqueue_telemetry::now_ms_u64 as now_ms;

fn random_token(length: usize) -> String {
    Alphanumeric.sample_string(&mut rand::thread_rng(), length)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_expiry_is_not_extended_by_reads() {
        let store = SessionStore::new(Duration::from_secs(60));
        let (id, original) = store.create().unwrap();
        assert_eq!(
            store.get(&id).unwrap().expires_at_ms,
            original.expires_at_ms
        );
        assert_eq!(
            store.get(&id).unwrap().expires_at_ms,
            original.expires_at_ms
        );
    }

    #[test]
    fn challenges_are_single_use() {
        let store = SessionStore::new(Duration::from_secs(60));
        let (id, _) = store.create().unwrap();
        let challenge = store
            .issue_challenge(
                &id,
                ActionChallenge {
                    token: String::new(),
                    kind: "topic".into(),
                    action: "delete".into(),
                    topic: "orders".into(),
                    channel: None,
                    delivery_mode: None,
                    message_ttl_seconds: None,
                    subject_uid: "uid".into(),
                    resource_version: "1".into(),
                    subject_kind: "topic".into(),
                    owners: vec!["broker-0".into()],
                    confirmation: Some("orders".into()),
                    expires_at_ms: now_ms() + 60_000,
                },
            )
            .unwrap();
        assert!(store.take_challenge(&id, &challenge.token).is_some());
        assert!(store.take_challenge(&id, &challenge.token).is_none());
    }

    #[test]
    fn sessions_and_challenges_are_bounded_without_evicting_active_sessions() {
        let store = SessionStore::new(Duration::from_secs(60));
        let (first_id, _) = store.create().unwrap();
        for _ in 1..MAX_SESSIONS {
            assert!(store.create().is_some());
        }
        for _ in 0..32 {
            assert!(
                store.create().is_none(),
                "full session store must reject new sessions rather than evicting live ones"
            );
        }
        assert_eq!(
            store.inner.lock().expect("session lock poisoned").len(),
            MAX_SESSIONS
        );
        assert!(
            store.get(&first_id).is_some(),
            "first active session must not be evicted"
        );

        let challenge_store = SessionStore::new(Duration::from_secs(60));
        let (id, _) = challenge_store.create().unwrap();
        for ordinal in 0..(MAX_CHALLENGES_PER_SESSION + 8) {
            challenge_store
                .issue_challenge(
                    &id,
                    ActionChallenge {
                        token: String::new(),
                        kind: "topic".into(),
                        action: "pause".into(),
                        topic: format!("topic-{ordinal}"),
                        channel: None,
                        delivery_mode: None,
                        message_ttl_seconds: None,
                        subject_uid: "uid".into(),
                        resource_version: "1".into(),
                        subject_kind: "topic".into(),
                        owners: vec!["broker-0".into()],
                        confirmation: None,
                        expires_at_ms: now_ms() + 60_000 + ordinal as u64,
                    },
                )
                .unwrap();
        }
        assert_eq!(
            challenge_store
                .inner
                .lock()
                .expect("session lock poisoned")
                .get(&id)
                .unwrap()
                .challenges
                .len(),
            MAX_CHALLENGES_PER_SESSION
        );
    }

    #[test]
    fn unlock_rate_limiter_enforces_per_ip_window() {
        let store = SessionStore::new(Duration::from_secs(60));
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        let start = Instant::now();
        for _ in 0..UNLOCK_RATE_LIMIT_MAX {
            assert!(store.check_unlock_rate_limit_at(ip, start));
        }
        assert!(!store.check_unlock_rate_limit_at(ip, start + Duration::from_secs(1)));
        assert!(store.check_unlock_rate_limit_at(ip, start + UNLOCK_RATE_WINDOW));
    }
}
