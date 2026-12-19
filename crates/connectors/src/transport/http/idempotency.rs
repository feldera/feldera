//! Idempotency keys of `/ingress` requests.
//!
//! A client that gets no clear answer to an `/ingress` request (a timeout, a
//! lost connection, a 503 from the API server) cannot tell if the pipeline
//! applied the data. When the request carries an `Idempotency-Key` header, the
//! client can send it again with the same key: the endpoint applies the data
//! of a key at most once, and answers the second request with the outcome of
//! the first.
//!
//! The endpoint pushes the data of a request with a key as one queue entry at
//! the end of the body, so the circuit gets all of the data or none of it.  A
//! request that fails before the end frees its key, and a retry applies the
//! data.

use crate::ParseError;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use xxhash_rust::xxh3::Xxh3Default;

/// The name of the request header that holds the key.
pub(crate) const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";

/// The longest key, in bytes.
pub(crate) const MAX_KEY_LEN: usize = 255;

/// How long an endpoint keeps the outcome of a request.
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

/// The most outcomes that an endpoint keeps. When there are more, the oldest
/// go first.
const MAX_KEYS: usize = 100_000;

/// The value of an `Idempotency-Key` header.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct IdempotencyKey(Arc<str>);

impl IdempotencyKey {
    /// Parses a header value: 1 to [MAX_KEY_LEN] visible ASCII characters.
    /// Double quotes around the value, as in an RFC 8941 string, are not
    /// part of the key.
    pub(crate) fn parse(value: &[u8]) -> Result<Self, String> {
        let value = match value {
            [b'"', inner @ .., b'"'] => inner,
            _ => value,
        };
        if value.is_empty() || value.len() > MAX_KEY_LEN {
            return Err(format!(
                "'{IDEMPOTENCY_KEY_HEADER}' must have 1 to {MAX_KEY_LEN} characters"
            ));
        }
        if !value.iter().all(|c| c.is_ascii_graphic() || *c == b' ') {
            return Err(format!(
                "'{IDEMPOTENCY_KEY_HEADER}' must hold only visible ASCII characters"
            ));
        }
        // All the bytes are ASCII, so this cannot fail.
        Ok(Self(Arc::from(std::str::from_utf8(value).unwrap())))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The outcome of a request with a key, which the endpoint applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Outcome {
    /// The [Fingerprint] of the request.
    pub(crate) fingerprint: u64,
    /// The number of parse errors, and the first of them, as the answer to
    /// the request reported them.
    pub(crate) num_errors: usize,
    pub(crate) errors: Vec<ParseError>,
}

/// A hash of the data of a request, to see whether a second request with the
/// same key has the same data.
pub(crate) struct Fingerprint(Xxh3Default);

impl Fingerprint {
    /// Starts the fingerprint of a request with `connector_metadata`.
    pub(crate) fn new(connector_metadata: Option<&str>) -> Self {
        let mut hasher = Xxh3Default::new();
        match connector_metadata {
            None => hasher.update(&[0]),
            Some(json) => {
                hasher.update(&[1]);
                hasher.update(&(json.len() as u64).to_le_bytes());
                hasher.update(json.as_bytes());
            }
        }
        Self(hasher)
    }

    /// Adds bytes of the body. The result does not depend on how the body is
    /// divided into calls.
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    pub(crate) fn finish(&self) -> u64 {
        self.0.digest()
    }
}

enum Entry {
    /// A request with the key is running.
    InProgress,
    Done(Outcome),
}

/// The keys of the requests to one endpoint.
pub(crate) struct IdempotencyKeys {
    entries: HashMap<IdempotencyKey, Entry>,
    /// The keys of the [Entry::Done] entries, oldest first, with the time
    /// each request ended.
    done: VecDeque<(Instant, IdempotencyKey)>,
    retention: Duration,
    max_keys: usize,
}

impl Default for IdempotencyKeys {
    fn default() -> Self {
        Self::with_limits(RETENTION, MAX_KEYS)
    }
}

/// What a request should do with its key.
pub(crate) enum Claim {
    /// No other request has the key. The caller runs the request.
    New(KeyClaim),
    /// Another request with the key is running.
    InProgress,
    /// A request with the key ended earlier.
    Done(Outcome),
}

impl IdempotencyKeys {
    pub(crate) fn with_limits(retention: Duration, max_keys: usize) -> Self {
        Self {
            entries: HashMap::new(),
            done: VecDeque::new(),
            retention,
            max_keys,
        }
    }

    /// Claims `key` for a request at time `now`.
    pub(crate) fn claim(this: &Arc<Mutex<Self>>, key: &IdempotencyKey, now: Instant) -> Claim {
        let mut keys = this.lock().unwrap();
        keys.expire(now);
        match keys.entries.get(key) {
            Some(Entry::InProgress) => Claim::InProgress,
            Some(Entry::Done(outcome)) => Claim::Done(outcome.clone()),
            None => {
                keys.entries.insert(key.clone(), Entry::InProgress);
                Claim::New(KeyClaim {
                    keys: Some(this.clone()),
                    key: key.clone(),
                })
            }
        }
    }

    /// Forgets outcomes that are too old, and the oldest outcomes while there
    /// are too many.
    fn expire(&mut self, now: Instant) {
        while let Some((ended, key)) = self.done.front() {
            if self.done.len() <= self.max_keys && now.duration_since(*ended) < self.retention {
                break;
            }
            self.entries.remove(key);
            self.done.pop_front();
        }
    }

    fn finish(&mut self, key: &IdempotencyKey, outcome: Option<Outcome>, now: Instant) {
        match outcome {
            Some(outcome) => {
                self.entries.insert(key.clone(), Entry::Done(outcome));
                self.done.push_back((now, key.clone()));
                self.expire(now);
            }
            None => {
                self.entries.remove(key);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

/// The claim of a request on its key.
///
/// The claim ends with [KeyClaim::finish] when the request pushed its data.
/// Dropping the claim without that, because the request failed or because
/// actix dropped the request handler, forgets the key, so that a retry can
/// apply the data.
pub(crate) struct KeyClaim {
    /// `None` after the claim finished.
    keys: Option<Arc<Mutex<IdempotencyKeys>>>,
    key: IdempotencyKey,
}

impl KeyClaim {
    /// Records the outcome of the request, which pushed its data.
    pub(crate) fn finish(mut self, outcome: Outcome) {
        self.finish_at(Some(outcome), Instant::now());
    }

    fn finish_at(&mut self, outcome: Option<Outcome>, now: Instant) {
        // `drop` calls this again after `finish`, and then finds `None`.
        if let Some(keys) = self.keys.take() {
            keys.lock().unwrap().finish(&self.key, outcome, now);
        }
    }
}

impl Drop for KeyClaim {
    fn drop(&mut self) {
        self.finish_at(None, Instant::now());
    }
}

#[cfg(test)]
mod test {
    use super::{Claim, IdempotencyKey, IdempotencyKeys, Outcome};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    fn key(s: &str) -> IdempotencyKey {
        IdempotencyKey::parse(s.as_bytes()).unwrap()
    }

    fn applied(fingerprint: u64) -> Outcome {
        Outcome {
            fingerprint,
            num_errors: 0,
            errors: Vec::new(),
        }
    }

    fn fingerprint_of(claim: Claim) -> Option<u64> {
        match claim {
            Claim::Done(Outcome { fingerprint, .. }) => Some(fingerprint),
            _ => None,
        }
    }

    #[test]
    fn key_syntax() {
        assert_eq!(key("\"abc\"").as_str(), "abc");
        assert_eq!(key("a b").as_str(), "a b");
        assert!(IdempotencyKey::parse(b"").is_err());
        assert!(IdempotencyKey::parse(b"\"\"").is_err());
        assert!(IdempotencyKey::parse(&[b'x'; 255]).is_ok());
        assert!(IdempotencyKey::parse(&[b'x'; 256]).is_err());
        assert!(IdempotencyKey::parse(b"tab\there").is_err());
        assert!(IdempotencyKey::parse("ü".as_bytes()).is_err());
    }

    /// A claim that ends with an outcome keeps it; one that is dropped
    /// forgets the key.
    #[test]
    fn claim_outcomes() {
        let keys = Arc::new(Mutex::new(IdempotencyKeys::default()));
        let now = Instant::now();

        let Claim::New(claim) = IdempotencyKeys::claim(&keys, &key("a"), now) else {
            panic!()
        };
        claim.finish(applied(7));
        assert_eq!(
            fingerprint_of(IdempotencyKeys::claim(&keys, &key("a"), now)),
            Some(7)
        );

        let Claim::New(claim) = IdempotencyKeys::claim(&keys, &key("b"), now) else {
            panic!()
        };
        drop(claim);
        assert!(matches!(
            IdempotencyKeys::claim(&keys, &key("b"), now),
            Claim::New(_)
        ));
    }

    /// A second request finds the key in progress while the first runs, and
    /// its outcome after it ends.
    #[test]
    fn in_progress_until_finished() {
        let keys = Arc::new(Mutex::new(IdempotencyKeys::default()));
        let now = Instant::now();
        let Claim::New(claim) = IdempotencyKeys::claim(&keys, &key("a"), now) else {
            panic!()
        };
        assert!(matches!(
            IdempotencyKeys::claim(&keys, &key("a"), now),
            Claim::InProgress
        ));
        claim.finish(applied(1));
        assert_eq!(
            fingerprint_of(IdempotencyKeys::claim(&keys, &key("a"), now)),
            Some(1)
        );
    }

    #[test]
    fn outcomes_expire() {
        let keys = Arc::new(Mutex::new(IdempotencyKeys::with_limits(
            Duration::from_secs(10),
            2,
        )));
        let start = Instant::now();
        for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
            let Claim::New(mut claim) = IdempotencyKeys::claim(&keys, &key(name), start) else {
                panic!()
            };
            claim.finish_at(
                Some(applied(i as u64)),
                start + Duration::from_secs(i as u64),
            );
            drop(claim);
        }
        // There can be only two, so the oldest went first.
        assert_eq!(keys.lock().unwrap().len(), 2);
        let later = start + Duration::from_secs(3);
        assert!(matches!(
            IdempotencyKeys::claim(&keys, &key("a"), later),
            Claim::New(_)
        ));
        assert_eq!(
            fingerprint_of(IdempotencyKeys::claim(&keys, &key("c"), later)),
            Some(2)
        );
        // "b" ended at 1 s and "c" at 2 s, so at 11.5 s only "c" is left.
        let much_later = start + Duration::from_millis(11_500);
        assert!(matches!(
            IdempotencyKeys::claim(&keys, &key("b"), much_later),
            Claim::New(_)
        ));
        assert_eq!(
            fingerprint_of(IdempotencyKeys::claim(&keys, &key("c"), much_later)),
            Some(2)
        );
    }
}
