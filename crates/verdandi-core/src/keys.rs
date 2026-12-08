use sha2::{Digest, Sha256};

#[derive(Clone, PartialEq, Eq)]
pub struct Keys {
    pub current: Vec<u8>,
    pub next: Option<Vec<u8>>,
}

impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keys")
            .field("current", &fingerprint(&self.current))
            .field("next", &self.next.as_deref().map(fingerprint))
            .finish()
    }
}

impl Keys {
    pub fn single(current: Vec<u8>) -> Keys {
        Keys {
            current,
            next: None,
        }
    }

    pub fn new(current: Vec<u8>, next: Option<Vec<u8>>) -> Result<Keys, &'static str> {
        if next.as_deref() == Some(current.as_slice()) {
            return Err("next cluster key equals the current key");
        }
        Ok(Keys { current, next })
    }

    pub fn all(&self) -> impl Iterator<Item = &[u8]> {
        std::iter::once(self.current.as_slice()).chain(self.next.as_deref())
    }

    pub fn accepts(&self, key: &[u8]) -> bool {
        self.current.as_slice() == key || self.next.as_deref() == Some(key)
    }
}

pub fn fingerprint(key: &[u8]) -> String {
    let digest = Sha256::digest(key);
    let prefix = u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"));
    format!("{prefix:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> Vec<u8> {
        vec![byte; 32]
    }

    #[test]
    fn a_fingerprint_is_stable() {
        assert_eq!(fingerprint(b"cluster key"), fingerprint(b"cluster key"));
    }

    #[test]
    fn different_keys_have_different_fingerprints() {
        assert_ne!(fingerprint(b"cluster key"), fingerprint(b"other key"));
    }

    #[test]
    fn a_fingerprint_is_16_lowercase_hex() {
        let fp = fingerprint(b"cluster key");
        assert_eq!(fp.len(), 16);
        assert!(
            fp.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "{fp}"
        );
    }

    #[test]
    fn accepts_the_current_the_next_and_refuses_a_third() {
        let keys = Keys::new(key(1), Some(key(2))).unwrap();
        assert!(keys.accepts(&key(1)));
        assert!(keys.accepts(&key(2)));
        assert!(!keys.accepts(&key(3)));
    }

    #[test]
    fn all_yields_current_then_next() {
        let keys = Keys::new(key(1), Some(key(2))).unwrap();
        assert_eq!(
            keys.all().collect::<Vec<_>>(),
            [key(1).as_slice(), key(2).as_slice()]
        );
        let single = Keys::single(key(1));
        assert_eq!(single.all().collect::<Vec<_>>(), [key(1).as_slice()]);
    }

    #[test]
    fn new_rejects_a_next_equal_to_current() {
        assert!(Keys::new(key(1), Some(key(1))).is_err());
    }

    #[test]
    fn single_has_no_next() {
        assert_eq!(Keys::single(key(1)).next, None);
    }
}
