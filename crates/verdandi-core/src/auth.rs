use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const PREFIX: &str = "vdq_pat_";
const INFO: &[u8] = b"verdandi admin";
const B32: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
const B64U: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Permission {
    Publish,
    Read,
    Consume,
    Manage,
    Destroy,
    Users,
    Tokens,
    Nodes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Pattern {
    Exact(String),
    Stem(String),
}

impl Pattern {
    pub fn parse(text: &str) -> Option<Pattern> {
        let (stem, is_stem) = match text.strip_suffix('*') {
            Some(stem) => (stem, true),
            None => (text, false),
        };
        if stem.is_empty() || stem.contains('*') {
            return None;
        }
        Some(if is_stem {
            Pattern::Stem(stem.to_owned())
        } else {
            Pattern::Exact(stem.to_owned())
        })
    }

    pub fn matches(&self, stream: &str) -> bool {
        match self {
            Pattern::Exact(name) => name == stream,
            Pattern::Stem(stem) => stream.starts_with(stem),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub permission: Permission,
    pub pattern: Pattern,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Role {
    pub name: String,
    pub grants: Vec<Grant>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    pub name: String,
    pub roles: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenRecord {
    pub id: String,
    pub secret_hash: [u8; 32],
    pub user: String,
    pub grants: Vec<Grant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Principal {
    Admin,
    User {
        user: String,
        role_grants: Vec<Grant>,
        token_grants: Vec<Grant>,
    },
}

impl Principal {
    pub fn resolve(
        users: &[User],
        roles: &[Role],
        tokens: &[TokenRecord],
        token: &str,
    ) -> Option<Principal> {
        let (id, secret) = parse(token)?;
        let record = tokens.iter().find(|r| r.id == id)?;
        if !digests_equal(&record.secret_hash, &hash_secret(&secret)) {
            return None;
        }
        if id == "admin" {
            return Some(Principal::Admin);
        }
        let user = users.iter().find(|u| u.name == record.user)?;
        let role_grants = user
            .roles
            .iter()
            .filter_map(|name| roles.iter().find(|r| &r.name == name))
            .flat_map(|r| r.grants.iter().cloned())
            .collect();
        Some(Principal::User {
            user: record.user.clone(),
            role_grants,
            token_grants: record.grants.clone(),
        })
    }

    pub fn allowed(&self, permission: Permission, stream: &str) -> bool {
        match self {
            Principal::Admin => true,
            Principal::User {
                role_grants,
                token_grants,
                ..
            } => {
                let allows = |grants: &[Grant]| {
                    grants
                        .iter()
                        .any(|g| g.permission == permission && g.pattern.matches(stream))
                };
                allows(role_grants) && (token_grants.is_empty() || allows(token_grants))
            }
        }
    }
}

pub fn parse(token: &str) -> Option<(&str, [u8; 24])> {
    let rest = token.strip_prefix(PREFIX)?;
    let (id, secret) = rest.split_once('_')?;
    let id_ok = match id.len() {
        16 => id
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')),
        _ => id == "admin",
    };
    if !id_ok {
        return None;
    }
    let secret = base32_decode(secret)?;
    Some((id, secret.try_into().ok()?))
}

pub fn format(id: &str, secret: &[u8; 24]) -> String {
    format!("{PREFIX}{id}_{}", base32_encode(secret))
}

pub fn admin_token(cluster_key: &[u8]) -> String {
    let mut secret = [0u8; 24];
    hkdf_sha256(cluster_key, INFO, &mut secret);
    format("admin", &secret)
}

pub fn hash_secret(secret: &[u8; 24]) -> [u8; 32] {
    Sha256::digest(secret).into()
}

pub fn digests_equal(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub fn hkdf_sha256(ikm: &[u8], info: &[u8], out: &mut [u8]) {
    assert!(out.len() <= 255 * 32, "the HKDF output is over 255 blocks");
    let mut mac = HmacSha256::new_from_slice(&[]).expect("an empty salt always fits");
    mac.update(ikm);
    let prk = mac.finalize().into_bytes();
    let mut block = [0u8; 32];
    let mut done = 0;
    let mut counter = 1u8;
    while done < out.len() {
        let mut mac = HmacSha256::new_from_slice(&prk).expect("a 32-byte prk always fits");
        if done > 0 {
            mac.update(&block);
        }
        mac.update(info);
        mac.update(&[counter]);
        block = mac.finalize().into_bytes().into();
        let n = (out.len() - done).min(32);
        out[done..done + n].copy_from_slice(&block[..n]);
        done += n;
        if done < out.len() {
            counter += 1;
        }
    }
}

pub fn base32_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for &byte in bytes {
        buf = (buf << 8) | u32::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(B32[(buf >> bits) as usize & 31] as char);
            buf &= (1 << bits) - 1;
        }
    }
    if bits > 0 {
        out.push(B32[(buf << (5 - bits)) as usize & 31] as char);
    }
    out
}

pub fn base32_decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() * 5 / 8);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for byte in text.bytes() {
        let value = B32.iter().position(|c| *c == byte)? as u32;
        buf = (buf << 5) | value;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    (buf == 0).then_some(out)
}

pub fn base64url_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let mut n = u32::from(chunk[0]) << 16;
        if let Some(&b) = chunk.get(1) {
            n |= u32::from(b) << 8;
        }
        if let Some(&b) = chunk.get(2) {
            n |= u32::from(b);
        }
        out.push(B64U[(n >> 18) as usize] as char);
        out.push(B64U[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64U[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(B64U[n as usize & 63] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_digest_comparison_folds_every_byte() {
        let base = [0x5au8; 32];
        assert!(digests_equal(&base, &base));
        for index in 0..32 {
            let mut other = base;
            other[index] ^= 1;
            assert!(!digests_equal(&other, &base), "a at {index}");
            assert!(!digests_equal(&base, &other), "b at {index}");
        }
    }

    #[test]
    fn an_hkdf_output_at_the_block_cap_is_accepted() {
        let ikm = [0x42u8; 32];
        let mut block = [0u8; 32];
        hkdf_sha256(&ikm, b"cap", &mut block);
        let mut out = [0u8; 255 * 32];
        hkdf_sha256(&ikm, b"cap", &mut out);
        assert_eq!(out.len(), 8_160);
        assert_eq!(out[..32], block);
        assert_ne!(out[..32], out[32..64]);
    }

    #[test]
    #[should_panic(expected = "255 blocks")]
    fn an_hkdf_output_one_byte_over_the_block_cap_is_refused() {
        let mut out = [0u8; 255 * 32 + 1];
        hkdf_sha256(&[0x42u8; 32], b"cap", &mut out);
    }
}
