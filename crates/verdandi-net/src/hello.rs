use std::io::{Error, ErrorKind, Result};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use verdandi_core::keys::Keys;

use crate::link::{ADDR_MAX, HELLO_LABEL, handshake};

pub const HELLO_MAX: usize = 1024;
pub const MEMBERS_MAX: usize = 64;
const REPLY_MAX: usize = 16 * 1024;

pub const WIRE_VERSION: u8 = 2;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub node: u64,
    pub addr: String,
    pub incarnation: u64,
    pub sent_ms: u64,
    pub cluster: Option<ClusterId>,
}

pub type ClusterId = (u64, u64);

pub type Members = Vec<(u64, String, bool)>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    pub cluster: Option<ClusterId>,
    pub members: Members,
}

fn bad<E: Into<Box<dyn std::error::Error + Send + Sync>>>(e: E) -> Error {
    Error::new(ErrorKind::InvalidData, e)
}

fn seal_of_version<T: Serialize>(key: &[u8], value: &T, version: Option<u8>) -> Result<Vec<u8>> {
    let mut payload = postcard::to_allocvec(value).map_err(bad)?;
    if let Some(version) = version {
        payload.push(version);
    }
    let mut hs = handshake(HELLO_LABEL, key, true)?;
    let mut out = vec![0u8; payload.len() + 80];
    let n = hs.write_message(&payload, &mut out).map_err(bad)?;
    out.truncate(n);
    Ok(out)
}

fn seal_of<T: Serialize>(key: &[u8], value: &T) -> Result<Vec<u8>> {
    seal_of_version(key, value, Some(WIRE_VERSION))
}

fn open_of_version<T: DeserializeOwned>(key: &[u8], bytes: &[u8], max: usize) -> Result<(T, u8)> {
    if bytes.len() > max {
        return Err(bad("hello too large"));
    }
    let mut hs = handshake(HELLO_LABEL, key, false)?;
    let mut out = vec![0u8; max];
    let n = hs.read_message(bytes, &mut out).map_err(bad)?;
    let plaintext = &out[..n];
    let (value, rest) = postcard::take_from_bytes::<T>(plaintext).map_err(bad)?;
    let version = match rest {
        [] => 1,
        [version] => *version,
        _ => return Err(bad("trailing bytes after hello")),
    };
    Ok((value, version))
}

fn open_of<T: DeserializeOwned>(key: &[u8], bytes: &[u8], max: usize) -> Result<T> {
    open_of_version(key, bytes, max).map(|(value, _)| value)
}

fn open_any_key_versioned_of<'a, T: DeserializeOwned>(
    keys: &'a Keys,
    bytes: &[u8],
    max: usize,
) -> Result<(T, u8, &'a [u8])> {
    let mut refused = None;
    for key in keys.all() {
        match open_of_version(key, bytes, max) {
            Ok((value, version)) => return Ok((value, version, key)),
            Err(e) => refused = Some(e),
        }
    }
    Err(refused.unwrap_or_else(|| bad("no key in the ring")))
}

fn open_any_versioned_of<T: DeserializeOwned>(
    keys: &Keys,
    bytes: &[u8],
    max: usize,
) -> Result<(T, u8)> {
    open_any_key_versioned_of(keys, bytes, max).map(|(value, version, _)| (value, version))
}

pub fn seal(key: &[u8], hello: &Hello) -> Result<Vec<u8>> {
    if hello.addr.len() > ADDR_MAX {
        return Err(bad("address too long"));
    }
    seal_of(key, hello)
}

pub fn open(key: &[u8], bytes: &[u8]) -> Result<Hello> {
    let hello: Hello = open_of(key, bytes, HELLO_MAX)?;
    if hello.addr.len() > ADDR_MAX {
        return Err(bad("address too long"));
    }
    Ok(hello)
}

pub fn open_any(keys: &Keys, bytes: &[u8]) -> Result<Hello> {
    open_any_with_key(keys, bytes).map(|(hello, _)| hello)
}

pub fn open_any_versioned<'a>(keys: &'a Keys, bytes: &[u8]) -> Result<(Hello, u8, &'a [u8])> {
    let (hello, version, key) = open_any_key_versioned_of::<Hello>(keys, bytes, HELLO_MAX)?;
    if hello.addr.len() > ADDR_MAX {
        return Err(bad("address too long"));
    }
    Ok((hello, version, key))
}

pub fn open_any_with_key<'a>(keys: &'a Keys, bytes: &[u8]) -> Result<(Hello, &'a [u8])> {
    open_any_versioned(keys, bytes).map(|(hello, _, key)| (hello, key))
}

pub fn seal_members(key: &[u8], reply: &Reply) -> Result<Vec<u8>> {
    let members = &reply.members;
    if members.len() > MEMBERS_MAX || members.iter().any(|m| m.1.len() > ADDR_MAX) {
        return Err(bad("member list too large"));
    }
    seal_of(key, reply)
}

pub fn open_members(key: &[u8], bytes: &[u8]) -> Result<Reply> {
    open_members_any(&Keys::single(key.to_vec()), bytes)
}

pub fn open_members_any(keys: &Keys, bytes: &[u8]) -> Result<Reply> {
    open_members_versioned(keys, bytes).map(|(reply, _)| reply)
}

pub fn open_members_versioned(keys: &Keys, bytes: &[u8]) -> Result<(Reply, u8)> {
    let (reply, version) = open_any_versioned_of::<Reply>(keys, bytes, REPLY_MAX)?;
    let members = &reply.members;
    if members.len() > MEMBERS_MAX || members.iter().any(|m| m.1.len() > ADDR_MAX) {
        return Err(bad("member list too large"));
    }
    Ok((reply, version))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Hello {
        Hello {
            node: 7,
            addr: "127.0.0.1:7000".to_string(),
            incarnation: 3,
            sent_ms: 1_700_000_000_000,
            cluster: Some((1, 2)),
        }
    }

    fn sample_reply() -> Reply {
        Reply {
            cluster: Some((1, 2)),
            members: vec![(7, "127.0.0.1:7000".to_string(), true)],
        }
    }

    fn ring(key: &[u8]) -> Keys {
        Keys::single(key.to_vec())
    }

    #[test]
    fn the_wire_version_round_trips() {
        let key = b"key";
        let hello = sample();
        let sealed = seal(key, &hello).unwrap();
        let (decoded, version, _) = open_any_versioned(&ring(key), &sealed).unwrap();
        assert_eq!(decoded, hello);
        assert_eq!(version, WIRE_VERSION);
        let reply = sample_reply();
        let sealed = seal_members(key, &reply).unwrap();
        let (decoded, version) = open_members_versioned(&ring(key), &sealed).unwrap();
        assert_eq!(decoded, reply);
        assert_eq!(version, WIRE_VERSION);
    }

    #[test]
    fn an_old_payload_without_the_marker_reads_as_version_one() {
        let key = b"key";
        let hello = sample();
        let sealed = seal_of_version(key, &hello, None).unwrap();
        let (decoded, version, _) = open_any_versioned(&ring(key), &sealed).unwrap();
        assert_eq!(decoded, hello);
        assert_eq!(version, 1);
    }

    #[test]
    fn an_old_decoder_still_reads_the_new_payload() {
        let key = b"key";
        let hello = sample();
        let sealed = seal(key, &hello).unwrap();
        let mut hs = handshake(HELLO_LABEL, key, false).unwrap();
        let mut out = vec![0u8; HELLO_MAX];
        let n = hs.read_message(&sealed, &mut out).unwrap();
        let decoded: Hello = postcard::from_bytes(&out[..n]).unwrap();
        assert_eq!(decoded, hello);
    }

    #[test]
    fn a_two_byte_trailer_is_refused() {
        let key = b"key";
        let hello = sample();
        let mut payload = postcard::to_allocvec(&hello).unwrap();
        payload.extend_from_slice(&[WIRE_VERSION, WIRE_VERSION]);
        let mut hs = handshake(HELLO_LABEL, key, true).unwrap();
        let mut out = vec![0u8; payload.len() + 80];
        let n = hs.write_message(&payload, &mut out).unwrap();
        assert!(open_any_versioned(&ring(key), &out[..n]).is_err());
    }
}
