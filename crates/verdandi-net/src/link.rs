use std::future::Future;
use std::io::{Error, ErrorKind, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use snow::{Builder, HandshakeState, StatelessTransportState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::time::timeout;
use verdandi_core::keys::Keys;
use verdandi_node::Msg;

use crate::{decode, encode};

pub const MAX_FRAME: usize = 16 << 20;
const NOISE_MAX: usize = 65535;
const CHUNK: usize = NOISE_MAX - 16 - 1;
const HELLO_MAX: usize = 8 + ADDR_MAX;
pub(crate) const ADDR_MAX: usize = 255;
const KEY_MIN: usize = 32;
const IDLE: Duration = Duration::from_secs(5);
const WRITE: Duration = Duration::from_secs(5);
const PARAMS: &str = "Noise_NNpsk0_25519_ChaChaPoly_SHA256";
const LINK_LABEL: &[u8] = b"verdandi link v1";
pub(crate) const HELLO_LABEL: &[u8] = b"verdandi hello v1";

fn bad<E: Into<Box<dyn std::error::Error + Send + Sync>>>(e: E) -> Error {
    Error::new(ErrorKind::InvalidData, e)
}

pub fn key_ok(key: &[u8]) -> Result<()> {
    if key.len() < KEY_MIN {
        return Err(bad("cluster key under 32 bytes"));
    }
    Ok(())
}

pub(crate) fn handshake(label: &[u8], key: &[u8], initiator: bool) -> Result<HandshakeState> {
    let psk: [u8; 32] = Sha256::new()
        .chain_update(label)
        .chain_update(key)
        .finalize()
        .into();
    let builder = Builder::new(PARAMS.parse().map_err(bad)?)
        .prologue(label)
        .map_err(bad)?
        .psk(0, &psk)
        .map_err(bad)?;
    if initiator {
        builder.build_initiator()
    } else {
        builder.build_responder()
    }
    .map_err(bad)
}

async fn limit<T>(d: Duration, f: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(d, f)
        .await
        .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()))
}

async fn read_raw(stream: &mut OwnedReadHalf, buf: &mut [u8]) -> Result<usize> {
    let len = stream.read_u32().await? as usize;
    if len > NOISE_MAX {
        return Err(bad("noise message too large"));
    }
    stream.read_exact(&mut buf[..len]).await?;
    Ok(len)
}

async fn write_raw(stream: &mut OwnedWriteHalf, buf: &mut [u8], n: usize) -> Result<()> {
    buf[..4].copy_from_slice(&(n as u32).to_be_bytes());
    stream.write_all(&buf[..4 + n]).await
}

pub struct Reader {
    stream: OwnedReadHalf,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    wire: Vec<u8>,
    plain: Vec<u8>,
}

pub struct Writer {
    stream: OwnedWriteHalf,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    out: Vec<u8>,
    plain: Vec<u8>,
}

pub struct Link {
    rd: Reader,
    wr: Writer,
    peer: (u64, String),
}

enum Attempt {
    Refused(Error),
    Fatal(Error),
}

impl Attempt {
    fn error(self) -> Error {
        match self {
            Attempt::Refused(e) | Attempt::Fatal(e) => e,
        }
    }
}

impl Link {
    pub async fn connect(
        key: &[u8],
        addr: impl ToSocketAddrs,
        me: u64,
        my_addr: &str,
    ) -> Result<Link> {
        Self::connect_any(&Keys::single(key.to_vec()), addr, me, my_addr).await
    }

    pub async fn connect_any(
        keys: &Keys,
        addr: impl ToSocketAddrs,
        me: u64,
        my_addr: &str,
    ) -> Result<Link> {
        let mut refused = None;
        for key in keys.all() {
            let stream = TcpStream::connect(&addr).await?;
            match Self::dial(key, stream, me, my_addr).await {
                Ok(link) => return Ok(link),
                Err(Attempt::Refused(e)) => refused = Some(e),
                Err(Attempt::Fatal(e)) => return Err(e),
            }
        }
        Err(refused.unwrap_or_else(|| bad("no key in the ring")))
    }

    pub async fn accept(key: &[u8], stream: TcpStream, me: u64, my_addr: &str) -> Result<Link> {
        Self::accept_any(&Keys::single(key.to_vec()), stream, me, my_addr).await
    }

    pub async fn accept_any(
        keys: &Keys,
        stream: TcpStream,
        me: u64,
        my_addr: &str,
    ) -> Result<Link> {
        stream.set_nodelay(true)?;
        let mut rd = vec![0u8; NOISE_MAX];
        let mut wr = vec![0u8; 4 + NOISE_MAX];
        let (mut sr, sw) = stream.into_split();
        let n = read_raw(&mut sr, &mut rd).await?;
        let mut opened = None;
        for key in keys.all() {
            let mut hs = handshake(LINK_LABEL, key, false)?;
            if hs.read_message(&rd[..n], &mut wr[4..]).is_ok() {
                opened = Some(hs);
                break;
            }
        }
        let Some(hs) = opened else {
            return Err(bad("link key refused"));
        };
        Self::carry(hs, sr, sw, rd, wr, me, my_addr)
            .await
            .map_err(Attempt::error)
    }

    pub fn peer(&self) -> (u64, &str) {
        (self.peer.0, &self.peer.1)
    }

    pub fn split(self) -> (Reader, Writer) {
        (self.rd, self.wr)
    }

    pub async fn send(&mut self, msg: &Msg) -> Result<()> {
        self.wr.send_bytes(&encode(msg)).await
    }

    pub async fn recv(&mut self) -> Result<Msg> {
        decode(&self.rd.recv_bytes(MAX_FRAME).await?).map_err(bad)
    }

    async fn dial(
        key: &[u8],
        stream: TcpStream,
        me: u64,
        my_addr: &str,
    ) -> std::result::Result<Link, Attempt> {
        stream.set_nodelay(true).map_err(Attempt::Fatal)?;
        let hs = handshake(LINK_LABEL, key, true).map_err(Attempt::Refused)?;
        let (sr, sw) = stream.into_split();
        Self::carry(
            hs,
            sr,
            sw,
            vec![0u8; NOISE_MAX],
            vec![0u8; 4 + NOISE_MAX],
            me,
            my_addr,
        )
        .await
    }

    async fn carry(
        mut hs: HandshakeState,
        mut sr: OwnedReadHalf,
        mut sw: OwnedWriteHalf,
        mut rd: Vec<u8>,
        mut wr: Vec<u8>,
        me: u64,
        my_addr: &str,
    ) -> std::result::Result<Link, Attempt> {
        while !hs.is_handshake_finished() {
            if hs.is_my_turn() {
                let n = hs
                    .write_message(&[], &mut wr[4..])
                    .map_err(|e| Attempt::Refused(bad(e)))?;
                write_raw(&mut sw, &mut wr, n)
                    .await
                    .map_err(Attempt::Refused)?;
            } else {
                let n = read_raw(&mut sr, &mut rd).await.map_err(Attempt::Refused)?;
                hs.read_message(&rd[..n], &mut wr[4..])
                    .map_err(|e| Attempt::Refused(bad(e)))?;
            }
        }
        let noise = Arc::new(
            hs.into_stateless_transport_mode()
                .map_err(|e| Attempt::Fatal(bad(e)))?,
        );
        let mut link = Link {
            rd: Reader {
                stream: sr,
                noise: noise.clone(),
                nonce: 0,
                wire: rd,
                plain: vec![0u8; NOISE_MAX],
            },
            wr: Writer {
                stream: sw,
                noise,
                nonce: 0,
                out: wr,
                plain: Vec::with_capacity(CHUNK + 1),
            },
            peer: (0, String::new()),
        };
        if my_addr.len() > ADDR_MAX {
            return Err(Attempt::Fatal(bad("address too long")));
        }
        let mut hello = me.to_be_bytes().to_vec();
        hello.extend_from_slice(my_addr.as_bytes());
        link.wr.send_bytes(&hello).await.map_err(Attempt::Fatal)?;
        let hello = link
            .rd
            .recv_bytes(HELLO_MAX)
            .await
            .map_err(Attempt::Fatal)?;
        let (id, addr) = hello
            .split_first_chunk::<8>()
            .ok_or_else(|| Attempt::Fatal(bad("short hello")))?;
        let addr = String::from_utf8(addr.to_vec()).map_err(|e| Attempt::Fatal(bad(e)))?;
        if addr.len() > ADDR_MAX || addr.parse::<SocketAddr>().is_err() {
            return Err(Attempt::Fatal(bad("bad peer address")));
        }
        link.peer = (u64::from_be_bytes(*id), addr);
        Ok(link)
    }
}

impl Writer {
    pub async fn send_bytes(&mut self, data: &[u8]) -> Result<()> {
        if data.len() > MAX_FRAME {
            return Err(bad("frame too large"));
        }
        let mut rest = data;
        loop {
            let (head, tail) = rest.split_at(rest.len().min(CHUNK));
            self.plain.clear();
            self.plain.push(u8::from(!tail.is_empty()));
            self.plain.extend_from_slice(head);
            let n = self
                .noise
                .write_message(self.nonce, &self.plain, &mut self.out[4..])
                .map_err(bad)?;
            self.nonce += 1;
            limit(WRITE, write_raw(&mut self.stream, &mut self.out, n)).await?;
            if tail.is_empty() {
                return Ok(());
            }
            rest = tail;
        }
    }
}

impl Reader {
    pub async fn recv_bytes(&mut self, max: usize) -> Result<Vec<u8>> {
        let mut frame = Vec::new();
        loop {
            let n = limit(IDLE, read_raw(&mut self.stream, &mut self.wire)).await?;
            let m = self
                .noise
                .read_message(self.nonce, &self.wire[..n], &mut self.plain)
                .map_err(bad)?;
            self.nonce += 1;
            if m == 0 || self.plain[0] > 1 {
                return Err(bad("bad chunk"));
            }
            if frame.len() + m - 1 > max {
                return Err(bad("frame too large"));
            }
            frame.extend_from_slice(&self.plain[1..m]);
            if self.plain[0] == 0 {
                return Ok(frame);
            }
        }
    }
}
