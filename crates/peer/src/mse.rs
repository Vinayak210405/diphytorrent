//! Protocol encryption: Message Stream Encryption (MSE), a.k.a. PE.
//!
//! Some peers only accept encrypted connections, and some networks throttle
//! traffic that looks like BitTorrent. MSE hides the protocol:
//!
//! ```text
//! 1 A->B: Ya, PadA                          Diffie-Hellman public key + 0-512 random bytes
//! 2 B->A: Yb, PadB
//! 3 A->B: HASH('req1', S), HASH('req2', SKEY) xor HASH('req3', S),
//!         ENCRYPT(VC, crypto_provide, len(PadC), PadC, len(IA)), ENCRYPT(IA)
//! 4 B->A: ENCRYPT(VC, crypto_select, len(PadD), PadD), ENCRYPT2(payload)
//! 5 A->B: ENCRYPT2(payload)
//! ```
//!
//! - S: the Diffie-Hellman shared secret (768-bit prime, generator 2).
//! - SKEY: the info hash. B learns which torrent A wants from the `req2`
//!   hash without the info hash ever crossing the wire.
//! - ENCRYPT: RC4 keyed with SHA-1("keyA" | S | SKEY) from A, ("keyB" ...)
//!   from B, first 1024 keystream bytes discarded.
//! - VC: 8 zero bytes; finding it (encrypted) tells A where B's random
//!   padding ends. B finds the end of PadA by searching for HASH('req1', S).
//! - crypto_select: RC4 (the stream stays encrypted) or plaintext (only the
//!   handshake was hidden).
//!
//! It's obfuscation, not real security (RC4, unauthenticated DH), which is
//! all it was designed for. After the handshake, [`MseStream`] encrypts and
//! decrypts transparently, so the BitTorrent protocol runs over it
//! unchanged.

use num_bigint::BigUint;
use sha1::{Digest, Sha1};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

use crate::conn::connect_tcp;
use crate::error::PeerError;
use crate::handshake::PROTOCOL;

/// The 768-bit MSE prime (it's the Oakley group 1 prime).
const P_HEX: &str = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
pub const CRYPTO_PLAINTEXT: u32 = 0x01;
pub const CRYPTO_RC4: u32 = 0x02;
/// Most random padding either side may send (PadA/PadB/PadC/PadD).
pub const MAX_PAD: usize = 512;
const KEY_LEN: usize = 96;
const VC: [u8; 8] = [0; 8];

/// How we use encryption.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Encryption {
    /// Plain BitTorrent only (incoming encrypted connections are refused).
    Off,
    /// Try encrypted first when we dial (falling back to plaintext if the
    /// peer doesn't do MSE); accept both kinds of incoming connection.
    #[default]
    Prefer,
    /// Encrypted (RC4) connections only, both ways.
    Require,
}

fn prime() -> &'static BigUint {
    static P: OnceLock<BigUint> = OnceLock::new();
    P.get_or_init(|| BigUint::parse_bytes(P_HEX.as_bytes(), 16).expect("valid prime"))
}

fn to_key_bytes(n: &BigUint) -> [u8; KEY_LEN] {
    let b = n.to_bytes_be();
    let mut out = [0u8; KEY_LEN];
    out[KEY_LEN - b.len()..].copy_from_slice(&b);
    out
}

fn random_bytes(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    getrandom::fill(&mut v).expect("OS random number generator failed");
    v
}

fn random_pad() -> Vec<u8> {
    let mut b = [0u8; 2];
    getrandom::fill(&mut b).expect("OS random number generator failed");
    random_bytes(u16::from_le_bytes(b) as usize % (MAX_PAD + 1))
}

/// One side of the Diffie-Hellman exchange.
pub struct KeyPair {
    private: BigUint,
    pub public: [u8; KEY_LEN],
}

impl KeyPair {
    pub fn generate() -> KeyPair {
        // 160 random bits: what the spec recommends.
        let private = BigUint::from_bytes_be(&random_bytes(20));
        let public = to_key_bytes(&BigUint::from(2u32).modpow(&private, prime()));
        KeyPair { private, public }
    }

    /// The shared secret S, from the other side's public key. Rejects
    /// degenerate keys (0, 1, P-1, >= P) that would make S guessable.
    pub fn shared_secret(&self, their_public: &[u8]) -> Result<[u8; KEY_LEN], PeerError> {
        let y = BigUint::from_bytes_be(their_public);
        let p = prime();
        let one = BigUint::from(1u32);
        if y <= one || y >= p - &one {
            return Err(PeerError::Encryption("invalid Diffie-Hellman key".into()));
        }
        Ok(to_key_bytes(&y.modpow(&self.private, p)))
    }
}

fn sha1(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

/// RC4, the MSE stream cipher.
#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    pub fn new(key: &[u8]) -> Rc4 {
        let mut s = [0u8; 256];
        for (i, v) in s.iter_mut().enumerate() {
            *v = i as u8;
        }
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        Rc4 { s, i: 0, j: 0 }
    }

    /// Encrypt or decrypt (the same operation) in place.
    pub fn apply(&mut self, data: &mut [u8]) {
        for b in data {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            let k =
                self.s[(self.s[self.i as usize].wrapping_add(self.s[self.j as usize])) as usize];
            *b ^= k;
        }
    }

    /// MSE's key setup: SHA-1(name | S | SKEY), first 1024 bytes discarded.
    fn for_mse(name: &[u8; 4], secret: &[u8], skey: &[u8; 20]) -> Rc4 {
        let mut r = Rc4::new(&sha1(&[name, secret, skey]));
        r.apply(&mut [0u8; 1024]);
        r
    }
}

// ---- the stream -----------------------------------------------------------------

/// A connection after the MSE handshake (or a plain one): reads are
/// decrypted and writes encrypted if RC4 was selected.
pub struct MseStream<S> {
    inner: S,
    dec: Option<Rc4>,
    enc: Option<Rc4>,
    /// Plaintext already received during the handshake, served first.
    pending: Vec<u8>,
    pending_pos: usize,
    /// Encrypted bytes accepted by `poll_write` but not yet written.
    out: Vec<u8>,
    out_pos: usize,
    /// The handshake used MSE (whether or not the stream is RC4).
    obfuscated: bool,
}

impl<S> MseStream<S> {
    /// No encryption at all.
    pub fn plain(inner: S) -> Self {
        Self::plain_with(inner, Vec::new())
    }

    /// No encryption; `already_read` are bytes read off the stream before
    /// deciding that (they'll be read again first).
    pub fn plain_with(inner: S, already_read: Vec<u8>) -> Self {
        MseStream {
            inner,
            dec: None,
            enc: None,
            pending: already_read,
            pending_pos: 0,
            out: Vec::new(),
            out_pos: 0,
            obfuscated: false,
        }
    }

    /// Is the payload RC4-encrypted?
    pub fn is_encrypted(&self) -> bool {
        self.enc.is_some()
    }

    /// Did the connection start with an MSE handshake?
    pub fn is_obfuscated(&self) -> bool {
        self.obfuscated
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for MseStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        if me.pending_pos < me.pending.len() {
            let n = buf.remaining().min(me.pending.len() - me.pending_pos);
            buf.put_slice(&me.pending[me.pending_pos..me.pending_pos + n]);
            me.pending_pos += n;
            if me.pending_pos == me.pending.len() {
                me.pending = Vec::new();
                me.pending_pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut me.inner).poll_read(cx, buf))?;
        if let Some(dec) = &mut me.dec {
            dec.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> MseStream<S> {
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.out_pos < self.out.len() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.out[self.out_pos..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.out_pos += n;
        }
        self.out.clear();
        self.out_pos = 0;
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MseStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        if me.enc.is_none() {
            return Pin::new(&mut me.inner).poll_write(cx, buf);
        }
        // Encrypted: the cipher advances as bytes are accepted, so accept
        // a whole buffer only once the previous one is fully written.
        ready!(me.poll_drain(cx))?;
        me.out.extend_from_slice(buf);
        if let Some(enc) = &mut me.enc {
            enc.apply(&mut me.out);
        }
        match me.poll_drain(cx) {
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            _ => Poll::Ready(Ok(buf.len())), // the rest goes out on flush
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.poll_drain(cx))?;
        Pin::new(&mut me.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.poll_drain(cx))?;
        Pin::new(&mut me.inner).poll_shutdown(cx)
    }
}

// ---- handshake ------------------------------------------------------------------

fn fail(why: &str) -> PeerError {
    PeerError::Encryption(why.to_string())
}

/// Read until `buf` holds at least `n` bytes.
async fn fill<S: AsyncRead + Unpin>(
    s: &mut S,
    buf: &mut Vec<u8>,
    n: usize,
) -> Result<(), PeerError> {
    let mut tmp = [0u8; 2048];
    while buf.len() < n {
        let got = s.read(&mut tmp).await?;
        if got == 0 {
            return Err(PeerError::Closed);
        }
        buf.extend_from_slice(&tmp[..got]);
    }
    Ok(())
}

/// Find `pat` in `buf[start..]`, reading more as needed, giving up once the
/// pattern can't start within `MAX_PAD` bytes of `start`. Returns the index
/// just past the pattern.
async fn sync_on<S: AsyncRead + Unpin>(
    s: &mut S,
    buf: &mut Vec<u8>,
    start: usize,
    pat: &[u8],
) -> Result<usize, PeerError> {
    let limit = start + MAX_PAD + pat.len();
    loop {
        if let Some(i) = buf[start..].windows(pat.len()).position(|w| w == pat) {
            if start + i + pat.len() <= limit {
                return Ok(start + i + pat.len());
            }
        }
        if buf.len() >= limit {
            return Err(fail("couldn't find the end of the padding"));
        }
        let want = buf.len() + 1;
        fill(s, buf, want).await?;
    }
}

fn select(provided: u32, allowed: u32) -> Option<u32> {
    let both = provided & allowed;
    if both & CRYPTO_RC4 != 0 {
        Some(CRYPTO_RC4)
    } else if both & CRYPTO_PLAINTEXT != 0 {
        Some(CRYPTO_PLAINTEXT)
    } else {
        None
    }
}

/// The MSE handshake as the side that dialled (A). `provide`: which of
/// `CRYPTO_RC4` / `CRYPTO_PLAINTEXT` we accept. `initial` is sent inside the
/// handshake (it may be empty).
pub async fn initiate<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    info_hash: &[u8; 20],
    provide: u32,
    initial: &[u8],
) -> Result<MseStream<S>, PeerError> {
    let keys = KeyPair::generate();
    let mut first = keys.public.to_vec();
    first.extend_from_slice(&random_pad());
    s.write_all(&first).await?;
    s.flush().await?;

    // Yb. A peer that doesn't do MSE either closes, or answers with its
    // own plaintext handshake: spot that early instead of waiting.
    let mut buf = Vec::new();
    fill(&mut s, &mut buf, 20).await?;
    if buf[0] == 19 && &buf[1..20] == PROTOCOL {
        return Err(fail("peer answered in plaintext"));
    }
    fill(&mut s, &mut buf, KEY_LEN).await?;
    let secret = keys.shared_secret(&buf[..KEY_LEN])?;
    drop(keys);

    let mut enc = Rc4::for_mse(b"keyA", &secret, info_hash);
    let mut dec = Rc4::for_mse(b"keyB", &secret, info_hash);
    let req1 = sha1(&[b"req1", &secret]);
    let req2 = sha1(&[b"req2", info_hash]);
    let req3 = sha1(&[b"req3", &secret]);
    let mut third = req1.to_vec();
    third.extend(req2.iter().zip(req3.iter()).map(|(a, b)| a ^ b));
    let ia_len = u16::try_from(initial.len()).map_err(|_| fail("initial payload too big"))?;
    let mut body = VC.to_vec();
    body.extend_from_slice(&provide.to_be_bytes());
    body.extend_from_slice(&0u16.to_be_bytes()); // len(PadC)
    body.extend_from_slice(&ia_len.to_be_bytes());
    body.extend_from_slice(initial);
    enc.apply(&mut body);
    third.extend_from_slice(&body);
    s.write_all(&third).await?;
    s.flush().await?;

    // B's answer starts with VC encrypted with keyB: find it past PadB.
    let mut vc = VC;
    dec.clone().apply(&mut vc);
    let mut pos = sync_on(&mut s, &mut buf, KEY_LEN, &vc).await?;
    dec.apply(&mut [0u8; 8]); // VC: keep the keystream in step
    fill(&mut s, &mut buf, pos + 6).await?;
    let mut head = [0u8; 6];
    head.copy_from_slice(&buf[pos..pos + 6]);
    dec.apply(&mut head);
    pos += 6;
    let selected = u32::from_be_bytes(head[..4].try_into().expect("4 bytes"));
    let pad_d = u16::from_be_bytes([head[4], head[5]]) as usize;
    if !(selected == CRYPTO_RC4 || selected == CRYPTO_PLAINTEXT) || selected & provide == 0 {
        return Err(fail("peer selected a method we didn't offer"));
    }
    if pad_d > MAX_PAD {
        return Err(fail("padding too long"));
    }
    fill(&mut s, &mut buf, pos + pad_d).await?;
    dec.apply(&mut buf[pos..pos + pad_d]);
    pos += pad_d;

    let mut rest = buf.split_off(pos);
    let rc4 = selected == CRYPTO_RC4;
    if rc4 {
        dec.apply(&mut rest);
    }
    Ok(MseStream {
        inner: s,
        dec: rc4.then_some(dec),
        enc: rc4.then_some(enc),
        pending: rest,
        pending_pos: 0,
        out: Vec::new(),
        out_pos: 0,
        obfuscated: true,
    })
}

/// The MSE handshake as the side that was dialled (B). `already_read`: the
/// first bytes of the connection, read to tell MSE from plain BitTorrent.
/// The initial payload A sent, if any, is read first from the stream.
pub async fn respond<S: AsyncRead + AsyncWrite + Unpin>(
    s: S,
    already_read: Vec<u8>,
    info_hash: &[u8; 20],
    allowed: u32,
) -> Result<MseStream<S>, PeerError> {
    respond_any(s, already_read, std::slice::from_ref(info_hash), allowed)
        .await
        .map(|(stream, _)| stream)
}

/// [`respond`] for a listener shared by several torrents: the peer's
/// `req2` hash says which of `info_hashes` it wants (the info hash itself
/// never crosses the wire). Returns the stream and that info hash.
pub async fn respond_any<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    already_read: Vec<u8>,
    info_hashes: &[[u8; 20]],
    allowed: u32,
) -> Result<(MseStream<S>, [u8; 20]), PeerError> {
    let mut buf = already_read;
    fill(&mut s, &mut buf, KEY_LEN).await?;
    let keys = KeyPair::generate();
    let secret = keys.shared_secret(&buf[..KEY_LEN])?;
    let mut second = keys.public.to_vec();
    drop(keys);
    second.extend_from_slice(&random_pad());
    s.write_all(&second).await?;
    s.flush().await?;

    // Past PadA: HASH('req1', S).
    let req1 = sha1(&[b"req1", &secret]);
    let mut pos = sync_on(&mut s, &mut buf, KEY_LEN, &req1).await?;
    fill(&mut s, &mut buf, pos + 20).await?;
    let req3 = sha1(&[b"req3", &secret]);
    let wanted = buf[pos..pos + 20]
        .iter()
        .zip(req3.iter())
        .map(|(a, b)| a ^ b)
        .collect::<Vec<u8>>();
    let info_hash = *info_hashes
        .iter()
        .find(|h| sha1(&[b"req2", h.as_slice()]) == wanted[..])
        .ok_or(PeerError::InfoHashMismatch)?;
    let info_hash = &info_hash;
    pos += 20;

    let mut dec = Rc4::for_mse(b"keyA", &secret, info_hash);
    let mut enc = Rc4::for_mse(b"keyB", &secret, info_hash);
    fill(&mut s, &mut buf, pos + 14).await?;
    let mut head = [0u8; 14];
    head.copy_from_slice(&buf[pos..pos + 14]);
    dec.apply(&mut head);
    pos += 14;
    if head[..8] != VC {
        return Err(fail("bad verification constant"));
    }
    let provided = u32::from_be_bytes(head[8..12].try_into().expect("4 bytes"));
    let pad_c = u16::from_be_bytes([head[12], head[13]]) as usize;
    if pad_c > MAX_PAD {
        return Err(fail("padding too long"));
    }
    fill(&mut s, &mut buf, pos + pad_c + 2).await?;
    dec.apply(&mut buf[pos..pos + pad_c + 2]);
    pos += pad_c;
    let ia_len = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
    pos += 2;
    fill(&mut s, &mut buf, pos + ia_len).await?;
    dec.apply(&mut buf[pos..pos + ia_len]);

    let selected =
        select(provided, allowed).ok_or_else(|| fail("no encryption method in common"))?;
    let mut fourth = VC.to_vec();
    fourth.extend_from_slice(&selected.to_be_bytes());
    fourth.extend_from_slice(&0u16.to_be_bytes()); // len(PadD)
    enc.apply(&mut fourth);
    s.write_all(&fourth).await?;
    s.flush().await?;

    // What's left: the initial payload (plaintext now), then anything A
    // already sent after it.
    let mut rest = buf.split_off(pos);
    let rc4 = selected == CRYPTO_RC4;
    if rc4 {
        dec.apply(&mut rest[ia_len..]);
    }
    let stream = MseStream {
        inner: s,
        dec: rc4.then_some(dec),
        enc: rc4.then_some(enc),
        pending: rest,
        pending_pos: 0,
        out: Vec::new(),
        out_pos: 0,
        obfuscated: true,
    };
    Ok((stream, *info_hash))
}

/// Do these first bytes of a connection start a plaintext BitTorrent
/// handshake (as opposed to MSE)?
pub fn is_plaintext_start(first: &[u8]) -> bool {
    first.len() >= 20 && first[0] == 19 && &first[1..20] == PROTOCOL
}

/// Dial a peer with the given encryption policy. With `Prefer`, a peer
/// that fails the MSE handshake is dialled again in plaintext.
pub async fn connect(
    addr: SocketAddr,
    info_hash: &[u8; 20],
    policy: Encryption,
    connect_timeout: Duration,
    handshake_timeout: Duration,
) -> Result<MseStream<TcpStream>, PeerError> {
    if policy == Encryption::Off {
        return Ok(MseStream::plain(connect_tcp(addr, connect_timeout).await?));
    }
    let provide = match policy {
        Encryption::Require => CRYPTO_RC4,
        _ => CRYPTO_RC4 | CRYPTO_PLAINTEXT,
    };
    let stream = connect_tcp(addr, connect_timeout).await?;
    let attempt =
        tokio::time::timeout(handshake_timeout, initiate(stream, info_hash, provide, &[]))
            .await
            .unwrap_or_else(|_| Err(fail("handshake timed out")));
    match attempt {
        Ok(s) => Ok(s),
        Err(e) if policy == Encryption::Require => Err(e),
        // The peer was reachable but doesn't speak MSE: plain it is.
        Err(_) => Ok(MseStream::plain(connect_tcp(addr, connect_timeout).await?)),
    }
}

/// Answer an incoming connection: plain BitTorrent or MSE, as the policy
/// allows. The BitTorrent handshake is then read from the returned stream.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    info_hash: &[u8; 20],
    policy: Encryption,
    timeout: Duration,
) -> Result<MseStream<S>, PeerError> {
    tokio::time::timeout(timeout, async move {
        let mut first = Vec::new();
        fill(&mut s, &mut first, 20).await?;
        let plaintext = first[0] == 19 && &first[1..20] == PROTOCOL;
        match (plaintext, policy) {
            (true, Encryption::Require) => Err(fail("plaintext connection refused")),
            (true, _) => Ok(MseStream::plain_with(s, first)),
            (false, Encryption::Off) => Err(PeerError::BadHandshake(
                "encrypted connection, but encryption is off".into(),
            )),
            (false, Encryption::Require) => respond(s, first, info_hash, CRYPTO_RC4).await,
            (false, Encryption::Prefer) => {
                respond(s, first, info_hash, CRYPTO_RC4 | CRYPTO_PLAINTEXT).await
            }
        }
    })
    .await
    .unwrap_or_else(|_| Err(PeerError::HandshakeTimeout))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02X}")).collect()
    }

    #[test]
    fn rc4_test_vectors() {
        for (key, plain, cipher) in [
            ("Key", "Plaintext", "BBF316E8D940AF0AD3"),
            ("Wiki", "pedia", "1021BF0420"),
            ("Secret", "Attack at dawn", "45A01F645FC35B383552544B9BF5"),
        ] {
            let mut data = plain.as_bytes().to_vec();
            Rc4::new(key.as_bytes()).apply(&mut data);
            assert_eq!(hex(&data), cipher, "key {key}");
            // Decrypting is the same operation.
            Rc4::new(key.as_bytes()).apply(&mut data);
            assert_eq!(data, plain.as_bytes());
        }
        // Applying in pieces equals applying at once.
        let mut a = vec![7u8; 5000];
        let mut b = a.clone();
        Rc4::new(b"k").apply(&mut a);
        let mut r = Rc4::new(b"k");
        for chunk in b.chunks_mut(333) {
            r.apply(chunk);
        }
        assert_eq!(a, b);
    }

    #[test]
    fn the_prime_is_the_768_bit_one() {
        let p = prime();
        assert_eq!(p.bits(), 768);
        assert_eq!(P_HEX.len(), 192);
        // Oakley group 1 ends in ...0000000000090563 hex.
        assert!(P_HEX.ends_with("36210000000000090563"));
    }

    #[test]
    fn diffie_hellman_agrees() {
        for _ in 0..5 {
            let a = KeyPair::generate();
            let b = KeyPair::generate();
            assert_ne!(a.public, b.public);
            let sa = a.shared_secret(&b.public).unwrap();
            let sb = b.shared_secret(&a.public).unwrap();
            assert_eq!(sa, sb);
        }
    }

    #[test]
    fn degenerate_keys_are_rejected() {
        let a = KeyPair::generate();
        let p = to_key_bytes(prime());
        let p_minus_1 = to_key_bytes(&(prime() - BigUint::from(1u32)));
        let mut one = [0u8; 96];
        one[95] = 1;
        for bad in [[0u8; 96], one, p_minus_1, p, [0xFF; 96]] {
            assert!(a.shared_secret(&bad).is_err());
        }
    }

    #[test]
    fn selection_prefers_rc4() {
        let both = CRYPTO_RC4 | CRYPTO_PLAINTEXT;
        assert_eq!(select(both, both), Some(CRYPTO_RC4));
        assert_eq!(
            select(both | 0x80, CRYPTO_PLAINTEXT),
            Some(CRYPTO_PLAINTEXT)
        );
        assert_eq!(select(CRYPTO_PLAINTEXT, CRYPTO_RC4), None);
        assert_eq!(select(0x04, both), None, "unknown bits are ignored");
    }
}
