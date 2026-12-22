//! Codec for encoding/decoding consensus network messages.

use crate::PeerExchangeMap;
use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::{request_response::Codec, StreamProtocol};
use serde::{de::DeserializeOwned, Serialize};
use snap::read::FrameDecoder;
use std::{
    fmt,
    future::Future,
    io::{ErrorKind, Read as _, Write as _},
    marker::PhantomData,
};
use tn_types::encode_into_buffer;

/// Maximum number of bytes pulled from the wire in a single read while streaming in the compressed
/// body.
///
/// Reading the body in bounded increments keeps committed memory proportional to the bytes that
/// have actually arrived rather than to the attacker-declared length prefix.
const BODY_READ_CHUNK_SIZE: usize = 8 * 1024;

/// Decode a single length-prefixed, snappy-compressed BCS message from an async reader.
///
/// Wire format: `[4-byte uncompressed_len][4-byte compressed_len][compressed_data]`
///
/// The caller provides reusable buffers to avoid repeated allocation.
///
/// The length prefixes are only used to bound the read; the buffers grow with the bytes that
/// actually arrive, so a peer that declares a large body and then withholds it cannot force a large
/// up-front allocation.
pub async fn decode_message<T, M>(
    io: &mut T,
    decode_buffer: &mut Vec<u8>,
    compressed_buffer: &mut Vec<u8>,
    max_message_size: usize,
) -> std::io::Result<M>
where
    T: AsyncRead + Unpin + Send,
    M: DeserializeOwned,
{
    // clear buffers
    decode_buffer.clear();
    compressed_buffer.clear();

    // read 4-byte uncompressed length prefix
    let mut uncompressed_prefix = [0u8; 4];
    io.read_exact(&mut uncompressed_prefix).await?;
    let uncompressed_len = u32::from_le_bytes(uncompressed_prefix) as usize;

    // validate uncompressed length
    if uncompressed_len > max_message_size {
        return Err(invalid_data("prefix indicates message size is too large"));
    }

    // read 4-byte compressed length prefix
    let mut compressed_prefix = [0u8; 4];
    io.read_exact(&mut compressed_prefix).await?;
    let compressed_len = u32::from_le_bytes(compressed_prefix) as usize;

    // validate compressed length against max possible compression size
    let max_compress_len = snap::raw::max_compress_len(uncompressed_len);
    if compressed_len > max_compress_len {
        return Err(invalid_data("compressed size exceeds max for reported uncompressed size"));
    }

    // Stream the compressed body in bounded chunks so committed memory tracks the bytes that
    // actually arrive rather than the attacker-declared `compressed_len`. A peer that declares a
    // large body but withholds it stalls here holding only what it has sent, until the request
    // timeout reaps the stream, instead of forcing a large zero-filled allocation up front.
    let mut remaining = compressed_len;
    let mut chunk = [0u8; BODY_READ_CHUNK_SIZE];
    while remaining > 0 {
        let want = remaining.min(chunk.len());
        let read = io.read(&mut chunk[..want]).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "compressed body shorter than reported compressed size",
            ));
        }
        compressed_buffer.extend_from_slice(&chunk[..read]);
        remaining -= read;
    }

    // Decompress, bounding the output to the validated `uncompressed_len` so a malformed snappy
    // stream cannot expand past `max_message_size`, and growing `decode_buffer` only as bytes are
    // produced rather than committing it up front.
    let decode_limit = u64::try_from(uncompressed_len).map_err(std::io::Error::other)?;
    let reader = std::io::Cursor::new(&*compressed_buffer);
    let mut decoder = FrameDecoder::new(reader).take(decode_limit);
    decoder.read_to_end(decode_buffer).map_err(invalid_data)?;

    // the decompressed output must match the reported uncompressed length
    if decode_buffer.len() != uncompressed_len {
        return Err(invalid_data("decompressed size does not match reported uncompressed size"));
    }

    // deserialize
    bcs::from_bytes(decode_buffer).map_err(invalid_data)
}

/// Mark malformed peer bytes without reclassifying transport or local encoding failures.
///
/// The error carries a [`MalformedFrame`], which tells it apart from an
/// [`ErrorKind::InvalidData`] that a transport reports on its own.
fn invalid_data(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(ErrorKind::InvalidData, MalformedFrame(error.to_string()))
}

/// What [`decode_message`] found wrong with a peer's bytes, as the source of its error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct MalformedFrame(String);

/// A request as [`TNCodec`] passes it between a request-response behaviour and the swarm.
///
/// Every request this node sends is [`Self::Decoded`]. A request it receives is `Decoded` when its
/// frame decodes, and [`Self::Malformed`] when the peer's bytes are not a request.
///
/// libp2p-request-response drops an inbound request whose read fails and reports nothing, so the
/// swarm would never learn which peer sent it (issue #250). The codec passes those bytes up as a
/// request instead: it arrives with the sender's peer id, which a penalty needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WireRequest<Req> {
    /// A request to send, or a received request that decoded.
    Decoded(Req),
    /// Received bytes that are not a request.
    Malformed(MalformedRequest),
}

impl<Req> From<Req> for WireRequest<Req> {
    fn from(request: Req) -> Self {
        Self::Decoded(request)
    }
}

/// Why the bytes of an inbound request are not a request.
///
/// Only [`TNCodec`] creates one, when it reads a request. A caller that receives one can keep or
/// clone it, but the codec refuses to write it back out.
/// Log it with `Debug`, which escapes the reason: the text comes from decoding a peer's bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MalformedRequest {
    /// The codec's description of the failure.
    reason: String,
}

/// Pass a frame the peer malformed up as a request, and leave every other failure an error.
///
/// A [`MalformedFrame`] is how [`decode_message`] marks the peer's bytes: a length prefix over a
/// limit, a bad snappy stream, a length that does not match, or bad BCS. Any other error is the
/// transport's (a reset, a stream that ends early, a timed-out read), whatever its kind, and says
/// nothing about what the peer meant to send.
fn attribute_malformed<Req>(decoded: std::io::Result<Req>) -> std::io::Result<WireRequest<Req>> {
    decoded.map(WireRequest::Decoded).or_else(|error| {
        error
            .downcast::<MalformedFrame>()
            .map(|MalformedFrame(reason)| WireRequest::Malformed(MalformedRequest { reason }))
    })
}

/// Encode a single BCS message with snappy compression and length prefixes to an async writer.
///
/// Wire format: `[4-byte uncompressed_len][4-byte compressed_len][compressed_data]`
///
/// The caller provides reusable buffers to avoid repeated allocation.
pub async fn encode_message<T, M>(
    io: &mut T,
    msg: &M,
    encode_buffer: &mut Vec<u8>,
    compressed_buffer: &mut Vec<u8>,
    max_message_size: usize,
) -> std::io::Result<()>
where
    T: AsyncWrite + Unpin + Send,
    M: Serialize + Sync,
{
    // clear buffers
    encode_buffer.clear();
    compressed_buffer.clear();

    // encode into buffer
    encode_into_buffer(encode_buffer, msg).map_err(|e| {
        let error = format!("encode into buffer: {e}");
        std::io::Error::other(error)
    })?;

    // validate encoded size
    if encode_buffer.len() > max_message_size {
        return Err(std::io::Error::other("encode data > max_message_size"));
    }

    // compress
    {
        let mut encoder = snap::write::FrameEncoder::new(&mut *compressed_buffer);
        encoder.write_all(encode_buffer)?;
        encoder.flush()?;
    }

    // write [uncompressed_len][compressed_len][compressed_data]
    let uncompressed_len = (encode_buffer.len() as u32).to_le_bytes();
    let compressed_len = (compressed_buffer.len() as u32).to_le_bytes();

    io.write_all(&uncompressed_len).await?;
    io.write_all(&compressed_len).await?;
    io.write_all(compressed_buffer).await?;

    Ok(())
}

#[cfg(test)]
#[path = "tests/codec_tests.rs"]
mod codec_tests;

/// Convenience type for all traits implemented for messages used for TN request-response codec.
pub trait TNMessage:
    Send + Sync + Serialize + DeserializeOwned + Clone + fmt::Debug + From<PeerExchangeMap> + 'static
{
    /// Function to intercept peer exchange messages at the network layer before passing to the
    /// application layer. Only the network layer needs peer exchange messages.
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap>;

    /// The service class of this message as an inbound request.
    ///
    /// The class labels the inbound occupancy, service time, and shed metrics, and the sender's
    /// outbound round-trip histogram. It does not change how the swarm sends or forwards the
    /// request. The default is [`crate::ServiceClass::Other`].
    fn service_class(&self) -> crate::ServiceClass {
        crate::ServiceClass::Other
    }
}

/// The codec for the dedicated peer-exchange goodbye protocol.
///
/// Both directions carry a bare [`PeerExchangeMap`]: the request is the disconnecting
/// node's exchange map and the response is an ack (empty today, though the symmetric
/// shape leaves room for a reciprocal exchange). Reuses the hardened length-prefixed
/// snappy codec, so the goodbye path keeps the same bounded-read guarantees as the
/// consensus RPCs.
pub(crate) type PeerExchangeCodec = TNCodec<PeerExchangeMap, PeerExchangeMap>;

impl TNMessage for PeerExchangeMap {
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap> {
        Some(self.clone())
    }
}

/// The Telcoin Network request/response codec for consensus messages between peers.
///
/// The codec reuses pre-allocated buffers to asynchronously read messages per the libp2p [Codec]
/// trait. All messages include a 4-byte prefix that indicates the message's uncompressed length.
/// Peers use this prefix to safely decompress and decode messages from peers.
///
/// Its request type is [`WireRequest`], so that a request that fails to decode still reaches the
/// swarm with its sender.
#[derive(Clone, Debug)]
pub struct TNCodec<Req, Res> {
    /// The fixed-size buffer for compressed messages.
    compressed_buffer: Vec<u8>,
    /// The fixed-size buffer for requests.
    decode_buffer: Vec<u8>,
    /// The maximum size (bytes) for a single message.
    ///
    /// The 4-byte message prefix does not count towards this value.
    max_chunk_size: usize,
    /// Phantom data for codec that indicates network message type.
    _phantom: PhantomData<(Req, Res)>,
}

impl<Req, Res> TNCodec<Req, Res> {
    /// Create a new instance of Self.
    pub fn new(max_chunk_size: usize) -> Self {
        // create buffer from max possible compression length based on max request size
        let max_compress_len = snap::raw::max_compress_len(max_chunk_size);
        let compressed_buffer = Vec::with_capacity(max_compress_len);
        // allocate capacity for decoding max message size
        let decode_buffer = Vec::with_capacity(max_chunk_size);

        Self {
            compressed_buffer,
            decode_buffer,
            max_chunk_size,
            _phantom: PhantomData::<(Req, Res)>,
        }
    }
}

impl<Req, Res> Codec for TNCodec<Req, Res>
where
    Req: Send + Sync + Serialize + DeserializeOwned + 'static,
    Res: Send + Sync + Serialize + DeserializeOwned + 'static,
{
    type Protocol = StreamProtocol;
    type Request = WireRequest<Req>;
    type Response = Res;

    fn read_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> impl Future<Output = std::io::Result<Self::Request>> + Send
    where
        T: AsyncRead + Unpin + Send,
    {
        let decoded = decode_message(
            io,
            &mut self.decode_buffer,
            &mut self.compressed_buffer,
            self.max_chunk_size,
        );
        async move { attribute_malformed(decoded.await) }
    }

    async fn read_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> std::io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        decode_message(
            io,
            &mut self.decode_buffer,
            &mut self.compressed_buffer,
            self.max_chunk_size,
        )
        .await
    }

    async fn write_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> std::io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        match req {
            WireRequest::Decoded(req) => {
                encode_message(
                    io,
                    &req,
                    &mut self.decode_buffer,
                    &mut self.compressed_buffer,
                    self.max_chunk_size,
                )
                .await
            }
            // Refused here, before the destination sees anything. `InvalidInput` marks a local
            // fault, which the swarm does not charge to the destination.
            WireRequest::Malformed(_) => Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "a malformed request is never sent",
            )),
        }
    }

    async fn write_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> std::io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        encode_message(
            io,
            &res,
            &mut self.decode_buffer,
            &mut self.compressed_buffer,
            self.max_chunk_size,
        )
        .await
    }
}
