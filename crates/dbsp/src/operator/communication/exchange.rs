//! Exchange operators implement a N-to-N communication pattern where
//! each participant sends exactly one value to and receives exactly one
//! value from each peer at every clock cycle.

// TODO: We may want to generalize these operators to implement N-to-M
// communication, including 1-to-N and N-to-1.

use crate::{
    NumEntries, WeakRuntime,
    circuit::{
        GlobalNodeId, Host, Layout, LocalStoreMarker, OwnershipPreference, Runtime, Scope,
        metadata::{
            BatchSizeStats, EXCHANGE_DESERIALIZATION_TIME_SECONDS, EXCHANGE_DESERIALIZED_BYTES,
            EXCHANGE_WAIT_TIME_SECONDS, INPUT_BATCHES_STATS, MetaItem, OUTPUT_BATCHES_STATS,
            OperatorLocation, OperatorMeta,
        },
        metrics::{DUPLICATE_EXCHANGE_MESSAGES_RECEIVED, EXCHANGE_MESSAGES_RECEIVED},
        operator_traits::{Operator, OperatorName, SinkOperator, SourceOperator},
        runtime::{WorkerLocation, WorkerLocations},
        tokio::TOKIO,
    },
    circuit_cache_key,
    profile::{ParkReason, ParkingFor},
};
use binrw::{BinRead, BinResult, BinWrite};
use crossbeam_utils::CachePadded;
use enum_map::{Enum, EnumMap};
use feldera_samply::Span;
use feldera_storage::fbuf::FBuf;
use futures::FutureExt as _;
use itertools::Itertools;
use rkyv::AlignedVec;
use size_of::HumanBytes;
use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque},
    fmt::{Debug, Display},
    future::{Future, ready},
    io::{Cursor, IoSlice},
    iter::zip,
    marker::PhantomData,
    mem::MaybeUninit,
    net::SocketAddr,
    ops::Range,
    panic::{AssertUnwindSafe, resume_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, RwLock, Weak,
        atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, OnceCell, futures::OwnedNotified},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{ClientConfig, ServerConfig, pki_types::ServerName},
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{error, info, warn};
use typedmap::TypedMapKey;
use uuid::Uuid;

/// Current time in microseconds.
fn current_time_usecs() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros().try_into().unwrap_or(u64::MAX))
        .unwrap_or(0)
}

// We use the `Runtime::local_store` mechanism to connect multiple workers
// to an `Exchange` instance.  During circuit construction, each worker
// allocates a unique id that happens to be the same across all workers.
// The worker then allocates a new `Exchange` and adds it to the local store
// using the id as a key.  If there already is an `Exchange` with this id in
// the store, created by another worker, a reference to that `Exchange` will
// be used instead.
circuit_cache_key!(local ExchangeCacheId<T>(ExchangeId => Arc<Exchange<T>>));

/// Header for data exchange from one host to another.
///
/// A complete exchange consists of [ExchangeHeader] followed by the payload for
/// each receiving worker in order.  There is no padding or alignment (which is
/// fine because we read and write each header and payload in a separate call).
#[binrw::binrw]
#[brw(little)]
#[br(import(count: usize))]
struct ExchangeHeader {
    /// The unique identifier for the exchange.
    exchange_id: ExchangeId,
    /// Position of this message among all of the messages on its connection,
    /// that is, from the sending host to the receiving host for one
    /// [MessageType], across all exchanges and all sending workers.  The
    /// receiver uses it to drop retransmissions and to acknowledge.
    sequence: u64,
    /// In synchronous exchange, the sender's round: how many messages the
    /// sender sent to this host for this exchange before this one.  In
    /// streaming exchange, the step in which the sender sent a flush or a lag
    /// notice (see `ShardedAccumulator`), and otherwise zero.  Zero for pings.
    ///
    /// The receiver must deliver each sender's rounds of an exchange in
    /// order, and `sequence` cannot ensure that.  Big and small messages
    /// travel over different connections, each with its own sequence
    /// numbers, so round `r + 1` on one connection can arrive before round
    /// `r` on the other.  One sequence for both connections would order every
    /// message from one host to another, across all exchanges and workers,
    /// which would make small messages wait for big ones and defeat the
    /// reason for separate connections (see [MessageSize]).  `round` orders
    /// only the messages that must be in order.
    round: u64,
    #[bw(write_with = MessageType::write)]
    #[br(parse_with = MessageType::read)]
    message_type: MessageType,
    /// The sending worker.
    sender: u32,
    /// The length of each payload.
    #[br(count = count)]
    payload_lens: Vec<u64>,
}

impl ExchangeHeader {
    /// Returns the number of bytes that `ExchangeHeader::to_bytes()` will
    /// return for the given `count`.
    fn len_for_count(count: usize) -> usize {
        (4 + 8 + 8 + 1 + 4) + 8 * count
    }

    /// Serializes this header into a `Vec` that contains
    /// `Self::len_for_count(count)` bytes, where `count` is
    /// `self.payload_lens()`.
    fn to_bytes(&self) -> Vec<u8> {
        let len = Self::len_for_count(self.payload_lens.len());
        let mut cursor = Cursor::new(Vec::with_capacity(len));
        self.write_le(&mut cursor).unwrap();
        assert_eq!(cursor.position(), len as u64);
        cursor.into_inner()
    }

    /// Deserializes an `ExchangeHeader` with `count` payload lengths from
    /// `bytes`.  `bytes.len()` must equal `Self::len_for_count(count)`.
    ///
    /// The bytes come from the network, so a header that does not parse is an
    /// [std::io::ErrorKind::InvalidData] error, not a panic.
    fn from_bytes(count: usize, bytes: &[u8]) -> std::io::Result<Self> {
        debug_assert_eq!(bytes.len(), Self::len_for_count(count));
        let mut cursor = Cursor::new(bytes);
        let this = Self::read_le_args(&mut cursor, (count,)).map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid exchange header: {error}"),
            )
        })?;
        assert_eq!(cursor.position(), bytes.len() as u64);
        Ok(this)
    }

    /// Reads an `ExchangeHeader` with `count` payload lengths from `stream`.
    async fn read<S>(count: usize, stream: &mut S) -> std::io::Result<Option<Self>>
    where
        Self: Sized,
        S: AsyncRead + Unpin,
    {
        let mut buf = vec![0; Self::len_for_count(count)];
        match stream.read(&mut buf).await? {
            0 => Ok(None),
            n => {
                stream.read_exact(&mut buf[n..]).await?;
                Self::from_bytes(count, &buf).map(Some)
            }
        }
    }

    /// Constructs a ping frame: an [ExchangeHeader] with [PING_SEQUENCE] as its
    /// sequence number and `n` zero-length payloads, matching the shape
    /// `read_message` expects for a real message on this connection.  The
    /// receiver recognizes and skips it (see `ExchangeServer::serve`); the
    /// caller doesn't wait for or need a reply, since the write attempt itself
    /// is the point.
    fn new_ping(
        exchange_id: ExchangeId,
        sender: u32,
        message_type: MessageType,
        count: usize,
    ) -> Self {
        Self {
            exchange_id,
            sequence: PING_SEQUENCE,
            round: 0,
            sender,
            message_type,
            payload_lens: vec![0; count],
        }
    }
}

/// Sequence number that marks an [ExchangeHeader] as a liveness probe rather
/// than a real message, with all of its payload lengths zero.  No real
/// message ever uses this sequence number, since real sequence numbers start
/// at 0 and increase by one at a time.
///
/// A probe lets a sender that is waiting for an acknowledgement cheaply check
/// whether the connection has gone half-open, without paying to retransmit a
/// possibly large backlog on the chance that the receiver is merely busy.
const PING_SEQUENCE: u64 = u64::MAX;

/// Bytes that a client sends first on each exchange connection, and that the
/// server sends back.  Between them, the client sends its exchange UUID (see
/// [CircuitConfig::exchange_uuid]), and the server sends the bytes back only if
/// the UUID is its own.
///
/// The exchange port accepts connections from anything on the network, such
/// as a port scanner.  The server closes a connection that does not start with
/// these bytes, so such a client cannot get its data parsed as messages.  This
/// is not authentication.
///
/// The client waits for the server's copy before it uses the connection.  With
/// TLS, this is how the client learns that the server accepted its
/// certificate: in TLS 1.3, the client finishes its handshake before the
/// server checks the client certificate.
///
/// Change the version at the end if the wire format changes, so that hosts
/// that run different versions do not talk to each other.
///
/// [CircuitConfig::exchange_uuid]: crate::circuit::CircuitConfig::exchange_uuid
const EXCHANGE_MAGIC: [u8; 16] = *b"feldera-xchg-v3\n";

/// TLS configurations for exchange between hosts.
///
/// Both ends authenticate each other, so `server` must require a client
/// certificate and `client` must present one.  The client connects to an IP
/// address, so its certificate verifier must not depend on the server name.
#[derive(Clone)]
pub struct ExchangeTls {
    pub client: Arc<ClientConfig>,
    pub server: Arc<ServerConfig>,
}

/// Runs `handshake`, failing if it takes longer than [handshake_timeout].
async fn with_handshake_timeout<T>(
    handshake: impl Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    timeout(handshake_timeout(), handshake)
        .await
        .unwrap_or_else(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "connection handshake timed out",
            ))
        })
}

/// Sends [EXCHANGE_MAGIC] and `exchange_uuid` on `stream` and waits for the
/// server to send the magic back, which shows that the server accepted the
/// connection.
async fn exchange_magic_as_client<S>(stream: &mut S, exchange_uuid: Uuid) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream.write_all(&EXCHANGE_MAGIC).await?;
    stream.write_u128_le(exchange_uuid.as_u128()).await?;
    stream.flush().await?;
    if read_exchange_magic(stream).await? {
        Ok(())
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "server closed the connection",
        ))
    }
}

/// A connection between hosts for exchange, with or without TLS.
trait ExchangeStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<S> ExchangeStream for S where S: AsyncRead + AsyncWrite + Unpin + Send {}

/// The client side of a connection between hosts for exchange.
enum ClientStream {
    Tcp(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

/// Reads [EXCHANGE_MAGIC] from `stream`.
///
/// Returns `Ok(false)` if the stream reaches EOF before it sends any bytes, as
/// a TCP liveness probe does, and an [std::io::ErrorKind::InvalidData] error
/// if the stream sends other bytes.
async fn read_exchange_magic<S>(stream: &mut S) -> std::io::Result<bool>
where
    S: AsyncRead + Unpin,
{
    let mut buf = [0; EXCHANGE_MAGIC.len()];
    let mut n = 0;
    while n < buf.len() {
        match stream.read(&mut buf[n..]).await? {
            0 if n == 0 => return Ok(false),
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            count => n += count,
        }
        if buf[..n] != EXCHANGE_MAGIC[..n] {
            // Don't wait for the rest of the magic once it already differs.
            break;
        }
    }
    if buf[..n] == EXCHANGE_MAGIC {
        Ok(true)
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "connection did not start with the exchange magic (received {:?})",
                String::from_utf8_lossy(&buf[..n])
            ),
        ))
    }
}

struct ExchangeMessage {
    /// The time at which the message was created.  This allows tracking the
    /// time elapsed from message creation to the time that it is sent, for CPU
    /// profiles.
    start: Instant,

    /// Global node ID of the exchange, for CPU profiles.
    global_node_id: Arc<String>,

    /// The exchange.
    exchange_id: ExchangeId,

    /// The sender's worker ID.
    sender: usize,

    /// The sender's round (see [ExchangeHeader::round]).
    round: u64,

    /// The messages to send, one per worker on the destination remote host.
    ///
    /// The workers and the host are implicit in the [ExchangeClient] that this
    /// `ExchangeMessage` is sent to.
    data: Vec<FBuf>,

    /// Number of bytes that this message occupies on the wire, which is what
    /// it charges against the capacity of the channel that queues it.
    ///
    /// The header counts along with the payloads, so that a message with empty
    /// payloads still charges something.  That way the channel bounds the
    /// number of queued messages as well as their total size.
    wire_len: isize,
}

impl ExchangeMessage {
    fn new(
        global_node_id: Arc<String>,
        exchange_id: ExchangeId,
        sender: usize,
        round: u64,
        data: Vec<FBuf>,
    ) -> Self {
        let payloads = data.iter().map(|payload| payload.len()).sum::<usize>();
        let wire_len =
            isize::try_from(ExchangeHeader::len_for_count(data.len()) + payloads).unwrap();
        Self {
            start: Instant::now(),
            global_node_id,
            exchange_id,
            sender,
            round,
            data,
            wire_len,
        }
    }
}

/// Distinguishes messages by size.
///
/// We segregate big and small messages into separate queues so that simple
/// broadcast and consensus messages don't get delayed behind bigger messages.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Enum)]
pub(crate) enum MessageSize {
    /// A big message.
    Big,

    /// A small message.
    Small,
}

impl MessageSize {
    /// Constructs `MessageSize` from a count of `bytes`.
    pub(crate) fn from_bytes(bytes: usize) -> Self {
        if bytes <= 4096 {
            Self::Small
        } else {
            Self::Big
        }
    }
}

/// Categorizes an [ExchangeMessage].
///
/// We segregate messages in different categories into different queues so that
/// messages in one category do not delay those in other categories.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Enum)]
pub(crate) enum MessageType {
    /// Messages sent via synchronous exchange.
    Synchronous(
        /// Message size.
        MessageSize,
    ),
    /// Messages sent via streaming exchange.
    Streaming,
}

impl MessageType {
    #[binrw::parser(reader)]
    pub(crate) fn read() -> BinResult<Self> {
        let byte = <u8>::read(reader)? as usize;
        if byte < Self::LENGTH {
            Ok(Self::from_usize(byte))
        } else {
            Err(binrw::Error::NoVariantMatch { pos: 0 })
        }
    }
    #[binrw::writer(writer)]
    pub(crate) fn write(value: &Self) -> BinResult<()> {
        let byte = value.into_usize() as u8;
        byte.write(writer)
    }
}

struct ExchangeChannelInner {
    /// Remaining capacity, in bytes.  When this is negative, the channel is
    /// oversubscribed and no more messages should be queued until the other end
    /// acknowledges some of the messages that have been sent.
    remaining: isize,

    /// Signaled when `remaining` become nonnegative.
    nonfull: Arc<Notify>,

    /// Signaled when a message is added to `messages`.
    nonempty: Arc<Notify>,

    /// Signaled when messages are removed from `messages`.
    drained: Arc<Notify>,

    /// Queued messages.
    messages: VecDeque<Arc<ExchangeMessage>>,

    /// Sequence number of the first message in `messages`.
    sequence: u64,
}

impl ExchangeChannelInner {
    /// Creates a channel that queues up to `capacity` bytes of unacknowledged
    /// messages before it reports itself overfull.
    fn new(capacity: usize) -> Self {
        Self {
            remaining: capacity.try_into().unwrap(),
            nonfull: Arc::new(Notify::new()),
            nonempty: Arc::new(Notify::new()),
            drained: Arc::new(Notify::new()),
            messages: VecDeque::new(),
            sequence: 0,
        }
    }

    fn get(&self, min_sequence: u64) -> Result<(Arc<ExchangeMessage>, u64), OwnedNotified> {
        let index = min_sequence.saturating_sub(self.sequence);
        match self.messages.get(index as usize) {
            Some(message) => Ok((message.clone(), self.sequence + index)),
            None => Err(self.nonempty.clone().notified_owned()),
        }
    }

    fn drain(&mut self, next_sequence: u64) {
        let before = self.remaining;
        while self.sequence < next_sequence
            && let Some(message) = self.messages.pop_front()
        {
            self.sequence += 1;
            self.remaining += message.wire_len;
        }
        if before < 0 && self.remaining >= 0 {
            self.nonfull.notify_waiters();
        }
        self.drained.notify_waiters();
    }

    fn push(&mut self, message: ExchangeMessage) {
        self.remaining -= message.wire_len;
        self.messages.push_back(Arc::new(message));
        self.nonempty.notify_waiters();
    }

    fn drain_waiter(&self) -> Option<OwnedNotified> {
        (self.remaining < 0).then(|| self.nonfull.clone().notified_owned())
    }
}

/// Wraps a wait for a tx queue to drain in the declaration the park hook
/// reads, so that it reaches `circuit_wait_by_reason_seconds` as `network`.
async fn declare_network_wait(drained: OwnedNotified) {
    let _parked = ParkingFor::new(ParkReason::Network);
    drained.await;
}

#[derive(Clone)]
struct ExchangeChannel(Arc<Mutex<ExchangeChannelInner>>);

impl ExchangeChannel {
    /// Creates a channel that queues up to `capacity` bytes of unacknowledged
    /// messages before it reports itself overfull.
    pub fn new(capacity: usize) -> Self {
        Self(Arc::new(Mutex::new(ExchangeChannelInner::new(capacity))))
    }

    fn inner(&self) -> MutexGuard<'_, ExchangeChannelInner> {
        self.0.lock().unwrap()
    }

    /// If the channel contains a message with a sequence number greater than or
    /// equal to `min_sequence`, returns it and its sequence number.  Otherwise,
    /// returns an [OwnedNotified] for waiting until a message is queued.
    pub fn get(&self, min_sequence: u64) -> Result<(Arc<ExchangeMessage>, u64), OwnedNotified> {
        self.inner().get(min_sequence)
    }

    /// Drops all of the messages in the channel with sequence numbers less than
    /// `next_sequence`.
    pub fn drain(&self, next_sequence: u64) {
        self.inner().drain(next_sequence)
    }

    /// Appends `message` to the queue.  If the channel is then overfull,
    /// returns a future that can be awaited to wait for it to drain.
    /// Otherwise, returns `None`.
    pub fn push(
        &self,
        message: ExchangeMessage,
    ) -> Option<impl Future<Output = ()> + Send + use<>> {
        let mut inner = self.inner();
        inner.push(message);
        inner.drain_waiter().map(declare_network_wait)
    }

    /// If this channel is overfull, returns a future that can be awaited to
    /// wait for it to drain.  Otherwise, returns `None`.
    fn drain_waiter(&self) -> Option<impl Future<Output = ()> + Send + use<>> {
        self.inner().drain_waiter().map(declare_network_wait)
    }

    /// True if the channel holds messages that the receiver has not
    /// acknowledged yet.
    fn has_unacknowledged(&self) -> bool {
        self.n_unacknowledged() > 0
    }

    /// Returns the number of messages that the receiver has not acknowledged
    /// yet.
    fn n_unacknowledged(&self) -> usize {
        self.inner().messages.len()
    }

    /// Waits until the receiver has acknowledged every message in the channel.
    async fn wait_empty(&self) {
        loop {
            let drained = {
                let inner = self.inner();
                if inner.messages.is_empty() {
                    return;
                }
                inner.drained.clone().notified_owned()
            };
            drained.await;
        }
    }
}

pub struct ExchangeClient {
    channel: ExchangeChannel,

    /// Tells the task that sends the messages that the runtime is gone (see
    /// [ExchangeClient::run]).
    _stop: DropGuard,
}

impl ExchangeClient {
    /// Creates a client that queues up to `capacity` bytes of unacknowledged
    /// messages before a sender has to wait.  A single message larger than
    /// `capacity` still goes out on its own; the sender just waits for the
    /// receiver to acknowledge it before queuing another one.
    ///
    /// The client identifies itself to the server with `exchange_uuid` (see
    /// [CircuitConfig::exchange_uuid]).
    ///
    /// [CircuitConfig::exchange_uuid]: crate::circuit::CircuitConfig::exchange_uuid
    async fn new(
        message_type: MessageType,
        remote_address: SocketAddr,
        remote_workers: &Range<usize>,
        capacity: usize,
        exchange_uuid: Uuid,
        tls: Option<TlsConnector>,
    ) -> Self {
        let channel = ExchangeChannel::new(capacity);
        let stop = CancellationToken::new();
        let run = Self::run(
            message_type,
            remote_address,
            remote_workers.clone(),
            channel.clone(),
            exchange_uuid,
            tls,
            stop.clone(),
        );
        let time_limit = {
            let stop = stop.clone();
            async move {
                stop.cancelled().await;
                sleep(stopped_client_time_limit()).await;
            }
        };
        let description = format!("{remote_address} for exchange with workers {remote_workers:?}");
        let unacknowledged = channel.clone();
        TOKIO.spawn(async move {
            tokio::select! {
                () = run => (),
                () = time_limit => {
                    // The peer can wait for these messages, so log them.
                    let n = unacknowledged.n_unacknowledged();
                    warn!(
                        "giving up on {n} unacknowledged messages to {description} after the runtime stopped"
                    );
                }
            }
        });
        Self {
            channel,
            _stop: stop.drop_guard(),
        }
    }

    async fn run_connection_rx(
        mut rx: impl AsyncRead + Unpin,
        channel: ExchangeChannel,
    ) -> std::io::Result<()> {
        loop {
            channel.drain(rx.read_u64_le().await?);
        }
    }

    async fn run_connection_tx(
        mut tx: impl AsyncWrite + Unpin,
        message_type: MessageType,
        remote_workers: Range<usize>,
        channel: ExchangeChannel,
    ) -> std::io::Result<()> {
        let mut min_sequence = 0;
        let count = remote_workers.len();
        loop {
            // Get the next message to send.
            let (message, sequence) = loop {
                // Either get a message to send or a notification that will tell
                // us when one is ready.
                let txq_grew = match channel.get(min_sequence) {
                    Ok(result) => break result,
                    Err(txq_grew) => txq_grew,
                };

                if channel.has_unacknowledged() {
                    // We've sent messages that the server has not yet
                    // acknowledged.  This is common, because the server only
                    // acknowledges them once they're fully received.  However,
                    // if it takes a long time for the server to acknowledge any
                    // given message, that can mean that the connection got
                    // closed silently and we'll never get a reply (perhaps
                    // because a FIN or RST from the server got dropped on the
                    // wire).  We will only find that out if we send more data.
                    // Let's make sure that we always send more data by sending
                    // a "ping" no-op message if the data we send is not
                    // acknowledged within `ping_interval()`.
                    if timeout(ping_interval(), txq_grew).await.is_err()
                        && let Ok((message, _sequence)) = channel.get(0)
                    {
                        tx.write_all(
                            &ExchangeHeader::new_ping(
                                message.exchange_id,
                                message.sender as u32,
                                message_type,
                                count,
                            )
                            .to_bytes(),
                        )
                        .await?;
                        tx.flush().await?;
                    }
                } else {
                    txq_grew.await;
                }
            };
            min_sequence = sequence + 1;

            if inject_fault("connection failure") {
                return Err(std::io::Error::other("simulated connection failure"));
            }

            // We want to write a header, followed by all the data buffers.  To
            // minimize the system calls required to do this, we assemble them
            // into a collection of IoSlices.  First, create the header.
            let header = ExchangeHeader {
                exchange_id: message.exchange_id,
                sequence,
                round: message.round,
                sender: message.sender as u32,
                message_type,
                payload_lens: message
                    .data
                    .iter()
                    .map(|message| message.len().try_into().unwrap())
                    .collect(),
            }
            .to_bytes();

            // Assemble the IoSlices.
            let mut slices = Vec::with_capacity(1 + count);
            slices.push(IoSlice::new(&header));
            for data in &message.data {
                if !data.is_empty() {
                    slices.push(IoSlice::new(data.as_slice()));
                }
            }
            if inject_fault("partial send failure") {
                return Err(std::io::Error::other("simulated partial send failure"));
            }

            // Send the assembly.
            let size = slices.iter().map(|slice| slice.len()).sum::<usize>();
            let mut bufs = slices.as_mut_slice();
            let _span = Span::new("send")
                .with_start(message.start)
                .with_category("Exchange")
                .with_tooltip(|| {
                    format!("{} send {}", message.global_node_id, HumanBytes::from(size),)
                });
            while !bufs.is_empty() {
                let n = tx.write_vectored(bufs).await?;
                IoSlice::advance_slices(&mut bufs, n);
            }

            // TLS can hold back encrypted data until a flush, which would
            // leave the server waiting for the rest of the message.
            tx.flush().await?;
        }
    }

    /// Connects to `remote_address`, with a TLS handshake if `tls` is set, and
    /// waits until the server accepts the connection, which it does only if
    /// `exchange_uuid` is its own.
    async fn connect(
        remote_address: SocketAddr,
        exchange_uuid: Uuid,
        tls: Option<&TlsConnector>,
    ) -> std::io::Result<ClientStream> {
        let mut stream = TcpStream::connect(remote_address).await?;
        stream.set_nodelay(true)?;
        stream.set_zero_linger()?;
        with_handshake_timeout(async {
            match tls {
                None => {
                    exchange_magic_as_client(&mut stream, exchange_uuid).await?;
                    Ok(ClientStream::Tcp(stream))
                }
                Some(connector) => {
                    // The certificate verifier checks the server's identity in
                    // its certificate, not this name.
                    let server_name = ServerName::IpAddress(remote_address.ip().into());
                    let mut stream = connector.connect(server_name, stream).await?;
                    exchange_magic_as_client(&mut stream, exchange_uuid).await?;
                    Ok(ClientStream::Tls(Box::new(stream)))
                }
            }
        })
        .await
    }

    /// Sends messages on `stream` until it fails, or, after `stop`, until the
    /// receiver acknowledges every message.
    async fn run_connection(
        stream: ClientStream,
        message_type: MessageType,
        remote_workers: &Range<usize>,
        channel: &ExchangeChannel,
        stop: &CancellationToken,
    ) -> std::io::Result<()> {
        match stream {
            ClientStream::Tcp(stream) => {
                let (rx, tx) = stream.into_split();
                Self::run_halves(rx, tx, message_type, remote_workers, channel, stop).await
            }
            ClientStream::Tls(stream) => {
                let (rx, tx) = tokio::io::split(stream);
                Self::run_halves(rx, tx, message_type, remote_workers, channel, stop).await
            }
        }
    }

    async fn run_halves(
        rx: impl AsyncRead + Unpin,
        tx: impl AsyncWrite + Unpin,
        message_type: MessageType,
        remote_workers: &Range<usize>,
        channel: &ExchangeChannel,
        stop: &CancellationToken,
    ) -> std::io::Result<()> {
        let rx = Self::run_connection_rx(rx, channel.clone());
        let tx = Self::run_connection_tx(tx, message_type, remote_workers.clone(), channel.clone());
        let done = async {
            stop.cancelled().await;
            channel.wait_empty().await;
        };
        tokio::select! {
            result = rx => result,
            result = tx => result,
            () = done => Ok(()),
        }
    }

    /// Connects to `remote_address` and sends the messages in `channel`,
    /// reconnecting if the connection fails.
    ///
    /// After `stop`, which happens when the runtime is gone, this sends only
    /// the messages that the peer has not acknowledged, because the peer can
    /// still wait for the last messages of this host.  It still connects again
    /// if a connection fails, and returns when the peer acknowledges all of
    /// them.  The caller gives up after [stopped_client_time_limit].  Without
    /// the stop, this task would connect forever.
    ///
    /// The runtime can drop the client while a peer still runs:
    /// [RuntimeHandle::join] drops it when the workers of this host finish.
    ///
    /// [RuntimeHandle::join]: crate::circuit::RuntimeHandle::join
    async fn run(
        message_type: MessageType,
        remote_address: SocketAddr,
        remote_workers: Range<usize>,
        channel: ExchangeChannel,
        exchange_uuid: Uuid,
        tls: Option<TlsConnector>,
        stop: CancellationToken,
    ) {
        let description = format!("{remote_address} for exchange with workers {remote_workers:?}");
        loop {
            let mut n_failures = 0u64;
            let stream = loop {
                if stop.is_cancelled() && !channel.has_unacknowledged() {
                    return;
                }
                let error = match Self::connect(remote_address, exchange_uuid, tls.as_ref()).await {
                    Ok(stream) => break stream,
                    Err(error) => error,
                };
                if error.kind() == std::io::ErrorKind::InvalidData {
                    // Probably a TLS certificate that one side refused.
                    warn!("connection to {description} failed ({error}), waiting to retry");
                } else {
                    info!("connection to {description} failed ({error}), waiting to retry");
                }
                n_failures += 1;
                sleep(backoff_time()).await;
            };
            if n_failures > 0 {
                info!("connected to {description} after {n_failures} failures")
            }
            match Self::run_connection(stream, message_type, &remote_workers, &channel, &stop).await
            {
                Ok(()) => return,
                Err(error) => {
                    warn!("connection to {description} dropped ({error}), waiting to retry")
                }
            }
        }
    }

    /// Queues a message.  `round` is the sender's round in synchronous
    /// exchange, or the step of a flush or a lag notice in streaming exchange
    /// (see [ExchangeHeader::round]).
    pub fn send(
        &self,
        global_node_id: Arc<String>,
        exchange_id: ExchangeId,
        sender: usize,
        round: u64,
        data: Vec<FBuf>,
    ) -> Option<impl Future<Output = ()> + Send + use<>> {
        self.channel.push(ExchangeMessage::new(
            global_node_id,
            exchange_id,
            sender,
            round,
            data,
        ))
    }

    pub async fn wait(&self) {
        if let Some(waiter) = self.channel.drain_waiter() {
            waiter.await;
        }
    }
}

/// Uniquely identifies an `Exchange` or `ShardedAccumulator` within a circuit.
pub type ExchangeId = u32;

pub trait ExchangeDelivery: Send + Sync {
    fn name(&self) -> Arc<String>;

    /// Delivers `data` from `sender`.  `round` is the sender's round in
    /// synchronous exchange, or the step of a flush or a lag notice in
    /// streaming exchange (see [ExchangeHeader::round]).
    fn received(
        self: Arc<Self>,
        sender: usize,
        round: u64,
        data: Vec<AlignedVec>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// Ensures that at most one connection at a time serves as the receiver for a
/// given (sending host, message type) pair.
///
/// Multihost exchange spawns a new `serve` task per accepted connection, so a
/// reconnection can leave the old connection's task running until it notices
/// the socket is gone, overlapping with the new connection's task.  Since both
/// would share the same per-host sequence number and deliver into the same
/// single-slot mailboxes, an overlap can deliver messages out of order or
/// concurrently.
///
/// Each connection identifies its sending host and message type from the
/// first message it carries, then takes over the corresponding slot here,
/// which cancels whatever connection previously held it and waits for that
/// connection's task to fully exit before the new connection starts
/// processing messages.  This guarantees at most one connection is ever
/// actively delivering for a given (host, message type) pair.
///
/// Cancellation is cooperative rather than a forced [`JoinHandle::abort`]: the
/// old connection's task only observes it while reading a message off the
/// wire (see `ExchangeServer::read_message`), never once it has claimed a
/// sequence number for that message.  A forced abort could land after a
/// message's sequence number has been claimed but before it has been
/// delivered, which would permanently drop that message (a retransmission
/// would then be misclassified as an already-delivered duplicate) -- the same
/// kind of out-of-order delivery this registry exists to prevent.  Reading a
/// message is pure network I/O with no such side effect, so it can be
/// abandoned at any point; that also matters because a connection can hang
/// mid-read for a long time before TCP itself notices the peer is gone.
#[derive(Clone, Default)]
struct ConnectionRegistry {
    /// Indexed by sending host and message type.  The index for the local
    /// host is not used.
    slots: Arc<
        Vec<
            EnumMap<
                MessageType,
                Mutex<Option<(CancellationToken, JoinHandle<std::io::Result<()>>)>>,
            >,
        >,
    >,
}

impl ConnectionRegistry {
    fn new(n_hosts: usize) -> Self {
        Self {
            slots: Arc::new(
                (0..n_hosts)
                    .map(|_| EnumMap::from_fn(|_| Mutex::new(None)))
                    .collect(),
            ),
        }
    }

    /// Registers `cancel`/`handle` as the connection serving
    /// `sending_host_idx` and `message_type`, cancelling any previous
    /// connection serving the same pair and waiting for it to fully exit
    /// first.
    async fn take_over(
        &self,
        sending_host_idx: usize,
        message_type: MessageType,
        cancel: CancellationToken,
        handle: JoinHandle<std::io::Result<()>>,
    ) {
        let previous = self.slots[sending_host_idx][message_type]
            .lock()
            .unwrap()
            .replace((cancel, handle));
        if let Some((previous_cancel, previous_handle)) = previous {
            previous_cancel.cancel();
            let _ = previous_handle.await;
        }
    }
}

// Maps from an `exchange_id` to an object for delivering to the exchange.
#[derive(Clone, Default)]
pub struct ExchangeDirectory {
    /// The next sequence number to expect, indexed by sending host and type of
    /// message.
    ///
    /// The index for the local host is not used.
    next_sequence: Arc<Vec<EnumMap<MessageType, AtomicU64>>>,

    /// The delivery closure for each exchange.
    entries: Arc<RwLock<HashMap<ExchangeId, ExchangeDirectoryEntry>>>,

    /// Ensures that only one connection at a time delivers for a given
    /// (sending host, message type) pair.
    connections: ConnectionRegistry,
}

struct ExchangeDirectoryEntry {
    /// Delivery closure.
    delivery: Arc<dyn ExchangeDelivery>,
}

impl ExchangeDirectoryEntry {
    fn new(delivery: Arc<dyn ExchangeDelivery>) -> Self {
        Self { delivery }
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub enum ExchangeGetError {
    /// No exchange with the given ID.
    UnknownExchange(ExchangeId),
    /// Received message with sequence number that is later than the next
    /// sequence number we expect.
    InvalidSequence {
        /// Received sequence number.
        sequence: u64,
        /// Next expected sequence number.
        next_sequence: u64,
    },
}

pub struct ExchangeGet {
    /// The delivery callback, if the data should be delivered to it, or `None`
    /// if the data should be dropped because it is a duplicate.
    delivery: Option<Arc<dyn ExchangeDelivery>>,
    /// Next sequence number we expect to receive.
    next_sequence: u64,
}

impl ExchangeDirectory {
    pub fn for_runtime(runtime: &Runtime) -> Self {
        runtime
            .local_store()
            .entry(DirectoryId)
            .or_insert_with(|| Self {
                next_sequence: Arc::new(
                    (0..runtime.layout().n_hosts())
                        .map(|_| EnumMap::from_fn(|_| AtomicU64::new(0)))
                        .collect(),
                ),
                entries: Arc::new(RwLock::new(HashMap::new())),
                connections: ConnectionRegistry::new(runtime.layout().n_hosts()),
            })
            .clone()
    }

    pub fn insert(&self, exchange_id: ExchangeId, delivery: Arc<dyn ExchangeDelivery>) {
        self.entries
            .write()
            .unwrap()
            .entry(exchange_id)
            .and_modify(|_| panic!())
            .or_insert_with(|| ExchangeDirectoryEntry::new(delivery));
    }

    /// Returns this directory for the network tasks of the runtime (see
    /// [WeakExchangeDirectory]).
    fn downgrade(&self) -> WeakExchangeDirectory {
        WeakExchangeDirectory {
            next_sequence: self.next_sequence.clone(),
            entries: Arc::downgrade(&self.entries),
            connections: self.connections.clone(),
        }
    }
}

/// An [ExchangeDirectory] for the network tasks of a runtime, which refers to
/// the exchanges weakly.
///
/// The exchanges hold the runtime, and the network tasks continue to run
/// after the runtime stops.  With strong references, the tasks would keep the
/// runtime, and the lock on its storage, for as long as they run.
#[derive(Clone)]
struct WeakExchangeDirectory {
    /// See [ExchangeDirectory].
    next_sequence: Arc<Vec<EnumMap<MessageType, AtomicU64>>>,

    /// See [ExchangeDirectory].  The upgrade fails after the runtime stops.
    entries: Weak<RwLock<HashMap<ExchangeId, ExchangeDirectoryEntry>>>,

    /// See [ExchangeDirectory].
    connections: ConnectionRegistry,
}

impl WeakExchangeDirectory {
    /// Finds where to deliver message `sequence` of `message_type` from
    /// `sending_host_idx` to exchange `exchange_id`.
    ///
    /// After the runtime stops, there is no exchange, so a message in
    /// sequence goes to [Discard].
    fn get(
        &self,
        exchange_id: ExchangeId,
        sending_host_idx: usize,
        message_type: MessageType,
        sequence: u64,
    ) -> Result<ExchangeGet, ExchangeGetError> {
        let delivery: Arc<dyn ExchangeDelivery> = match self.entries.upgrade() {
            Some(entries) => entries
                .read()
                .unwrap()
                .get(&exchange_id)
                .ok_or(ExchangeGetError::UnknownExchange(exchange_id))?
                .delivery
                .clone(),
            None => Arc::new(Discard),
        };
        match self.next_sequence[sending_host_idx][message_type].compare_exchange(
            sequence,
            sequence + 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => {
                // Correct sequence number.
                Ok(ExchangeGet {
                    delivery: Some(delivery),
                    next_sequence: sequence + 1,
                })
            }
            Err(next_sequence) => {
                if sequence < next_sequence {
                    // Duplicate sequence number.
                    Ok(ExchangeGet {
                        delivery: None,
                        next_sequence,
                    })
                } else {
                    // Skipped sequence number.
                    Err(ExchangeGetError::InvalidSequence {
                        sequence,
                        next_sequence,
                    })
                }
            }
        }
    }

    /// Registers `cancel`/`handle` as the connection serving
    /// `sending_host_idx` and `message_type`, cancelling any previous
    /// connection serving the same pair and waiting for it to fully exit
    /// first.  See [`ConnectionRegistry`].
    async fn take_over_connection(
        &self,
        sending_host_idx: usize,
        message_type: MessageType,
        cancel: CancellationToken,
        handle: JoinHandle<std::io::Result<()>>,
    ) {
        self.connections
            .take_over(sending_host_idx, message_type, cancel, handle)
            .await
    }
}

/// Drops the messages that arrive after the runtime stops.
///
/// The server still acknowledges these messages, so that a sender does not
/// wait for them.
struct Discard;

impl ExchangeDelivery for Discard {
    fn name(&self) -> Arc<String> {
        Arc::new(String::from("Discard"))
    }

    fn received(
        self: Arc<Self>,
        _sender: usize,
        _round: u64,
        _data: Vec<AlignedVec>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(ready(()))
    }
}

struct ExchangeServer {
    layout: Layout,

    /// The UUID that a client must send to connect (see
    /// [CircuitConfig::exchange_uuid]).
    ///
    /// [CircuitConfig::exchange_uuid]: crate::circuit::CircuitConfig::exchange_uuid
    exchange_uuid: Uuid,
    directory: WeakExchangeDirectory,
    stream: Box<dyn ExchangeStream>,

    /// Cancelled by a subsequent connection that takes over this connection's
    /// (host, message type) slot in the [`ConnectionRegistry`].  Checked only
    /// while reading a message off the wire (see `read_message`), never once
    /// a sequence number has been claimed for it.
    cancel: CancellationToken,

    /// This task's own join handle, used to register it with the directory's
    /// [`ConnectionRegistry`] once the first message identifies which (host,
    /// message type) pair it serves.  `None` after that registration happens.
    self_handle: Option<JoinHandle<std::io::Result<()>>>,
}

impl ExchangeServer {
    /// Reads one message (header and payloads) from `stream`, or `None` at
    /// EOF.
    ///
    /// This is pure network I/O: it doesn't touch the sequence number or
    /// deliver anything, so unlike the rest of message processing, it's safe
    /// to abandon at any point (see `serve`'s use of `cancel`).
    async fn read_message<S>(
        stream: &mut S,
        n: usize,
    ) -> std::io::Result<Option<(ExchangeHeader, Vec<AlignedVec>, usize)>>
    where
        S: AsyncRead + Unpin,
    {
        let Some(header) = ExchangeHeader::read(n, stream).await? else {
            return Ok(None);
        };
        if inject_fault("server failure") {
            return Err(std::io::Error::other("simulated server failure"));
        }

        let payload_lens = header.payload_lens.iter().copied().map(|len| len as usize);
        let bytes = ExchangeHeader::len_for_count(n) + payload_lens.clone().sum::<usize>();
        let mut data = Vec::with_capacity(n);
        for len in payload_lens {
            // Read the payload into an `AlignedVec` so that we can pass it
            // to `rkyv` later without copying.
            //
            // # Safety
            //
            // [std::slice::from_raw_parts_mut] has 4 undefined behavior
            // conditions which we satisfy as follows:
            //
            // - Our pointer is nonnull and valid for reads and writes
            //   (because of MaybeUninit) and aligned properly (no
            //   alignment is needed).
            //
            // - The data is initialized (because of MaybeUninit).
            //
            // - There's no aliasing.
            //
            // - The slice has limited size.
            let mut payload = AlignedVec::with_capacity(len);
            let pointer = payload.as_mut_ptr() as *mut MaybeUninit<u8>;
            let mut slice = unsafe { std::slice::from_raw_parts_mut(pointer, len) };
            while !slice.is_empty() {
                // At EOF, `read_buf` returns 0 forever.
                if stream.read_buf(&mut slice).await? == 0 {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
            }
            unsafe { payload.set_len(len) };
            data.push(payload);
        }
        Ok(Some((header, data, bytes)))
    }

    async fn serve(mut self) -> std::io::Result<()> {
        let has_magic = tokio::select! {
            result = with_handshake_timeout(read_exchange_magic(&mut self.stream)) => result?,
            () = self.cancel.cancelled() => return Ok(()),
        };
        if !has_magic {
            return Ok(());
        }
        let exchange_uuid = tokio::select! {
            result = with_handshake_timeout(self.stream.read_u128_le()) => Uuid::from_u128(result?),
            () = self.cancel.cancelled() => return Ok(()),
        };
        if exchange_uuid != self.exchange_uuid {
            // A client of another runtime, such as one that ran on the same
            // address before.  Close the connection before it takes over the
            // slot of a real peer or delivers to an exchange.  Without the
            // magic back, the client's `connect` fails, so it waits before it
            // tries again.
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "connection has exchange UUID {exchange_uuid}, not {}",
                    self.exchange_uuid
                ),
            ));
        }
        self.stream.write_all(&EXCHANGE_MAGIC).await?;
        self.stream.flush().await?;
        let receivers = self.layout.local_workers();
        while let Some((header, data, bytes)) = tokio::select! {
            result = Self::read_message(&mut self.stream, receivers.len()) => result?,
            // Reading a message is pure I/O with no visible side effect, so
            // it's safe to abandon here at any point -- unlike a forced task
            // abort, this can never leave a sequence number claimed without a
            // matching delivery.  Checking here (rather than only between
            // messages) also lets a takeover respond promptly even if this
            // connection is stuck mid-read on a socket that TCP hasn't yet
            // noticed is dead.
            () = self.cancel.cancelled() => return Ok(()),
        } {
            let start = Instant::now();
            let exchange_id = header.exchange_id;
            let sequence = header.sequence;
            let sender = header.sender as usize;
            let n = receivers.len();

            let sending_host_idx = self
                .layout
                .worker_idx_to_host_idx(sender)
                .expect("valid sender index");
            if let Some(handle) = self.self_handle.take() {
                // Identify this connection by the sender and message type of
                // its first message, then take over its (host, message type)
                // slot: if a previous connection is still delivering for the
                // same pair (e.g. a reconnection whose old connection hasn't
                // yet noticed its socket is dead), cancel it and wait for it
                // to fully exit before processing any message on this
                // connection, so the two can never overlap.
                self.directory
                    .take_over_connection(
                        sending_host_idx,
                        header.message_type,
                        self.cancel.clone(),
                        handle,
                    )
                    .await;
            }

            if sequence == PING_SEQUENCE {
                // A liveness probe: the sender doesn't wait for or need a
                // reply, so just skip it rather than running it through
                // delivery or the sequence counter.
                continue;
            }

            let ExchangeGet {
                delivery,
                next_sequence,
            } = match self.directory.get(
                exchange_id,
                sending_host_idx,
                header.message_type,
                sequence,
            ) {
                Ok(get) => get,
                Err(error @ ExchangeGetError::InvalidSequence { .. }) => {
                    // I don't think this error should occur in practice.
                    // However, distributed systems are tricky and I am not 100%
                    // confident of that.  If it does occur in practice, it is
                    // better to log it as an error and continue operating than
                    // to fail.
                    error!(
                        "failed to deliver {sequence} from {sender} to {receivers:?}: {error:?}"
                    );
                    continue;
                }
                Err(error) => {
                    panic!(
                        "failed to deliver {sequence} from {sender} to {receivers:?}: {error:?}"
                    );
                }
            };
            Span::new("receive")
                .with_start(start)
                .with_category("Exchange")
                .with_tooltip(|| {
                    if let Some(delivery) = &delivery {
                        format!(
                            "{} receive {} seq {sequence} from worker {sender}",
                            delivery.name(),
                            HumanBytes::from(bytes),
                        )
                    } else {
                        format!("receive duplicate seq {sequence} (expected {next_sequence}) from worker {sender}")
                    }
                })
                .record();

            EXCHANGE_MESSAGES_RECEIVED.fetch_add(n, Ordering::Relaxed);
            if let Some(delivery) = delivery {
                delivery.received(sender, header.round, data).await;
            } else {
                DUPLICATE_EXCHANGE_MESSAGES_RECEIVED.fetch_add(n, Ordering::Relaxed);
            }

            // Tell the client it can stop buffering this message.
            self.stream.write_u64_le(next_sequence).await?;
            self.stream.flush().await?;
        }
        Ok(())
    }
}

pub struct ExchangeClients {
    runtime: WeakRuntime,

    /// Cached `runtime.layout()`.
    layout: Layout,

    /// Listens for connections from other hosts.
    ///
    /// We create this lazily upon the first attempt to connect to other hosts.
    /// If we create it before we've completely initialized the circuit, then we
    /// might not have created all of the exchanges yet when some other host
    /// tries to send data to one.
    listener: OnceCell<Option<ExchangeListener>>,

    /// Maps from a range of worker IDs to the RPC clients used to contact those
    /// workers.  Only worker IDs for remote workers appear in the map.
    ///
    /// We use one RPC client per [MessageType] per [Host].
    clients: Vec<(Host, EnumMap<MessageType, OnceCell<ExchangeClient>>)>,

    /// Bytes of queued but unacknowledged messages that each client in
    /// `clients` admits, from `dev_tweaks.exchange_channel_capacity_bytes`.
    ///
    /// We read it here, where we still have the [Runtime], because the clients
    /// connect from the Tokio runtime's threads, where the dev tweaks are not
    /// in scope.
    channel_capacity_bytes: usize,

    /// TLS for connections to and from other hosts, if any.
    tls: Option<ExchangeTls>,

    /// Cached `runtime.exchange_uuid()`.
    exchange_uuid: Uuid,
}

impl ExchangeClients {
    pub fn for_runtime(runtime: &Runtime) -> Arc<ExchangeClients> {
        runtime
            .local_store()
            .entry(ClientsId)
            .or_insert_with(|| {
                // Create clients for remote exchange.
                Arc::new(ExchangeClients::new(runtime))
            })
            .clone()
    }

    fn new(runtime: &Runtime) -> ExchangeClients {
        Self {
            layout: runtime.layout().clone(),
            runtime: runtime.downgrade(),
            listener: Default::default(),
            clients: runtime
                .layout()
                .other_hosts()
                .map(|host| (host.clone(), Default::default()))
                .collect(),
            channel_capacity_bytes: runtime.dev_tweaks().exchange_channel_capacity_bytes(),
            tls: runtime.exchange_tls(),
            exchange_uuid: runtime.exchange_uuid(),
        }
    }

    /// Returns a client for `worker`, which must be a remote worker ID, first
    /// establishing a connection if there isn't one yet.
    pub async fn connect(&self, worker: usize, message_type: MessageType) -> &ExchangeClient {
        self.listener
            .get_or_init(|| async {
                if let Some(runtime) = self.runtime.upgrade()
                    && let Some(listener) = runtime.take_exchange_listener()
                {
                    let directory = ExchangeDirectory::for_runtime(&runtime);
                    Some(ExchangeListener::new(
                        listener,
                        directory.downgrade(),
                        self.layout.clone(),
                        self.exchange_uuid,
                        runtime.downgrade(),
                        self.tls
                            .as_ref()
                            .map(|tls| TlsAcceptor::from(tls.server.clone())),
                    ))
                } else {
                    None
                }
            })
            .await;

        let (host, cell) = self
            .clients
            .iter()
            .find(|(host, _client)| host.workers.contains(&worker))
            .unwrap();
        cell[message_type]
            .get_or_init(|| {
                ExchangeClient::new(
                    message_type,
                    host.address,
                    &host.workers,
                    self.channel_capacity_bytes,
                    self.exchange_uuid,
                    self.tls
                        .as_ref()
                        .map(|tls| TlsConnector::from(tls.client.clone())),
                )
            })
            .await
    }

    /// Waits until every `message_type` channel to a remote host is under its
    /// capacity.
    ///
    /// The caller names the message type it sends.  Waiting on the others
    /// would couple unrelated flow control: synchronous exchange discards the
    /// waiters from its own sends, because it drains each message before it
    /// sends the next one, and its delivery path parks until the receiving
    /// workers have consumed the previous round.  Waiting on a synchronous
    /// channel here would therefore make one host's progress depend on how far
    /// another host has advanced within a step.
    pub async fn wait(&self, message_type: MessageType) {
        for (_, clients) in &self.clients {
            if let Some(client) = clients[message_type].get() {
                client.wait().await;
            }
        }
    }
}

struct CallbackInner {
    cb: Option<Box<dyn Fn() + Send + Sync>>,
}

impl CallbackInner {
    fn empty() -> Self {
        Self { cb: None }
    }

    fn new<F>(cb: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        let cb = Box::new(cb) as Box<dyn Fn() + Send + Sync>;
        Self { cb: Some(cb) }
    }
}

struct Callback(AtomicPtr<CallbackInner>);

impl Default for Callback {
    fn default() -> Self {
        Self::empty()
    }
}

impl Callback {
    fn empty() -> Self {
        Self(AtomicPtr::new(Box::into_raw(Box::new(
            CallbackInner::empty(),
        ))))
    }

    fn set_callback(&self, cb: impl Fn() + Send + Sync + 'static) {
        let old_callback = self.0.swap(
            Box::into_raw(Box::new(CallbackInner::new(cb))),
            Ordering::AcqRel,
        );

        let old_callback = unsafe { Box::from_raw(old_callback) };
        drop(old_callback);
    }

    fn call(&self) {
        if let Some(cb) = &unsafe { &*self.0.load(Ordering::Acquire) }.cb {
            cb()
        }
    }
}

#[derive(Clone, Debug)]
pub enum Mailbox<T> {
    Tx(FBuf),
    Rx(AlignedVec),
    Plain(T),
}

impl<T> Mailbox<T> {
    pub fn into_plain(self) -> Option<T> {
        match self {
            Self::Plain(item) => Some(item),
            _ => None,
        }
    }
    pub fn into_tx(self) -> Option<FBuf> {
        match self {
            Mailbox::Tx(bytes) => Some(bytes),
            Mailbox::Rx(_) | Mailbox::Plain(_) => None,
        }
    }
    fn deserialize<D>(self, deserialize: D) -> T
    where
        D: Fn(AlignedVec) -> T,
    {
        match self {
            Mailbox::Plain(item) => item,
            Mailbox::Tx(_) => unreachable!(),
            Mailbox::Rx(bytes) => deserialize(bytes),
        }
    }
}

/// The state of one worker, in its role as a receiver, in an [Exchange].
#[derive(Default)]
struct ReceiverState {
    /// Counts the number of messages received in the current round of
    /// communication.  The receiver must wait until it has all `npeers`
    /// messages before reading all of them from mailboxes in one pass.
    full_mailboxes: AtomicUsize,

    /// Notified when all `npeers` messages are ready.
    notify: Notify,
}

/// The state of one worker, in its role as a sender, in an [Exchange].
#[derive(Default)]
struct SenderState {
    /// Counts the local mailboxes that hold data from this sender that their
    /// receivers have not yet taken.  Delivery from the sender waits until
    /// this is 0, then sets it to `local_workers.len()` and writes all of the
    /// mailboxes in one pass.
    full_mailboxes: AtomicUsize,

    /// Invoked when `full_mailboxes` drops to 0.
    callback: Callback,

    /// Notified when `full_mailboxes` drops to 0.
    notify: Notify,

    /// For a local sender, the round of its next message to remote hosts
    /// (see [ExchangeHeader::round]).
    next_send_round: AtomicU64,

    /// For a remote sender, the rounds of its messages received here.
    receive_rounds: Mutex<ReceiveRounds>,
}

/// The rounds received from one remote sender in an [Exchange] (see
/// [ExchangeHeader::round]).
#[derive(Default)]
struct ReceiveRounds {
    /// The round to deliver next.  It advances to `r + 1` as soon as round
    /// `r` claims the receivers' mailboxes, before round `r` is delivered, so
    /// that it is never behind a round that the receivers have taken.
    next: u64,

    /// A round that arrived before it was `next`, with its data.  A sender's
    /// big and small messages travel over different connections, so its round
    /// `r + 1` can arrive while round `r` is still in flight.
    ///
    /// There can be only one.  Every worker on the sending host pushes its
    /// round `r` of an exchange before any of them pushes round `r + 1` (a
    /// worker can push round `r + 1` only after every local receiver,
    /// including each sender itself, has taken round `r`, and a worker takes
    /// round `r` only after its own `send_all` for round `r` returns).  So the
    /// sender's round `r + 2` can arrive only after its host has every
    /// worker's round `r + 1`, which the workers here send only after the
    /// receivers here have taken the sender's round `r`, which in turn claimed
    /// the mailboxes and made `next` at least `r + 1`.
    early: Option<(u64, Vec<AlignedVec>)>,
}

/// `Exchange` is an N-to-N communication primitive that partitions data across
/// multiple concurrent threads.
///
/// An instance of `Exchange` is shared by threads that communicate in rounds.
/// In each round each peer _first_ sends exactly one data value to every other
/// peer (and itself) and then receives one value from each peer.  The send
/// operation can only proceed when all peers have retrieved data produced at
/// the previous round.  Likewise, the receive operation can proceed once all
/// incoming values are ready for the current round.
pub(crate) struct Exchange<T> {
    /// Unique identifier within the circuit.
    exchange_id: ExchangeId,

    /// Identifies the `ExchangeReceiver` operator for use in profile data.
    name: OperatorName,

    /// The number of communicating peers.
    npeers: usize,

    /// Range of worker IDs on the local host.
    local_workers: Range<usize>,

    /// The state of each worker as a receiver, indexed by worker.  Only the
    /// local workers' entries are used.  Padded to a cache line because
    /// senders on many threads update different receivers' counters.
    receivers: Vec<CachePadded<ReceiverState>>,

    /// The state of each worker as a sender, indexed by worker.  Padded to a
    /// cache line for the same reason as `receivers`.
    senders: Vec<CachePadded<SenderState>>,

    /// The RPC clients to contact remote hosts.
    clients: Arc<ExchangeClients>,

    /// `npeers^2` mailboxes, one for each sender/receiver pair.  Each mailbox
    /// is accessed by exactly two threads, so contention is low.
    ///
    /// We only use the mailboxes where either the sender or the receiver is one
    /// of our local workers. In the diagram below, L is mailboxes used for
    /// local exchange, S mailboxes used for sending RPC exchange, and R
    /// mailboxes used for receiving exchange via RPC:
    ///
    /// ```text
    ///           <-------receivers------->
    ///                  local
    ///                 workers
    /// ^         -------------------------
    /// |         |     |RRRRR|     |     |
    ///           |     |RRRRR|     |     |
    /// s         |-----|-----|-----|-----|
    /// e  local  |SSSSS|LLLLL|SSSSS|SSSSS|
    /// n workers |SSSSS|LLLLL|SSSSS|SSSSS|
    /// d         |-----|-----|-----|-----|
    /// e         |     |RRRRR|     |     |
    /// r         |     |RRRRR|     |     |
    /// s         |-----|-----|-----|-----|
    ///           |     |RRRRR|     |     |
    /// |         |     |RRRRR|     |     |
    /// v         |-----|-----|-----|-----|
    /// ```
    mailboxes: Vec<Mutex<Option<Mailbox<T>>>>,

    /// The amount of time deserializing remote exchange data.
    deserialization_usecs: AtomicU64,

    /// The number of bytes serialized.
    deserialized_bytes: AtomicUsize,

    /// When the exchange is active.
    activity: ExchangeActivity,
}

// Stop Rust from complaining about unused field.
#[allow(dead_code)]
struct ExchangeListener(DropGuard);

impl ExchangeListener {
    /// Accepts connections from other hosts on `listener` and serves each one
    /// in a task of its own.
    ///
    /// # Arguments
    ///
    /// * `listener` - the socket to accept connections on.
    /// * `directory` - the exchanges that receive the messages.
    /// * `layout` - the layout of the runtime's hosts.
    /// * `exchange_uuid` - the UUID that a client must send to connect.
    /// * `runtime` - the runtime, to report a failure or a panic in a task to.
    fn new(
        listener: std::net::TcpListener,
        directory: WeakExchangeDirectory,
        layout: Layout,
        exchange_uuid: Uuid,
        runtime: WeakRuntime,
        tls: Option<TlsAcceptor>,
    ) -> Self {
        let token = CancellationToken::new();
        let drop = token.clone().drop_guard();
        TOKIO.spawn(async move {
            let listener = match Self::accept_on(listener) {
                Ok(listener) => listener,
                Err(error) => {
                    // Without a listener, the workers would wait forever for
                    // the other hosts' messages.
                    if let Some(runtime) = runtime.upgrade() {
                        runtime.report_task_panic(
                            "accepting connections for exchange with other hosts",
                            &error.to_string(),
                        );
                    }
                    return;
                }
            };

            while let Some(stream) = tokio::select! {
                stream = listener.accept() => Some(stream),
                _ = token.cancelled() => None,
            } {
                match stream {
                    Ok((stream, address)) => {
                        let layout = layout.clone();
                        let directory = directory.clone();
                        let runtime = runtime.clone();
                        let tls = tls.clone();
                        // `ExchangeServer` needs its own join handle to
                        // register itself with the `ConnectionRegistry` (see
                        // `ExchangeServer::serve`), which isn't available
                        // until after `tokio::spawn` returns.  Send it in
                        // through a oneshot channel; the task's first action
                        // is to await it, so it can't race ahead of the send
                        // below.
                        let cancel = CancellationToken::new();
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        let handle = tokio::spawn(async move {
                            let self_handle = rx.await.ok();
                            let result = AssertUnwindSafe(async {
                                stream.set_nodelay(true)?;
                                // The handshake runs here, not in the accept
                                // loop, so that a slow client cannot hold up
                                // other connections.
                                let stream: Box<dyn ExchangeStream> = match tls {
                                    None => Box::new(stream),
                                    Some(acceptor) => Box::new(
                                        with_handshake_timeout(acceptor.accept(stream)).await?,
                                    ),
                                };
                                ExchangeServer {
                                    layout,
                                    exchange_uuid,
                                    directory,
                                    stream,
                                    cancel,
                                    self_handle,
                                }
                                .serve()
                                .await
                            });
                            // The panic hook reports only panics on the
                            // runtime's threads.  Report a panic here too, or
                            // the workers could wait forever for the message
                            // that this task was delivering.
                            let result = match result.catch_unwind().await {
                                Ok(result) => result,
                                Err(payload) => {
                                    if let Some(runtime) = runtime.upgrade() {
                                        runtime.report_task_panic(
                                            &format!("receiving exchange messages from {address}"),
                                            &*payload,
                                        );
                                    }
                                    resume_unwind(payload);
                                }
                            };
                            // Other errors are dropped connections, which the
                            // sending side reports.  Only the receiving side
                            // sees bad data or a refused or stalled TLS
                            // handshake, so it reports it here.
                            if let Err(error) = &result
                                && matches!(
                                    error.kind(),
                                    std::io::ErrorKind::InvalidData | std::io::ErrorKind::TimedOut
                                )
                            {
                                warn!("closing exchange connection from {address}: {error}");
                            }
                            result
                        });
                        let _ = tx.send(handle);
                    }
                    Err(error) => warn!("Error accepting connection: {error}"),
                }
            }
        });
        Self(drop)
    }

    /// Converts `listener` for Tokio.  Must run in a Tokio runtime.
    fn accept_on(listener: std::net::TcpListener) -> std::io::Result<TcpListener> {
        listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(listener)?;
        info!("accepting connections on {}", listener.local_addr()?);
        Ok(listener)
    }
}

impl<T> Exchange<T>
where
    T: Clone + Debug + Send + 'static,
{
    /// Create a new exchange operator for `npeers` communicating threads.
    fn new(
        runtime: &Runtime,
        clients: Arc<ExchangeClients>,
        exchange_id: ExchangeId,
        directory: &ExchangeDirectory,
        activity: ExchangeActivity,
    ) -> Arc<Self> {
        let npeers = Runtime::num_workers();
        let mailboxes: Vec<Mutex<Option<Mailbox<T>>>> =
            (0..npeers * npeers).map(|_| Default::default()).collect();

        let layout = runtime.layout();
        let npeers = layout.n_workers();

        let exchange = Arc::new(Self {
            exchange_id,
            name: OperatorName::new("ExchangeReceiver"),
            npeers,
            local_workers: layout.local_workers(),
            clients,
            receivers: (0..npeers).map(|_| CachePadded::default()).collect(),
            senders: (0..npeers).map(|_| CachePadded::default()).collect(),
            mailboxes,
            deserialization_usecs: AtomicU64::new(0),
            deserialized_bytes: AtomicUsize::new(0),
            activity: if runtime.dev_tweaks().optimize_input_during_commit()
                && !runtime.allow_input_during_commit()
            {
                activity
            } else {
                ExchangeActivity::AllSteps
            },
        });

        directory.insert(exchange_id, exchange.clone());

        exchange
    }

    pub fn exchange_id(&self) -> ExchangeId {
        self.exchange_id
    }

    /// Returns an index for the sender/receiver pair.
    fn mailbox_index(&self, sender: usize, receiver: usize) -> usize {
        debug_assert!(sender < self.npeers);
        debug_assert!(receiver < self.npeers);
        sender * self.npeers + receiver
    }

    /// Locks and returns the mailbox for the sender/receiver pair.
    fn mailbox(&self, sender: usize, receiver: usize) -> MutexGuard<'_, Option<Mailbox<T>>> {
        self.mailboxes[self.mailbox_index(sender, receiver)]
            .lock()
            .unwrap()
    }

    /// Create a new `Exchange` instance if an instance with the same id
    /// (created by another thread) does not yet exist within `runtime`.
    /// The number of peers will be set to `runtime.num_workers()`.
    pub(crate) fn with_runtime(
        runtime: &Runtime,
        exchange_id: ExchangeId,
        activity: ExchangeActivity,
    ) -> Arc<Self> {
        // It's tempting to move the following calls to create the
        // `ExchangeDirectory` and `ExchangeClients` into `Exchange::new`, but
        // don't do it: all three of these access `runtime.local_store` and
        // nesting them creates deadlocks at runtime.
        let directory = ExchangeDirectory::for_runtime(runtime);
        let clients = ExchangeClients::for_runtime(runtime);
        runtime
            .local_store()
            .entry(ExchangeCacheId::new(exchange_id))
            .or_insert_with(|| Exchange::new(runtime, clients, exchange_id, &directory, activity))
            .value()
            .clone()
    }

    /// Register callback to be invoked whenever the `ready_to_send` condition
    /// becomes true.
    ///
    /// The callback can be setup at most once (e.g., when a scheduler attaches
    /// to the circuit) and cannot be unregistered.  Notifications delivered
    /// before the callback is registered are lost.  The client should call
    /// `ready_to_send` after installing the callback to check the status.
    ///
    /// After the callback has been registered, notifications are delivered with
    /// at-least-once semantics: a notification is generated whenever the
    /// status changes from not ready to ready, but spurious notifications
    /// can occur occasionally.  Therefore, the user must check the status
    /// explicitly by calling `ready_to_send` or be prepared that `try_send_all`
    /// can fail.
    pub(crate) fn register_sender_callback<F>(&self, sender: usize, cb: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        debug_assert!(sender < self.npeers);
        self.senders[sender].callback.set_callback(cb);
    }

    pub fn ready_to_send(&self, sender: usize) -> bool {
        self.senders[sender].full_mailboxes.load(Ordering::Acquire) == 0
    }

    /// Delivers `round` from remote `sender`, which must be the next round to
    /// deliver from it, then each early round that follows it.
    ///
    /// Delivering a round waits until the receivers take the previous round,
    /// which can need other senders' messages that are queued behind `round`
    /// on the connection that brought it.  So the caller, which serves that
    /// connection, delivers only `round`, and a new task delivers each early
    /// round after it.  Claiming the mailboxes orders the deliveries: a round
    /// claims them only after the receivers take the round before it.
    fn deliver_rounds(
        self: Arc<Self>,
        sender: usize,
        round: u64,
        data: Vec<AlignedVec>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            self.wait_for_ready_to_send(sender).await;

            // Advance `next` before delivering `round`, because the receivers
            // can take `round` as soon as it is delivered, and then the sender
            // can go on to round `round + 2`.
            let early = {
                let mut rounds = self.senders[sender].receive_rounds.lock().unwrap();
                rounds.next = round + 1;
                rounds
                    .early
                    .take_if(|(early, _)| *early == round + 1)
                    .map(|(_, data)| data)
            };

            for (receiver, data) in zip(self.local_workers.clone(), data) {
                self.deliver(sender, receiver, Mailbox::Rx(data));
            }
            if let Some(data) = early {
                TOKIO.spawn(self.clone().deliver_rounds(sender, round + 1, data));
            }
        })
    }

    /// Waits until all the mailboxes to receive data from `sender` are empty.
    async fn wait_for_ready_to_send(&self, sender: usize) {
        fn ready_to_send<T>(this: &Exchange<T>, sender: usize) -> bool {
            this.senders[sender]
                .full_mailboxes
                .compare_exchange(
                    0,
                    this.local_workers.len(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        }

        // Wait for the receivers to have empty mailboxes first.
        if !ready_to_send(self, sender) {
            let _parked = ParkingFor::new(ParkReason::Peers);
            loop {
                let notify = self.senders[sender].notify.notified();
                if ready_to_send(self, sender) {
                    break;
                }
                notify.await;
            }
        }
    }

    pub(crate) async fn send_all_with_serializer<F>(
        self: &Arc<Self>,
        global_node_id: &Arc<String>,
        data: impl Iterator<Item = T>,
        mut serialize: F,
    ) where
        F: FnMut(T) -> FBuf + Send + Sync,
    {
        self.send_all(
            global_node_id,
            data.zip(WorkerLocations::new())
                .map(|(data, location)| match location {
                    WorkerLocation::Local => Mailbox::Plain(data),
                    WorkerLocation::Remote => Mailbox::Tx(serialize(data)),
                }),
        )
        .await
    }

    fn deliver(&self, sender: usize, receiver: usize, item: Mailbox<T>) {
        let mut mailbox = self.mailbox(sender, receiver);
        assert!(mailbox.is_none());
        *mailbox = Some(item);

        let receiver_state = &self.receivers[receiver];
        let old_counter = receiver_state.full_mailboxes.fetch_add(1, Ordering::AcqRel);
        if old_counter >= self.npeers - 1 {
            receiver_state.notify.notify_waiters();
        }
    }

    /// Write all outgoing messages for this worker to mailboxes, first waiting
    /// for the mailboxes to become available if any of them are not empty yet.
    ///
    /// Values to be sent are retrieved from the `data` iterator, with the
    /// first value delivered to receiver 0, second value delivered to receiver
    /// 1, and so on.
    ///
    /// # Panics
    ///
    /// Panics if `data` yields fewer than `self.npeers` items.
    pub(crate) async fn send_all(
        self: &Arc<Self>,
        global_node_id: &Arc<String>,
        mut data: impl Iterator<Item = Mailbox<T>>,
    ) {
        let sender = Runtime::worker_index();

        self.wait_for_ready_to_send(sender).await;

        // Every call sends one message to each remote host, so one round
        // counter per sender serves all of them.
        let round = self.senders[sender]
            .next_send_round
            .fetch_add(1, Ordering::Relaxed);

        let runtime = Runtime::runtime().unwrap();
        let layout = runtime.layout();
        let worker_locations = WorkerLocations::for_layout(layout);
        for receivers in layout.all_hosts() {
            match worker_locations[receivers.start] {
                WorkerLocation::Local => {
                    for receiver in receivers.clone() {
                        let item = data.next().expect("data should include one item per peer");
                        self.deliver(sender, receiver, item);
                    }
                }
                WorkerLocation::Remote => {
                    let items = receivers
                        .clone()
                        .map(|_| {
                            data.next()
                                .expect("data should include one item per peer")
                                .into_tx()
                                .expect("remote mailboxes should always be serialized")
                        })
                        .collect_vec();

                    let message_type = MessageType::Synchronous(MessageSize::from_bytes(
                        items.iter().map(|fbuf| fbuf.len()).sum(),
                    ));

                    // We discard the return value that could allow us to wait
                    // for the channel tx buffer to drain, because exchange is
                    // synchronous, meaning that it will drain before we send
                    // the next message.  Big and small messages use different
                    // connections, so they may arrive out of order; `round`
                    // lets the receiver put them back in order (see
                    // [ReceiveRounds]).
                    let _ = self
                        .clients
                        .connect(receivers.start, message_type)
                        .await
                        .send(
                            global_node_id.clone(),
                            self.exchange_id,
                            sender,
                            round,
                            items,
                        );
                }
            }
        }
    }

    /// Read all incoming messages for this worker, waiting for data to arrive
    /// as needed.
    ///
    /// When the data is ready, but before reading it, this method swaps
    /// `start_wait_usecs` with 0 and returns the old value along with the data.
    /// This allows the caller to obtain the waiting time incurred just after it
    /// became ready.
    pub(crate) async fn receive_all<D>(
        &self,
        deserialize: D,
        start_wait_usecs: Option<&AtomicU64>,
    ) -> (Vec<T>, Option<u64>)
    where
        D: Fn(AlignedVec) -> T,
    {
        let receiver = Runtime::worker_index();
        fn may_receive<T>(exchange: &Exchange<T>, receiver: usize) -> bool {
            exchange.receivers[receiver]
                .full_mailboxes
                .compare_exchange(exchange.npeers, 0, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        }
        if !may_receive(self, receiver) {
            let _parked = ParkingFor::new(ParkReason::Peers);
            loop {
                let notifier = self.receivers[receiver].notify.notified();
                if may_receive(self, receiver) {
                    break;
                }
                notifier.await;
            }
        }

        let start_wait_usecs = start_wait_usecs.and_then(|v| {
            let start_wait_usecs = v.swap(0, Ordering::Acquire);
            (start_wait_usecs != 0).then_some(start_wait_usecs)
        });

        let mut data = Vec::with_capacity(self.npeers);
        for sender in 0..self.npeers {
            let mailbox = self.mailbox(sender, receiver).take().unwrap();
            data.push(mailbox.deserialize(&deserialize));
            let sender_state = &self.senders[sender];
            let old_counter = sender_state.full_mailboxes.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(old_counter > 0);
            if old_counter == 1 {
                sender_state.callback.call();
                sender_state.notify.notify_waiters();
            }
        }

        (data, start_wait_usecs)
    }
}

impl<T> ExchangeDelivery for Exchange<T>
where
    T: Clone + Debug + Send + 'static,
{
    fn name(&self) -> Arc<String> {
        self.name.get()
    }

    fn received(
        self: Arc<Self>,
        sender: usize,
        round: u64,
        data: Vec<AlignedVec>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            // Deliver `round` now only if it is the next round from `sender`.
            // Keep an early round for later, so that the connection that
            // brought it can go on to its next message without waiting.
            {
                let mut rounds = self.senders[sender].receive_rounds.lock().unwrap();
                if round < rounds.next {
                    error!(
                        "exchange {}: dropping round {round} from worker {sender}, which was already delivered (next round is {})",
                        self.exchange_id, rounds.next
                    );
                    return;
                } else if round > rounds.next {
                    if round > rounds.next + 1 {
                        error!(
                            "exchange {}: round {round} from worker {sender} arrived while waiting for round {}",
                            self.exchange_id, rounds.next
                        );
                    }
                    assert!(
                        rounds.early.is_none(),
                        "exchange {}: round {round} from worker {sender} arrived while round {} was already waiting for round {}",
                        self.exchange_id,
                        rounds.early.as_ref().unwrap().0,
                        rounds.next
                    );
                    rounds.early = Some((round, data));
                    return;
                }
            }
            self.deliver_rounds(sender, round, data).await
        })
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Phase {
    Active,
    Flush,
    Commit,
}

impl Phase {
    fn is_inactive(&self, activity: ExchangeActivity) -> bool {
        *self == Phase::Commit && activity == ExchangeActivity::InputOnly
    }
}

/// Operator that partitions incoming data across all workers.
///
/// This operator works in tandem with [`ExchangeReceiver`], which reassembles
/// the data on the receiving side.  Together they implement an all-to-all
/// communication mechanism, where at every clock cycle each worker partitions
/// its incoming data into `N` values, one for each worker, using a
/// user-provided closure.  It then reads values sent to it by all peers and
/// reassembles them into a single value using another user-provided closure.
///
/// The exchange mechanism is split into two operators, so that after sending
/// the data the circuit does not need to block waiting for its peers to finish
/// sending and can instead schedule other operators.
///
/// ```text
///                    ExchangeSender  ExchangeReceiver
///                       ┌───────┐      ┌───────┐
///                       │       │      │       │
///        ┌───────┐      │       │      │       │          ┌───────┐
///        │source ├─────►│       │      │       ├─────────►│ sink  │
///        └───────┘      │       │      │       │          └───────┘
///                       │       ├───┬─►│       │
///                       │       │   │  │       │
///                       └───────┘   │  └───────┘
/// WORKER 1                          │
/// ──────────────────────────────────┼──────────────────────────────
/// WORKER 2                          │
///                                   │
///                       ┌───────┐   │  ┌───────┐
///                       │       ├───┴─►│       │
///        ┌───────┐      │       │      │       │          ┌───────┐
///        │source ├─────►│       │      │       ├─────────►│ sink  │
///        └───────┘      │       │      │       │          └───────┘
///                       │       │      │       │
///                       │       │      │       │
///                       └───────┘      └───────┘
///                    ExchangeSender  ExchangeReceiver
/// ```
///
/// `ExchangeSender` doesn't have a public constructor and must be instantiated
/// using the [`new_exchange_operators`] function, which creates an
/// [`ExchangeSender`]/[`ExchangeReceiver`] pair of operators and connects them
/// to their counterparts in other workers as in the diagram above.
///
/// An [`ExchangeSender`]/[`ExchangeReceiver`] pair is added to a circuit using
/// the [`Circuit::add_exchange`](`crate::circuit::Circuit::add_exchange`)
/// method, which registers a dependency between them, making sure that
/// `ExchangeSender` is evaluated before `ExchangeReceiver`.
///
/// # Multihost
///
/// Workers can reside in different processes that need to exchange data over a
/// network.  There is little reason to do this if the processes are on the same
/// host, so we call this "multihost" exchange.  We tend to speak of processes
/// and hosts interchangeably in this context.
///
/// Multihost exchange works mostly as shown in the diagram above, except that
/// there is a network in the middle.  Suppose that we have two hosts with two
/// workers each, even though they ordinarily would have more than that.  Each
/// host listens on a network port with a single `ExchangeListener` and
/// constructs one `ExchangeClient` for each remote host.  Data destined to a
/// worker on the same host uses local mechanisms; data destined to a worker on
/// a different host flows through an appropriate `ExchangeClient` to the remote
/// `ExchangeListener` to the correct worker.
///
/// The diagram below shows how ExchangeSender in worker 1 (ES1) sends data to
/// the ExchangeReceivers (ERs) for other workers.  Data for workers 1 and 2
/// stays on the same host, so it goes directly.  Data for workers 3 and 4
/// passes through the local ExchangeClient (EC1) to the remote ExchangeListener
/// (EL2), which delivers it to the remote ExchangeReceivers.
///
/// ```text
///     ┌───┐      ┌───┐
///  ──►│ES1│──┬──>│ER1│   Worker 1
///     └───┘  │   └───┘
///            │
///     ┌───┐  │   ┌───┐
///  ──►│ES2│  ├──>│ER2│   Worker 2
///     └───┘  │   └───┘
///            ↓
///          ┌───┐
///          │EC1│
///          └───┘
///            │
/// HOST 1     │
/// ───NETWORK CONNECTION───────────────────────────────────────────
/// HOST 2     │
///            ↓
///          ┌───┐
///          │EL2│
///          └───┘
///            │
///     ┌───┐  │   ┌───┐
///  ──►│ES3│  ├──>│ER3│   Worker 3
///     └───┘  │   └───┘
///            │
///     ┌───┐  │   ┌───┐
///  ──►│ES4│  └──>│ER4│   Worker 4
///     └───┘      └───┘
/// ```
///
/// # Examples
///
/// The following example instantiates the circuit in the diagram above.
///
/// ```
/// # #[cfg(miri)]
/// # fn main() {}
///
/// # #[cfg(not(miri))]
/// # fn main() {
/// use dbsp::{
///     operator::{communication::new_exchange_operators, Generator},
///     circuit::{WorkerLocation, WorkerLocations},
///     operator::communication::{ExchangeActivity, Mailbox},
///     Circuit, RootCircuit, Runtime,
///     storage::file::to_bytes_dyn,
///     trace::aligned_deserialize,
/// };
///
/// const WORKERS: usize = 16;
/// const ROUNDS: usize = 10;
///
/// let hruntime = Runtime::run(WORKERS, |_parker| {
///     let circuit = RootCircuit::build(|circuit| {
///         // Create a data source that generates numbers 0, 1, 2, ...
///         let mut n: usize = 0;
///         let source = circuit.add_source(Generator::new(move || {
///             let result = n;
///             n += 1;
///             result
///         }));
///
///         // Create an `ExchangeSender`/`ExchangeReceiver pair`.
///         let (sender, receiver) = new_exchange_operators(
///             None,
///             Vec::new,
///             // Partitioning function sends a copy of the input `n` to each peer.
///             move |n, vals| {
///                 for location in WorkerLocations::new() {
///                     match location {
///                         WorkerLocation::Local => vals.push(Mailbox::Plain(n)),
///                         WorkerLocation::Remote => {
///                             vals.push(Mailbox::Tx(to_bytes_dyn(&n).unwrap()))
///                         }
///                     }
///                 }
///             },
///             |data| aligned_deserialize(&data[..]),///             // Reassemble received values into a vector.
///             |v: &mut Vec<usize>, n| v.push(n),
///             ExchangeActivity::AllSteps,
///         ).unwrap();
///
///         // Add exchange operators to the circuit.
///         let combined = circuit.add_exchange(sender, receiver, &source);
///         let mut round = 0;
///
///         // Expected output stream of`ExchangeReceiver`:
///         // [0,0,0,...]
///         // [1,1,1,...]
///         // [2,2,2,...]
///         // ...
///         combined.inspect(move |v| {
///             assert_eq!(&vec![round; WORKERS], v);
///             round += 1;
///         });
///         Ok(())
///     })
///     .unwrap()
///     .0;
///
///     for _ in 1..ROUNDS {
///         circuit.step();
///     }
/// }).expect("failed to start runtime");
///
/// hruntime.join().unwrap();
/// # }
/// ```
pub struct ExchangeSender<D, T, L>
where
    T: Send + 'static + Clone,
{
    global_node_id: Arc<String>,
    location: OperatorLocation,
    partition: L,
    outputs: Vec<Mailbox<T>>,
    exchange: Arc<Exchange<(T, bool)>>,

    // Input batch sizes.
    input_batch_stats: BatchSizeStats,

    phase: Phase,

    // The instant when the sender produced its outputs, and the
    // receiver starts waiting for all other workers to produce their
    // outputs.
    start_wait_usecs: Arc<AtomicU64>,

    phantom: PhantomData<D>,
}

impl<D, T, L> ExchangeSender<D, T, L>
where
    T: Send + 'static + Clone,
{
    fn new(
        location: OperatorLocation,
        exchange: Arc<Exchange<(T, bool)>>,
        start_wait_usecs: Arc<AtomicU64>,
        partition: L,
    ) -> Self {
        Self {
            global_node_id: Arc::new(format!("ExchangeSender {}", exchange.exchange_id)),
            location,
            partition,
            outputs: Vec::with_capacity(Runtime::num_workers()),
            exchange,
            input_batch_stats: BatchSizeStats::new(),
            phase: Phase::Active,
            start_wait_usecs,
            phantom: PhantomData,
        }
    }
}

impl<D, T, L> Operator for ExchangeSender<D, T, L>
where
    D: 'static,
    T: Send + 'static + Clone + Debug,
    L: 'static,
{
    fn name(&self) -> Cow<'static, str> {
        Cow::from("ExchangeSender")
    }

    fn init(&mut self, global_id: &GlobalNodeId) {
        self.global_node_id = Arc::new(format!("ExchangeSender {}", global_id.node_identifier()));
    }

    fn metadata(&self, meta: &mut OperatorMeta) {
        meta.extend(metadata! {
            INPUT_BATCHES_STATS => self.input_batch_stats.metadata(),
        });
    }

    fn location(&self) -> OperatorLocation {
        self.location
    }

    fn clock_start(&mut self, _scope: Scope) {}
    fn clock_end(&mut self, _scope: Scope) {}

    fn fixedpoint(&self, _scope: Scope) -> bool {
        true
    }

    fn start_transaction(&mut self) {
        self.phase = Phase::Active;
    }

    fn flush(&mut self) {
        self.phase = Phase::Flush;
    }
}

impl<D, T, L> SinkOperator<D> for ExchangeSender<D, T, L>
where
    D: Clone + Debug + NumEntries + 'static,
    T: Clone + Debug + Send + 'static,
    L: FnMut(D, &mut Vec<Mailbox<T>>) + 'static,
{
    async fn eval(&mut self, input: &D) {
        self.eval_owned(input.clone()).await
    }

    async fn eval_owned(&mut self, input: D) {
        if self.phase.is_inactive(self.exchange.activity) {
            assert_eq!(
                input.num_entries_deep(),
                0,
                "cannot process input received during commit (see [CircuitConfig::allow_input_during_commit] for more information)"
            );
            return;
        };
        let flushed = if self.phase == Phase::Flush {
            self.phase = Phase::Commit;
            true
        } else {
            false
        };

        self.input_batch_stats.add_batch(input.num_entries_deep());

        debug_assert!(self.ready());
        self.outputs.clear();
        (self.partition)(input, &mut self.outputs);
        self.start_wait_usecs
            .store(current_time_usecs(), Ordering::Release);

        let data = self.outputs.drain(..).map(|mailbox| match mailbox {
            Mailbox::Tx(mut data) => {
                data.push(flushed as u8);
                Mailbox::Tx(data)
            }
            Mailbox::Rx(_) => unreachable!(),
            Mailbox::Plain(item) => Mailbox::Plain((item, flushed)),
        });

        self.exchange.send_all(&self.global_node_id, data).await;
    }

    fn input_preference(&self) -> OwnershipPreference {
        OwnershipPreference::PREFER_OWNED
    }
}

/// Operator that receives values sent by the `ExchangeSender` operator and
/// assembles them into a single output value.
///
/// The `init` closure returns the initial value for the result.  This value
/// is updated by the `combine` closure with each value received from a remote
/// peer.
///
/// See [`ExchangeSender`] documentation for details.
pub struct ExchangeReceiver<IF, T, L, D>
where
    T: Send + 'static + Clone,
{
    location: OperatorLocation,
    init: IF,
    deserialize: D,
    combine: L,
    exchange: Arc<Exchange<(T, bool)>>,
    flush_count: usize,
    flush_complete: bool,
    start_wait_usecs: Arc<AtomicU64>,
    total_wait_time: Arc<AtomicU64>,
    phase: Phase,

    // Output batch sizes.
    output_batch_stats: BatchSizeStats,
}

impl<IF, T, L, D> ExchangeReceiver<IF, T, L, D>
where
    T: Send + 'static + Clone + Debug,
{
    pub(crate) fn new(
        location: OperatorLocation,
        exchange: Arc<Exchange<(T, bool)>>,
        init: IF,
        start_wait_usecs: Arc<AtomicU64>,
        deserialize: D,
        combine: L,
    ) -> Self {
        Self {
            location,
            init,
            combine,
            deserialize,
            exchange,
            flush_count: 0,
            flush_complete: false,
            output_batch_stats: BatchSizeStats::new(),
            start_wait_usecs,
            total_wait_time: Arc::new(AtomicU64::new(0)),
            phase: Phase::Active,
        }
    }
}

impl<IF, T, L, D> Operator for ExchangeReceiver<IF, T, L, D>
where
    IF: 'static,
    T: Send + 'static + Clone + Debug,
    L: 'static,
    D: 'static,
{
    fn name(&self) -> Cow<'static, str> {
        Cow::from("ExchangeReceiver")
    }

    fn init(&mut self, global_id: &GlobalNodeId) {
        self.exchange.name.init(global_id);
    }

    fn location(&self) -> OperatorLocation {
        self.location
    }

    fn metadata(&self, meta: &mut OperatorMeta) {
        meta.extend(metadata! {
            OUTPUT_BATCHES_STATS => self.output_batch_stats.metadata(),
            EXCHANGE_WAIT_TIME_SECONDS => MetaItem::Duration(Duration::from_micros(self.total_wait_time.load(Ordering::Acquire))),
            EXCHANGE_DESERIALIZATION_TIME_SECONDS => MetaItem::Duration(Duration::from_micros(self.exchange.deserialization_usecs.load(Ordering::Acquire))),
            EXCHANGE_DESERIALIZED_BYTES => MetaItem::bytes(self.exchange.deserialized_bytes.load(Ordering::Acquire)),
        });
    }

    fn fixedpoint(&self, _scope: Scope) -> bool {
        true
    }

    fn start_transaction(&mut self) {
        self.phase = Phase::Active;
    }

    fn flush(&mut self) {
        // println!("{} exchange_receiver::flush", Runtime::worker_index());
        self.flush_complete = false;
    }

    fn is_flush_complete(&self) -> bool {
        // println!(
        //     "{} exchange_receiver::is_flush_complete (flush_complete = {})",
        //     Runtime::worker_index(),
        //     self.flush_complete
        // );
        self.flush_complete
    }
}

pub fn pop_flushed(vec: &mut AlignedVec) -> bool {
    match vec.pop().unwrap() {
        0 => false,
        1 => true,
        _ => unreachable!(),
    }
}

impl<O, IF, T, L, D> SourceOperator<O> for ExchangeReceiver<IF, T, L, D>
where
    O: NumEntries + 'static,
    T: Clone + Debug + Send + 'static,
    IF: Fn() -> O + 'static,
    L: Fn(&mut O, T) + 'static,
    D: Fn(AlignedVec) -> T + Send + Sync + 'static,
{
    async fn eval(&mut self) -> O {
        if self.phase.is_inactive(self.exchange.activity) {
            return (self.init)();
        }

        let deserialize = |mut vec: AlignedVec| {
            let flushed = pop_flushed(&mut vec);
            let value = (self.deserialize)(vec);
            (value, flushed)
        };

        let mut combined = (self.init)();
        let (res, start_wait_usecs) = self
            .exchange
            .receive_all(deserialize, Some(&self.start_wait_usecs))
            .await;
        if let Some(start_wait_usecs) = start_wait_usecs {
            self.total_wait_time.fetch_add(
                current_time_usecs().saturating_sub(start_wait_usecs),
                Ordering::Release,
            );
        }
        for (data, flushed) in res {
            if flushed {
                self.flush_count += 1;
            }
            (self.combine)(&mut combined, data)
        }

        if self.flush_count == Runtime::num_workers() {
            // println!(
            //     "{} exchange_receiver::eval received all inputs",
            //     Runtime::worker_index()
            // );

            self.flush_complete = true;
            self.flush_count = 0;
            self.phase = Phase::Commit;
        }

        self.output_batch_stats
            .add_batch(combined.num_entries_deep());
        combined
    }
}

#[derive(Hash, PartialEq, Eq)]
struct ClientsId;

impl TypedMapKey<LocalStoreMarker> for ClientsId {
    type Value = Arc<ExchangeClients>;
}

#[derive(Hash, PartialEq, Eq)]
struct DirectoryId;

impl TypedMapKey<LocalStoreMarker> for DirectoryId {
    type Value = ExchangeDirectory;
}

/// The microsteps during which an exchange is active.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ExchangeActivity {
    /// The exchange is active in every microstep.
    ///
    /// This includes pre-commit and commit microstep.
    AllSteps,

    /// The exchange is active only during pre-commit microsteps.
    ///
    /// This allows for optimizations for exchanges used for sharding data from
    /// input operators, which don't exchange any data during commit.
    ///
    /// # Limitation
    ///
    /// The current implementation only works for operators that flush in the
    /// same (micro)step in every worker.  This is true for input operators,
    /// which flush as soon as the transaction starts committing, but it is not
    /// necessarily true for other operators.
    InputOnly,
}

/// Create an [`ExchangeSender`]/[`ExchangeReceiver`] operator pair.
///
/// See [`ExchangeSender`] documentation for details and example usage.
///
/// # Arguments
///
/// * `runtime` - [`Runtime`](`crate::circuit::Runtime`) within which operators
///   are created.
/// * `worker_index` - index of the current worker.
/// * `partition` - partitioning logic that must push exactly
///   `runtime.num_workers()` values into its vector argument
/// * `deserialize` - deserializes exchanged data that was transmitted across a network
/// * `combine` - re-assemble logic that combines values received from all peers
///   into a single output value.
///
/// # Type arguments
/// * `TI` - Type of values in the input stream consumed by `ExchangeSender`.
/// * `TO` - Type of values in the output stream produced by `ExchangeReceiver`.
/// * `TE` - Type of values sent across workers.
/// * `PL` - Type of closure that splits a value of type `TI` into
///   `runtime.num_workers()` values of type `TE`.
/// * `I` - Iterator returned by `PL`.
/// * `IF` - Type of closure used to initialize the output value of type `TO`.
/// * `CL` - Type of closure that folds `num_workers` values of type `TE` into a
///   value of type `TO`.
pub fn new_exchange_operators<TI, TO, TE, IF, PL, CL, D>(
    location: OperatorLocation,
    init: IF,
    partition: PL,
    deserialize: D,
    combine: CL,
    activity: ExchangeActivity,
) -> Option<(ExchangeSender<TI, TE, PL>, ExchangeReceiver<IF, TE, CL, D>)>
where
    TO: Clone,
    TE: Send + 'static + Clone + Debug,
    IF: Fn() -> TO + 'static,
    PL: FnMut(TI, &mut Vec<Mailbox<TE>>) + 'static,
    D: Fn(AlignedVec) -> TE + Send + Sync + 'static,
    CL: Fn(&mut TO, TE) + 'static,
{
    if Runtime::num_workers() == 1 {
        return None;
    }
    let runtime = Runtime::runtime().unwrap();

    let exchange_id = runtime.sequence_next().try_into().unwrap();
    let start_wait_usecs = Arc::new(AtomicU64::new(0));
    let exchange = Exchange::with_runtime(&runtime, exchange_id, activity);
    let sender = ExchangeSender::new(
        location,
        exchange.clone(),
        start_wait_usecs.clone(),
        partition,
    );
    let receiver = ExchangeReceiver::new(
        location,
        exchange,
        init,
        start_wait_usecs,
        deserialize,
        combine,
    );
    Some((sender, receiver))
}

/// Count of tests currently disabling fault injection (see
/// `tests::FaultInjectionDisabled`).
#[cfg(test)]
static FAULT_INJECTION_DISABLE_COUNT: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
fn inject_fault(kind: impl Display) -> bool {
    use rand::Rng as _;

    if FAULT_INJECTION_DISABLE_COUNT.load(Ordering::Relaxed) > 0 {
        return false;
    }
    if rand::thread_rng().gen_range(0..100) == 0 {
        warn!("injecting failure: {kind}");
        true
    } else {
        false
    }
}

#[cfg(not(test))]
fn inject_fault(_kind: impl Display) -> bool {
    false
}

/// How long each step of starting an exchange connection may take: the TLS
/// handshake, if any, and the exchange of [EXCHANGE_MAGIC].
/// How long an [ExchangeClient] keeps sending after its runtime is gone (see
/// [ExchangeClient::run]).
fn stopped_client_time_limit() -> Duration {
    Duration::from_secs(if cfg!(test) { 10 } else { 60 })
}

#[cfg(test)]
fn handshake_timeout() -> Duration {
    Duration::from_secs(2)
}

#[cfg(not(test))]
fn handshake_timeout() -> Duration {
    Duration::from_secs(10)
}

#[cfg(test)]
fn backoff_time() -> Duration {
    use rand::Rng;
    Duration::from_micros(rand::thread_rng().gen_range(0..1000))
}

#[cfg(not(test))]
fn backoff_time() -> Duration {
    Duration::from_millis(1000)
}

/// How long a connection tx task waits, after it has nothing new to send and
/// the receiver has not acknowledged everything already sent, before probing
/// with a ping.
///
/// A receiver acknowledges a message only after its workers have consumed it,
/// which can legitimately take a while under load, so this should not be so
/// short that ordinary scheduling delays trigger probes constantly. But
/// because a ping costs only a few bytes, this can be much shorter than it
/// would need to be if it triggered a retransmission instead.
#[cfg(test)]
fn ping_interval() -> Duration {
    Duration::from_millis(20)
}

#[cfg(not(test))]
fn ping_interval() -> Duration {
    Duration::from_secs(1)
}

#[cfg(test)]
mod tests {
    use feldera_storage::tokio::TOKIO;
    use feldera_types::config::DevTweaks;
    use itertools::Itertools;

    use super::Exchange;
    use crate::{
        Circuit, RootCircuit,
        circuit::{
            Runtime,
            runtime::{WorkerLocation, WorkerLocations},
            schedule::{DynamicScheduler, Scheduler},
        },
        operator::{
            Generator,
            communication::{ExchangeActivity, Mailbox, new_exchange_operators},
        },
        storage::file::{to_bytes, to_bytes_dyn},
        trace::aligned_deserialize,
        utils::test::{
            init_test_logger,
            multihost::{
                TestExchangeTls, TestHosts, run_on_hosts, run_on_hosts_with, test_exchange_tls,
            },
        },
    };
    use std::sync::{Arc, atomic::Ordering};
    use uuid::Uuid;

    /// Number of rounds for exchange.
    ///
    /// We decrease the number of rounds we do when we're running under miri,
    /// otherwise it'll run forever
    const ROUNDS: usize = if cfg!(miri) { 128 } else { 2048 };

    // A circuit that iterates for `ROUNDS` rounds with each sender sending
    // value `(sender, n)` to each receiver, where `sender` is the sender's
    // worker number in round `n`.
    fn circuit() {
        let exchange =
            Exchange::with_runtime(&Runtime::runtime().unwrap(), 0, ExchangeActivity::AllSteps);
        TOKIO.block_on(async {
            let sender = Runtime::worker_index();
            let n_workers = Runtime::num_workers();
            let global_node_id = Arc::new(String::from("test_global_node_id"));
            for round in 0..ROUNDS {
                // Each value names its receiver too, so that a value delivered to
                // the wrong worker is caught.
                exchange
                    .send_all_with_serializer(
                        &global_node_id,
                        (0..n_workers).map(|receiver| (sender, receiver, round)),
                        |data| to_bytes(&data).unwrap(),
                    )
                    .await;

                let (received, _) = exchange
                    .receive_all(|data| aligned_deserialize(&data[..]), None)
                    .await;

                let expected = (0..n_workers)
                    .map(|worker| (worker, sender, round))
                    .collect_vec();
                assert_eq!(received, expected);
            }
        });
    }

    // A worker panic fails the test, even though the other workers wait
    // forever for data from the worker that panicked.
    #[test]
    #[cfg_attr(miri, ignore)]
    #[should_panic(expected = "panicked")]
    fn run_on_hosts_fails_on_worker_panic() {
        init_test_logger();
        run_on_hosts(4, 2, || {
            if Runtime::worker_index() == 0 {
                panic!("worker 0 fails before its first exchange");
            }
            circuit();
        });
    }

    // Test an exchange object with multiple concurrent senders/receivers on a single host.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn single_host() {
        init_test_logger();
        for workers in [2, 4, 8] {
            run_on_hosts(workers, 1, circuit);
        }
    }

    // Test an exchange object with multiple concurrent senders/receivers on multiple hosts.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost() {
        init_test_logger();
        for (workers, hosts) in [(2, 2), (4, 2), (8, 2), (3, 3), (4, 4), (16, 4)] {
            run_on_hosts(workers, hosts, circuit);
        }
    }

    // Like `multihost`, over TLS.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_tls() {
        init_test_logger();
        let TestExchangeTls {
            tls, handshakes, ..
        } = test_exchange_tls();
        for (workers, hosts) in [(2, 2), (4, 2), (3, 3), (16, 4)] {
            let tls = tls.clone();
            run_on_hosts_with(
                workers,
                hosts,
                move |config| config.with_exchange_tls(Some(tls.clone())),
                circuit,
            );
        }
        assert!(handshakes.any(), "exchange did not use TLS");
    }

    // With `dev_tweaks.tls_exchange` off, exchange ignores the TLS configuration.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_tls_exchange_off() {
        init_test_logger();
        let TestExchangeTls {
            tls, handshakes, ..
        } = test_exchange_tls();
        run_on_hosts_with(
            2,
            2,
            move |mut config| {
                config.dev_tweaks.tls_exchange = Some(false);
                config.with_exchange_tls(Some(tls.clone()))
            },
            circuit,
        );
        assert!(!handshakes.any(), "exchange used TLS");
    }

    /// Seed for the padding in the mixed-size tests:
    /// `DBSP_EXCHANGE_TEST_SEED`, or a random one.  Printed, so that a failing
    /// run's padding can be replayed.
    fn mixed_size_seed() -> u64 {
        let seed = match std::env::var("DBSP_EXCHANGE_TEST_SEED") {
            Ok(seed) => seed
                .parse()
                .expect("DBSP_EXCHANGE_TEST_SEED must be a number"),
            Err(_) => rand::random(),
        };
        println!("mixed-size exchange test seed {seed} (set DBSP_EXCHANGE_TEST_SEED to replay)");
        seed
    }

    /// A circuit that iterates for `ROUNDS` rounds, like `circuit`, over
    /// `n_exchanges` exchanges at once.  In each round, each sender sends
    /// on every exchange before it receives on any of them, and it pads its
    /// value with a number of bytes drawn from `seed`, so that the message
    /// for one host goes over the big-message connection in some rounds and
    /// over the small-message connection in others.  Rounds must still
    /// arrive in order.
    fn mixed_size_circuit(seed: u64, n_exchanges: usize) {
        use rand::{Rng, SeedableRng, rngs::StdRng};

        // Padding per value: none, under the small-message limit, and over it.
        const PADDING: [usize; 4] = [0, 1000, 4097, 8192];
        const ROUNDS: usize = if cfg!(miri) { 16 } else { 256 };

        let runtime = Runtime::runtime().unwrap();
        let exchanges = (0..n_exchanges)
            .map(|id| Exchange::with_runtime(&runtime, id as u32, ExchangeActivity::AllSteps))
            .collect_vec();
        TOKIO.block_on(async {
            let sender = Runtime::worker_index();
            let n_workers = Runtime::num_workers();
            let global_node_id = Arc::new(String::from("test_global_node_id"));
            let mut rng = StdRng::seed_from_u64(seed ^ ((sender as u64) << 32));
            for round in 0..ROUNDS {
                for exchange in &exchanges {
                    let padding = vec![0u8; PADDING[rng.gen_range(0..PADDING.len())]];
                    exchange
                        .send_all_with_serializer(
                            &global_node_id,
                            (0..n_workers)
                                .map(|receiver| (sender, receiver, round, padding.clone())),
                            |data| to_bytes(&data).unwrap(),
                        )
                        .await;
                }
                for exchange in &exchanges {
                    let (received, _) = exchange
                        .receive_all(|data| aligned_deserialize(&data[..]), None)
                        .await;
                    let received = received
                        .into_iter()
                        .map(
                            |(sender, receiver, round, _padding): (
                                usize,
                                usize,
                                usize,
                                Vec<u8>,
                            )| { (sender, receiver, round) },
                        )
                        .collect_vec();

                    let expected = (0..n_workers)
                        .map(|worker| (worker, sender, round))
                        .collect_vec();
                    assert_eq!(received, expected, "seed {seed}");
                }
            }
        });
    }

    // Test an exchange whose messages alternate between big and small, on
    // multiple hosts.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_mixed_size() {
        init_test_logger();
        let seed = mixed_size_seed();
        for (workers, hosts) in [(2, 2), (4, 2), (3, 3), (4, 4)] {
            run_on_hosts(workers, hosts, move || mixed_size_circuit(seed, 1));
        }
    }

    // Like `multihost_mixed_size`, with two exchanges whose messages share
    // the connections, so that a round waiting for its predecessor on the
    // other connection holds up the other exchange's messages too.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_mixed_size_two_exchanges() {
        init_test_logger();
        let seed = mixed_size_seed();
        for (workers, hosts) in [(2, 2), (4, 2), (3, 3), (4, 4)] {
            run_on_hosts(workers, hosts, move || mixed_size_circuit(seed, 2));
        }
    }

    // Like `multihost_mixed_size_two_exchanges`, over TLS.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_mixed_size_tls() {
        init_test_logger();
        let seed = mixed_size_seed();
        let TestExchangeTls {
            tls, handshakes, ..
        } = test_exchange_tls();
        for (workers, hosts) in [(2, 2), (4, 2), (3, 3)] {
            let tls = tls.clone();
            run_on_hosts_with(
                workers,
                hosts,
                move |config| config.with_exchange_tls(Some(tls.clone())),
                move || mixed_size_circuit(seed, 2),
            );
        }
        assert!(handshakes.any(), "exchange did not use TLS");
    }

    // A client with TLS starts with the TLS handshake, not with the exchange
    // magic in plaintext.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn tls_client_starts_with_handshake() {
        use super::{ExchangeClient, MessageType, read_exchange_magic};
        use tokio::net::TcpListener as AsyncTcpListener;
        use tokio_rustls::TlsConnector;

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let _client = ExchangeClient::new(
                MessageType::Streaming,
                addr,
                &(0..1),
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                Some(TlsConnector::from(test_exchange_tls().tls.client)),
            )
            .await;
            let (mut stream, _) = listener.accept().await.unwrap();
            let error = read_exchange_magic(&mut stream).await.unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        });
    }

    /// Runs `test` with the address of an exchange listener on a runtime with
    /// one worker.  The listener uses `tls`, if set.
    fn with_listener<F>(tls: Option<super::ExchangeTls>, test: F)
    where
        F: FnOnce(std::net::SocketAddr) + Clone + Send + 'static,
    {
        use super::{ExchangeDirectory, ExchangeListener};
        use tokio_rustls::TlsAcceptor;

        Runtime::run(1, move |_parker| {
            let runtime = Runtime::runtime().unwrap();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let _listener = ExchangeListener::new(
                listener,
                ExchangeDirectory::for_runtime(&runtime).downgrade(),
                runtime.layout().clone(),
                runtime.exchange_uuid(),
                runtime.downgrade(),
                tls.clone().map(|tls| TlsAcceptor::from(tls.server)),
            );
            test.clone()(addr);
        })
        .unwrap()
        .join()
        .unwrap();
    }

    // A server with TLS closes a connection that starts in plaintext, instead
    // of waiting for a message after the exchange magic.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn tls_server_refuses_plaintext() {
        use super::EXCHANGE_MAGIC;
        use std::time::Duration;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpStream,
            time::timeout,
        };

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        with_listener(Some(test_exchange_tls().tls), |addr| {
            TOKIO.block_on(async {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                stream.write_all(&EXCHANGE_MAGIC).await.unwrap();
                let mut received = Vec::new();
                let _ = timeout(Duration::from_secs(5), stream.read_to_end(&mut received))
                    .await
                    .expect("server should close the connection");
            });
        });
    }

    // A server closes a connection that does not send the exchange magic in
    // time, instead of keeping its task forever.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn server_closes_connection_without_magic() {
        use std::time::Duration;
        use tokio::{io::AsyncReadExt, net::TcpStream, time::timeout};

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        with_listener(None, |addr| {
            TOKIO.block_on(async {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                let mut received = Vec::new();
                let _ = timeout(
                    super::handshake_timeout() + Duration::from_secs(5),
                    stream.read_to_end(&mut received),
                )
                .await
                .expect("server should close the connection");
            });
        });
    }

    // A client finds out while it connects that the server refused its
    // certificate, so that it waits before it tries again.  In TLS 1.3, the
    // client's handshake finishes before the server checks the certificate.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn client_connect_fails_when_server_refuses_certificate() {
        use super::ExchangeClient;
        use tokio_rustls::TlsConnector;

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        let TestExchangeTls {
            tls,
            anonymous_client,
            ..
        } = test_exchange_tls();
        with_listener(Some(tls.clone()), move |addr| {
            TOKIO.block_on(async {
                let client = TlsConnector::from(tls.client.clone());
                assert!(
                    ExchangeClient::connect(addr, Uuid::nil(), Some(&client))
                        .await
                        .is_ok()
                );

                let anonymous = TlsConnector::from(anonymous_client.clone());
                let error = ExchangeClient::connect(addr, Uuid::nil(), Some(&anonymous))
                    .await
                    .err()
                    .expect("the server should refuse a client without a certificate");
                assert!(
                    matches!(
                        error.kind(),
                        // The server's TLS alert.
                        std::io::ErrorKind::InvalidData
                            // The server closes the socket with the client's
                            // data still unread, so the kernel sends a reset,
                            // which can arrive before the alert.
                            | std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::ConnectionReset
                    ),
                    "{error}"
                );
            });
        });
    }

    // A client without TLS connects once the server answers its magic.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn client_connect_waits_for_server_magic() {
        use super::ExchangeClient;

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        with_listener(None, |addr| {
            TOKIO.block_on(async {
                assert!(
                    ExchangeClient::connect(addr, Uuid::nil(), None)
                        .await
                        .is_ok()
                );
            });
        });
    }

    // A client of another runtime fails to connect, so that it cannot deliver
    // to this one and waits before it tries again.  Such a client can connect
    // when a new runtime listens on an address that an earlier runtime used
    // (see issue #7800).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn client_connect_fails_with_another_exchange_uuid() {
        use super::ExchangeClient;

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        with_listener(None, |addr| {
            TOKIO.block_on(async {
                let error = ExchangeClient::connect(addr, Uuid::now_v7(), None)
                    .await
                    .err()
                    .expect("the server should refuse another exchange UUID");
                assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{error}");
                assert!(
                    ExchangeClient::connect(addr, Uuid::nil(), None)
                        .await
                        .is_ok()
                );
            });
        });
    }

    /// A client that drops connects again if its connection fails, to send the
    /// messages that its peer has not acknowledged.  The peer can still wait
    /// for them, because the runtime drops the client when the workers of its
    /// host finish, even while the workers of other hosts run.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn dropped_client_reconnects_to_finish_sending() {
        use super::{ExchangeClient, ExchangeHeader, MessageType};
        use feldera_storage::fbuf::FBuf;
        use std::time::Duration;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener as AsyncTcpListener,
            time::timeout,
        };

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = ExchangeClient::new(
                MessageType::Streaming,
                listener.local_addr().unwrap(),
                &(0..1),
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                None,
            )
            .await;
            client.send(Arc::new("test".into()), 0, 0, 0, vec![FBuf::new()]);
            drop(client);

            // Read the message, then close the connection without an
            // acknowledgement.
            let mut stream = timeout(Duration::from_secs(5), accept_client(&listener))
                .await
                .expect("the client should connect to send its message");
            let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(header.sequence, 0);
            drop(stream);

            // The client connects again and sends the message again.
            let mut stream = timeout(Duration::from_secs(5), accept_client(&listener))
                .await
                .expect("the client should connect again to send its message");
            let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(header.sequence, 0);
            stream.write_u64_le(1).await.unwrap();

            // After the acknowledgement, the client has nothing more to send,
            // so it closes the connection.  Before that, it can send a ping.
            timeout(Duration::from_secs(5), stream.read_to_end(&mut Vec::new()))
                .await
                .expect("the client should close the connection")
                .unwrap();
        });
    }

    /// Accepts a connection from an [ExchangeClient] on `listener` and answers
    /// its magic, as a server does.  The client must send the nil exchange
    /// UUID.
    ///
    /// [ExchangeClient]: super::ExchangeClient
    async fn accept_client(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (mut stream, _) = listener.accept().await.unwrap();
        assert!(super::read_exchange_magic(&mut stream).await.unwrap());
        assert_eq!(stream.read_u128_le().await.unwrap(), 0);
        stream.write_all(&super::EXCHANGE_MAGIC).await.unwrap();
        stream
    }

    // `received` delivers each sender's rounds in order: a round that arrives
    // early returns at once but is delivered only after its predecessor, and
    // a round that was already delivered is dropped.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn received_delivers_rounds_in_order() {
        use super::ExchangeDelivery;
        use rkyv::AlignedVec;

        init_test_logger();
        Runtime::run(1, |_parker| {
            let exchange = Exchange::<usize>::with_runtime(
                &Runtime::runtime().unwrap(),
                0,
                ExchangeActivity::AllSteps,
            );
            let payload = |n: usize| {
                let mut data = AlignedVec::new();
                data.extend_from_slice(&to_bytes(&n).unwrap());
                vec![data]
            };
            let receive = |exchange: &Exchange<usize>| {
                TOKIO
                    .block_on(exchange.receive_all(|data| aligned_deserialize(&data[..]), None))
                    .0
            };

            // Round 1 arrives before round 0: it returns at once (so that its
            // connection can go on), but it is not delivered yet.
            TOKIO.block_on(exchange.clone().received(0, 1, payload(11)));
            assert!(exchange.ready_to_send(0), "round 1 must wait for round 0");

            // Round 0 is delivered, then round 1, which has to wait until
            // round 0 is taken, so deliver round 0 from another task.
            let on_time = TOKIO.spawn({
                let exchange = exchange.clone();
                async move { exchange.received(0, 0, payload(10)).await }
            });
            assert_eq!(receive(&exchange), vec![10]);
            assert_eq!(receive(&exchange), vec![11]);
            TOKIO.block_on(on_time).unwrap();

            // The task that delivered round 1 advances the next round to 2 just
            // after the delivery that `receive` saw, so wait for that.
            while exchange.senders[0].receive_rounds.lock().unwrap().next != 2 {
                std::thread::yield_now();
            }

            // Round 1 again: already delivered, so it is dropped.
            TOKIO.block_on(exchange.clone().received(0, 1, payload(99)));
            assert!(
                exchange.ready_to_send(0),
                "a stale round must not be delivered"
            );

            // Round 2 is delivered normally.
            TOKIO.block_on(exchange.clone().received(0, 2, payload(12)));
            assert_eq!(receive(&exchange), vec![12]);
        })
        .expect("failed to start runtime")
        .join()
        .unwrap();
    }

    fn operator_circuit<S>()
    where
        S: Scheduler + 'static,
    {
        let circuit = RootCircuit::build_with_scheduler::<_, _, S>(move |circuit| {
            let mut n: usize = 0;
            let source = circuit.add_source(Generator::new(move || {
                let result = n;
                n += 1;
                result
            }));

            let (sender, receiver) = new_exchange_operators(
                None,
                Vec::new,
                // Each value names its receiver too, so that a value delivered to
                // the wrong worker is caught.
                move |n, vals| {
                    for (receiver, location) in WorkerLocations::new().enumerate() {
                        match location {
                            WorkerLocation::Local => vals.push(Mailbox::Plain((n, receiver))),
                            WorkerLocation::Remote => {
                                vals.push(Mailbox::Tx(to_bytes_dyn(&(n, receiver)).unwrap()))
                            }
                        }
                    }
                },
                |data| aligned_deserialize(&data[..]),
                |v: &mut Vec<(usize, usize)>, x| v.push(x),
                ExchangeActivity::AllSteps,
            )
            .unwrap();

            let mut round = 0;
            circuit
                .add_exchange(sender, receiver, &source)
                .inspect(move |v| {
                    assert_eq!(
                        &vec![(round, Runtime::worker_index()); Runtime::num_workers()],
                        v
                    );
                    round += 1;
                });
            Ok(())
        })
        .unwrap()
        .0;

        for _ in 1..ROUNDS {
            circuit.transaction().unwrap();
        }
    }

    // Create a circuit with `WORKERS` concurrent workers with the following
    // structure: `Generator - ExchangeSender -> ExchangeReceiver -> Inspect`.
    // `Generator` - yields sequential numbers 0, 1, 2, ...
    // `ExchangeSender` - sends each number to all peers.
    // `ExchangeReceiver` - combines all received numbers in a vector.
    // `Inspect` - validates the output of the receiver.
    fn test_operators_single_host(circuit: impl FnOnce() + Copy + Send + Sync + 'static) {
        for workers in [2, 16, 32] {
            run_on_hosts(workers, 1, circuit);
        }
    }

    // Create a circuit with `WORKERS` concurrent workers with the following
    // structure: `Generator - ExchangeSender -> ExchangeReceiver -> Inspect`.
    // `Generator` - yields sequential numbers 0, 1, 2, ...
    // `ExchangeSender` - sends each number to all peers.
    // `ExchangeReceiver` - combines all received numbers in a vector.
    // `Inspect` - validates the output of the receiver.
    fn test_operators_multihost(circuit: impl FnOnce() + Copy + Send + Sync + 'static) {
        for (workers, hosts) in [(2, 2), (4, 2), (8, 2), (3, 3), (4, 4), (16, 4)] {
            run_on_hosts(workers, hosts, circuit);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn operators_single_host_dynamic() {
        init_test_logger();
        test_operators_single_host(operator_circuit::<DynamicScheduler>);
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn operators_multihost_dynamic() {
        init_test_logger();
        test_operators_multihost(operator_circuit::<DynamicScheduler>);
    }

    /// Killed hosts drop their runtimes.  The network tasks of a host continue
    /// to run after a kill, and they find the sharded accumulators of the host
    /// in its exchange directory.  The accumulators hold the runtime, so if
    /// the tasks held the directory strongly, a killed host would keep its
    /// runtime, and the lock on its storage, and could not start again from
    /// that storage.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn killed_hosts_drop_their_runtimes() {
        init_test_logger();
        let mut hosts = TestHosts::start(4, 2, |circuit| {
            let (input, input_handle) = circuit.add_input_zset::<u64>();
            // An input stream is already sharded, so `shard_accumulate` on it
            // would not use a sharded accumulator.  The stream from `map` is
            // not sharded.
            let (accumulated, enable_count) = input.map(|x| *x).shard_accumulate().into_parts();
            enable_count.enable();
            Ok((input_handle, accumulated.latest_output(), enable_count))
        });
        for key in 0..16 {
            hosts.result(0).0.push(key, 1);
        }
        hosts.transaction();

        // Fails unless every host drops its runtime.
        hosts.kill();
    }

    /// Starts two hosts that run a sharded accumulator, with one transaction
    /// done, so that the hosts listen for exchange connections.
    fn two_hosts_after_a_transaction() -> TestHosts<impl Sized + Send + 'static> {
        let mut hosts = TestHosts::start(4, 2, |circuit| {
            let (input, input_handle) = circuit.add_input_zset::<u64>();
            let (accumulated, enable_count) = input.map(|x| *x).shard_accumulate().into_parts();
            enable_count.enable();
            Ok((input_handle, accumulated.latest_output(), enable_count))
        });
        for key in 0..16 {
            hosts.result(0).0.push(key, 1);
        }
        hosts.transaction();
        hosts
    }

    /// A host closes a connection from a client of another runtime, before
    /// that client can deliver to an exchange.  Such a client can connect when
    /// a new runtime listens on an address that an earlier runtime used.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn rejects_a_client_of_another_runtime() {
        use super::{EXCHANGE_MAGIC, ExchangeHeader, MessageType};
        use std::{
            io::{ErrorKind, Read, Write},
            net::TcpStream,
            time::Duration,
        };

        init_test_logger();
        let mut hosts = two_hosts_after_a_transaction();

        // Send a message from worker 2, on host 1, to an exchange that host 0
        // does not have.  If host 0 took it, its delivery would panic.
        let mut stream = TcpStream::connect(hosts.layout(0).local_address().unwrap()).unwrap();
        let mut bytes = EXCHANGE_MAGIC.to_vec();
        bytes.extend(Uuid::now_v7().as_u128().to_le_bytes());
        bytes.extend(
            ExchangeHeader {
                exchange_id: 12345,
                sequence: 0,
                round: 0,
                message_type: MessageType::Streaming,
                sender: 2,
                payload_lens: vec![0; hosts.workers(0).len()],
            }
            .to_bytes(),
        );
        stream.write_all(&bytes).unwrap();

        // Wait until host 0 closes the connection.
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        match stream.read_to_end(&mut Vec::new()) {
            Ok(_) => (),
            Err(error) if error.kind() == ErrorKind::ConnectionReset => (),
            Err(error) => panic!("host 0 should close the connection: {error}"),
        }

        // The hosts still run.
        hosts.transaction();
        hosts.kill();
    }

    /// A client stops connecting after it drops.  Before, it connected
    /// forever, so that after its peer stopped, it could connect to a new
    /// runtime that reused the peer's address (see issue #7800).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn dropped_client_does_not_reconnect() {
        use super::{ExchangeClient, MessageType};
        use std::time::Duration;
        use tokio::{net::TcpListener as AsyncTcpListener, time::timeout};

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = ExchangeClient::new(
                MessageType::Streaming,
                listener.local_addr().unwrap(),
                &(0..1),
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                None,
            )
            .await;
            let stream = accept_client(&listener).await;

            // Drop the client, then close the connection, as a peer that
            // stops does.  A client that retries connects in less than a
            // millisecond.
            drop(client);
            drop(stream);
            if let Ok(result) = timeout(Duration::from_millis(500), listener.accept()).await {
                panic!("the client connected again after it dropped: {result:?}");
            }
        });
    }

    /// A client that drops still sends the messages that it queued, because
    /// its peer can wait for them, and then closes the connection.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn dropped_client_finishes_sending() {
        use super::{ExchangeClient, ExchangeHeader, MessageType};
        use feldera_storage::fbuf::FBuf;
        use std::time::Duration;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener as AsyncTcpListener,
            time::timeout,
        };

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = ExchangeClient::new(
                MessageType::Streaming,
                listener.local_addr().unwrap(),
                &(0..1),
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                None,
            )
            .await;
            client.send(Arc::new("test".into()), 0, 0, 0, vec![FBuf::new()]);
            drop(client);

            let mut stream = timeout(Duration::from_secs(5), accept_client(&listener))
                .await
                .expect("the client should connect to send its message");
            let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(header.sequence, 0);
            stream.write_u64_le(1).await.unwrap();

            // After the acknowledgement, the client has nothing more to send,
            // so it closes the connection.  Before that, it can send a ping.
            timeout(Duration::from_secs(5), stream.read_to_end(&mut Vec::new()))
                .await
                .expect("the client should close the connection")
                .unwrap();
        });
    }

    /// A panic in the task that delivers another host's messages fails the
    /// receiving host, whose workers could otherwise wait forever for what
    /// the message carried.
    #[test]
    #[cfg_attr(miri, ignore)]
    #[should_panic(expected = "injected delivery panic")]
    fn delivery_panic_fails_the_receiving_host() {
        use super::{
            ExchangeClients, ExchangeDelivery, ExchangeDirectory, ExchangeId, MessageType,
        };
        use crate::circuit::operator_traits::{Operator, SourceOperator};
        use feldera_storage::fbuf::FBuf;
        use rkyv::AlignedVec;
        use std::{
            borrow::Cow,
            pin::Pin,
            time::{Duration, Instant},
        };

        /// An exchange that panics on every message it receives.
        struct PanickingDelivery;

        impl ExchangeDelivery for PanickingDelivery {
            fn name(&self) -> Arc<String> {
                Arc::new(String::from("PanickingDelivery"))
            }

            fn received(
                self: Arc<Self>,
                _sender: usize,
                _round: u64,
                _data: Vec<AlignedVec>,
            ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
                Box::pin(async { panic!("injected delivery panic") })
            }
        }

        /// Sends a message from worker 0 to the [PanickingDelivery] of
        /// worker 1, on the other host, in each step.
        struct SendToOtherHost {
            clients: Arc<ExchangeClients>,
            exchange_id: ExchangeId,
        }

        impl Operator for SendToOtherHost {
            fn name(&self) -> Cow<'static, str> {
                Cow::Borrowed("SendToOtherHost")
            }

            fn fixedpoint(&self, _scope: crate::circuit::Scope) -> bool {
                true
            }
        }

        impl SourceOperator<()> for SendToOtherHost {
            async fn eval(&mut self) {
                if Runtime::worker_index() == 0 {
                    let _drained = self.clients.connect(1, MessageType::Streaming).await.send(
                        Arc::new(String::from("SendToOtherHost")),
                        self.exchange_id,
                        0,
                        0,
                        vec![FBuf::new()],
                    );
                }
            }
        }

        init_test_logger();
        let mut hosts = TestHosts::start(2, 2, |circuit| {
            let runtime = Runtime::runtime().unwrap();
            let exchange_id = runtime.sequence_next().try_into().unwrap();
            ExchangeDirectory::for_runtime(&runtime)
                .insert(exchange_id, Arc::new(PanickingDelivery));
            circuit.add_source(SendToOtherHost {
                clients: ExchangeClients::for_runtime(&runtime),
                exchange_id,
            });
            Ok(())
        });

        // A transaction of the second host fails once the first message
        // reaches it.
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            hosts.transaction();
        }
    }

    /// Disables the random `inject_fault` failures used by the round-based
    /// resilience tests (`single_host`, `multihost`, ...) for the lifetime of
    /// the guard. Tests that drive the wire protocol directly through a single
    /// hand-accepted `TcpStream` have no way to recover from an injected
    /// "connection failure": the client would reconnect to a fresh socket that
    /// the test never accepts, leaving the test reading a dead stream.
    ///
    /// If we used this feature for disabling fault injection a lot, then it
    /// would negate the value of fault injection entirely, but we only use it
    /// in tests that run very quickly, whereas the tests that do benefit from
    /// fault injection are longer running.
    struct FaultInjectionDisabled;

    impl FaultInjectionDisabled {
        fn new() -> Self {
            super::FAULT_INJECTION_DISABLE_COUNT.fetch_add(1, Ordering::Relaxed);
            Self
        }
    }

    impl Drop for FaultInjectionDisabled {
        fn drop(&mut self) {
            super::FAULT_INJECTION_DISABLE_COUNT.fetch_sub(1, Ordering::Relaxed);
        }
    }

    // Exercises the liveness ping mechanism directly: a fake receiver
    // acknowledges nothing, so the sender has no way to tell a slow receiver
    // from a half-open connection except by asking.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn pings_repeatedly_without_retransmitting() {
        use super::{ExchangeClient, ExchangeHeader, MessageType, PING_SEQUENCE};
        use feldera_storage::fbuf::FBuf;
        use std::time::Duration;
        use tokio::{io::AsyncWriteExt, net::TcpListener as AsyncTcpListener, time::timeout};

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let remote_workers = 0..1;
            let client = ExchangeClient::new(
                MessageType::Streaming,
                addr,
                &remote_workers,
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                None,
            )
            .await;
            let mut stream = accept_client(&listener).await;

            client.send(Arc::new("test".into()), 0, 0, 0, vec![FBuf::new()]);

            // Read the message but never acknowledge it.
            let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(header.sequence, 0);

            // With nothing new to send and no acknowledgement, the sender
            // should keep probing rather than hang -- and answering the
            // probe should not turn the next one into a retransmit.
            for _ in 0..3 {
                let ping = timeout(Duration::from_secs(5), ExchangeHeader::read(1, &mut stream))
                    .await
                    .expect("sender should keep pinging instead of hanging")
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    ping.sequence, PING_SEQUENCE,
                    "expected a ping, not a retransmit"
                );
                stream.write_u64_le(0).await.unwrap();
            }
        });
    }

    // Checks that a message queued right after the sender has sent a ping goes
    // out immediately.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn new_message_sent_without_waiting_after_a_ping() {
        use super::{ExchangeClient, ExchangeHeader, MessageType, PING_SEQUENCE};
        use feldera_storage::fbuf::FBuf;
        use std::time::{Duration, Instant};
        use tokio::net::TcpListener as AsyncTcpListener;

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();
        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let remote_workers = 0..1;
            let client = ExchangeClient::new(
                MessageType::Streaming,
                addr,
                &remote_workers,
                DevTweaks::default().exchange_channel_capacity_bytes(),
                Uuid::nil(),
                None,
            )
            .await;
            let mut stream = accept_client(&listener).await;

            // Send and never acknowledge the first message, leaving the sender
            // idle with an unacknowledged backlog, then wait for it to actually
            // ping rather than guessing how long that takes.
            client.send(Arc::new("test".into()), 0, 0, 0, vec![FBuf::new()]);
            let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(header.sequence, 0);
            let ping = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
            assert_eq!(ping.sequence, PING_SEQUENCE);

            // Queue a second message right after the ping and check it
            // arrives promptly, not held up by anything.
            client.send(Arc::new("test".into()), 0, 0, 0, vec![FBuf::new()]);
            let start = Instant::now();
            let header =
                tokio::time::timeout(Duration::from_secs(5), ExchangeHeader::read(1, &mut stream))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            assert_eq!(header.sequence, 1);
            assert!(
                start.elapsed() < Duration::from_millis(15),
                "new data should be sent immediately after a ping, not held up behind it"
            );
        });
    }

    /// Number of payloads per message in the channel tests below, that is, the
    /// number of workers on the receiving host.
    const CHANNEL_TEST_WORKERS: usize = 2;

    /// Bytes that a message charges against a channel's capacity beyond its
    /// payloads.
    fn header_len() -> usize {
        super::ExchangeHeader::len_for_count(CHANNEL_TEST_WORKERS)
    }

    /// Returns a message with `CHANNEL_TEST_WORKERS` payloads of `payload_len`
    /// bytes each.
    fn test_message(payload_len: usize) -> super::ExchangeMessage {
        use feldera_storage::fbuf::FBuf;

        let data = (0..CHANNEL_TEST_WORKERS)
            .map(|_| {
                let mut payload = FBuf::new();
                payload.resize(payload_len, 0);
                payload
            })
            .collect();
        super::ExchangeMessage::new(Arc::new("test".into()), 0, 0, 0, data)
    }

    fn remaining(channel: &super::ExchangeChannel) -> isize {
        channel.inner().remaining
    }

    // A channel's capacity is a budget of bytes, so a few big messages exhaust
    // it even though the number of messages is small.
    #[test]
    fn channel_capacity_counts_bytes() {
        let cost = (header_len() + CHANNEL_TEST_WORKERS * 1000) as isize;
        let channel = super::ExchangeChannel::new(2 * cost as usize);

        assert!(channel.push(test_message(1000)).is_none());
        assert_eq!(remaining(&channel), cost);

        assert!(channel.push(test_message(1000)).is_none());
        assert_eq!(remaining(&channel), 0);

        assert!(
            channel.push(test_message(1000)).is_some(),
            "a third message should exhaust a budget of two messages' bytes"
        );
        assert_eq!(remaining(&channel), -cost);
    }

    // A message with empty payloads still charges for its header, so that the
    // queue bounds the number of messages as well as their total size.
    #[test]
    fn channel_capacity_counts_empty_messages() {
        let channel = super::ExchangeChannel::new(2 * header_len());

        assert!(channel.push(test_message(0)).is_none());
        assert!(channel.push(test_message(0)).is_none());
        assert_eq!(remaining(&channel), 0);
        assert!(
            channel.push(test_message(0)).is_some(),
            "an empty message should still charge for its header"
        );
    }

    // Acknowledging a message returns exactly the bytes that it charged.
    #[test]
    fn channel_drain_returns_bytes() {
        let cost = (header_len() + CHANNEL_TEST_WORKERS * 1000) as isize;
        let capacity = 2 * cost as usize;
        let channel = super::ExchangeChannel::new(capacity);

        for _ in 0..3 {
            channel.push(test_message(1000));
        }
        assert_eq!(remaining(&channel), capacity as isize - 3 * cost);

        channel.drain(2);
        assert_eq!(remaining(&channel), capacity as isize - cost);
        assert!(channel.drain_waiter().is_none());

        channel.drain(3);
        assert_eq!(remaining(&channel), capacity as isize);
        assert!(!channel.has_unacknowledged());
    }

    // A message bigger than the whole budget is still queued; the sender just
    // waits for it to be acknowledged before queuing another one.
    #[test]
    fn channel_queues_oversized_message() {
        let channel = super::ExchangeChannel::new(10);
        let cost = (header_len() + CHANNEL_TEST_WORKERS * 1000) as isize;

        assert!(channel.push(test_message(1000)).is_some());
        assert_eq!(remaining(&channel), 10 - cost);
        assert!(
            channel.get(0).is_ok(),
            "the message should be queued to send"
        );

        channel.drain(1);
        assert_eq!(remaining(&channel), 10);
        assert!(channel.drain_waiter().is_none());
    }

    // A sender receives its waiter from `push` but may not poll it until
    // later, so a drain in between must still wake it.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn channel_waiter_wakes_after_an_earlier_drain() {
        use std::time::Duration;
        use tokio::time::timeout;

        let channel = super::ExchangeChannel::new(10);
        let waiter = channel
            .push(test_message(1000))
            .expect("channel is overfull");

        // Drain before the waiter is ever polled.
        channel.drain(1);

        TOKIO.block_on(async {
            timeout(Duration::from_secs(5), waiter)
                .await
                .expect("a waiter handed out before the drain should still wake");
        });
    }

    // A connection that closes in the middle of a payload is an error, not a
    // spin that waits forever for the rest of the payload.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn read_message_fails_on_eof_in_payload() {
        use super::{ExchangeHeader, ExchangeServer, MessageType};
        use std::time::Duration;
        use tokio::{io::AsyncWriteExt, time::timeout};

        let _guard = FaultInjectionDisabled::new();
        let header = ExchangeHeader {
            exchange_id: 0,
            sequence: 0,
            round: 0,
            message_type: MessageType::Streaming,
            sender: 0,
            payload_lens: vec![10],
        };
        let mut bytes = header.to_bytes();
        bytes.extend_from_slice(&[1, 2, 3]);

        TOKIO.block_on(async {
            // Unlike a byte slice, a pipe yields to the runtime at EOF, the
            // way a socket does, so `timeout` can catch a spin.
            let (mut writer, mut stream) = tokio::io::duplex(bytes.len());
            writer.write_all(&bytes).await.unwrap();
            drop(writer);
            let result = timeout(
                Duration::from_secs(5),
                ExchangeServer::read_message(&mut stream, 1),
            )
            .await
            .expect("EOF in a payload should not hang");
            assert_eq!(
                result.err().map(|error| error.kind()),
                Some(std::io::ErrorKind::UnexpectedEof)
            );
        });
    }

    // A header that does not parse is an error, not a panic.  The bytes are the
    // start of an HTTP request, whose byte 20 is not a message type.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn read_message_rejects_invalid_header() {
        use super::{ExchangeHeader, ExchangeServer};
        use tokio::io::AsyncWriteExt;

        let _guard = FaultInjectionDisabled::new();
        let mut bytes = b"OPTIONS / HTTP/1.1\r\nHost: example.com\r\n".to_vec();
        bytes.resize(ExchangeHeader::len_for_count(1), b'x');

        TOKIO.block_on(async {
            let (mut writer, mut stream) = tokio::io::duplex(bytes.len());
            writer.write_all(&bytes).await.unwrap();
            drop(writer);
            let result = ExchangeServer::read_message(&mut stream, 1).await;
            assert_eq!(
                result.err().map(|error| error.kind()),
                Some(std::io::ErrorKind::InvalidData)
            );
        });
    }

    // The server accepts a connection only if it starts with the magic, and
    // treats a connection that closes before it sends anything as a clean EOF.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn read_exchange_magic_checks_the_magic() {
        use super::{EXCHANGE_MAGIC, read_exchange_magic};
        use std::{io::ErrorKind, time::Duration};
        use tokio::{io::AsyncWriteExt, time::timeout};

        async fn check(bytes: &[u8], close: bool) -> std::io::Result<bool> {
            let (mut writer, mut stream) = tokio::io::duplex(64);
            writer.write_all(bytes).await.unwrap();
            if close {
                drop(writer);
            }
            timeout(Duration::from_secs(5), read_exchange_magic(&mut stream))
                .await
                .expect("reading the magic should not hang")
        }

        TOKIO.block_on(async {
            assert!(check(&EXCHANGE_MAGIC, true).await.unwrap());
            assert!(!check(b"", true).await.unwrap());
            assert_eq!(
                check(&EXCHANGE_MAGIC[..4], true).await.unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );

            // A stranger is rejected as soon as its bytes differ, even if it
            // keeps the connection open and waits for a reply.
            assert_eq!(
                check(b"OPTIONS / HTTP/1.1\r\n", false)
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(
                check(b"G", false).await.unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        });
    }

    // End to end at the configured budget: a sender that pushes past the
    // capacity through a real client and socket waits, and resumes once the
    // receiver acknowledges.  This is the behavior that #7176 was missing; the
    // tests above only check the arithmetic that produces it.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn client_applies_backpressure_past_capacity() {
        use super::{ExchangeClient, ExchangeHeader, MessageType};
        use feldera_storage::fbuf::FBuf;
        use std::time::Duration;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener as AsyncTcpListener,
            time::timeout,
        };

        init_test_logger();
        let _guard = FaultInjectionDisabled::new();

        let capacity = DevTweaks::default().exchange_channel_capacity_bytes();

        // Two of these messages, headers included, fill the budget exactly.
        let payload_len = capacity / 2 - ExchangeHeader::len_for_count(1);

        TOKIO.block_on(async {
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let remote_workers = 0..1;
            let client = ExchangeClient::new(
                MessageType::Streaming,
                addr,
                &remote_workers,
                capacity,
                Uuid::nil(),
                None,
            )
            .await;
            let mut stream = accept_client(&listener).await;

            let message = || {
                let mut payload = FBuf::new();
                payload.resize(payload_len, 0);
                vec![payload]
            };
            let send =
                |client: &ExchangeClient| client.send(Arc::new("test".into()), 0, 0, 0, message());

            assert!(send(&client).is_none(), "half the budget should fit");
            assert!(send(&client).is_none(), "the whole budget should fit");
            let waiter = send(&client).expect("a third message should exceed the budget");

            // Receive all three messages, then acknowledge them.
            for sequence in 0..3 {
                let header = ExchangeHeader::read(1, &mut stream).await.unwrap().unwrap();
                assert_eq!(header.sequence, sequence);
                assert_eq!(header.payload_lens, vec![payload_len as u64]);
                let mut payload = vec![0; payload_len];
                stream.read_exact(&mut payload).await.unwrap();
            }
            stream.write_u64_le(3).await.unwrap();

            timeout(Duration::from_secs(5), waiter)
                .await
                .expect("acknowledgement should release the sender");
            assert!(send(&client).is_none(), "the budget should be free again");
        });
    }

    /// A sender that has filled its tx queue waits for the wire to drain it,
    /// and the park hook has to see a reason for that wait rather than the
    /// catch-all every operator await falls into.
    #[test]
    fn a_full_tx_queue_declares_a_network_wait() {
        use crate::profile::{ParkReason, current_park_reason};
        use std::{
            future::Future,
            task::{Context, Waker},
        };

        // A budget of one byte, against a message that costs a header and two
        // payloads.
        let channel = super::ExchangeChannel::new(1);
        let drained = channel
            .push(test_message(1000))
            .expect("an overfull channel hands out a wait");

        let mut drained = Box::pin(drained);
        let mut context = Context::from_waker(Waker::noop());

        assert_eq!(current_park_reason(), ParkReason::Unattributed);
        assert!(drained.as_mut().poll(&mut context).is_pending());
        assert_eq!(current_park_reason(), ParkReason::Network);
    }
}
