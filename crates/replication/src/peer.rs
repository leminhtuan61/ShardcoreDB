//! What two nodes say to each other over a connection: a handshake, then
//! frames.
//!
//! A connection between two nodes carries the messages of the consensus
//! protocol, and the pieces of a snapshot sent to a replica that is too far
//! behind. Each side first sends one [`Hello`] that says who it is and how
//! it is set up, and then any number of [`Frame`]s. The two directions are
//! independent: neither side waits for the other before it sends.
//!
//! All integers are little-endian. A checksum is an XXH3-64, or its low
//! half where the field has four bytes.
//!
//! # Handshake
//!
//! ```text
//! 64 bytes, once in each direction, before the first frame
//!    0   8  magic "SCDBPEER"
//!    8   4  protocol version (3)
//!   12   4  number of the sending thread
//!   16   4  number of threads of the sending node
//!   20   4  format version of the snapshots the node writes
//!   24   8  cluster
//!   32   8  node
//!   40   8  identifier of the rule that assigns keys to shards
//!   48   8  memory limit of the node in bytes
//!   56   8  checksum of bytes 0..56
//! ```
//!
//! Replicas of a shard apply the same log, so they must agree on what a
//! shard is: the same number of threads, the same assignment of keys to
//! them, and thread `g` of one node talking to thread `g` of the other.
//! [`Hello::accept`] compares the hello received with the node's own and
//! names the first difference ([`Mismatch`]); a connection whose hello is
//! not accepted must be closed. The memory limit is carried for a warning
//! only and is never a reason to refuse.
//!
//! Every version of the protocol keeps the length of the handshake and the
//! place of its checksum, so that a node of another version is told apart
//! from damage ([`HandshakeError::UnknownVersion`]).
//!
//! # Frame
//!
//! ```text
//!    0   4  length of what follows: 9 + the length of the payload
//!    4   1  kind
//!    5   4  group
//!    9      payload
//!        4  checksum of the kind, the group and the payload
//! ```
//!
//! | Kind | Payload |
//! |---:|---|
//! | 1 | [`FrameKind::Message`]: a message of the consensus protocol |
//! | 2 | [`FrameKind::SnapshotBegin`]: what the snapshot that follows contains |
//! | 3 | [`FrameKind::SnapshotChunk`]: the next bytes of the snapshot |
//! | 4 | [`FrameKind::SnapshotEnd`]: the snapshot is complete |
//! | 5 | [`FrameKind::NodeState`]: what the sender knows about the node as a whole |
//! | 6 | [`FrameKind::Members`]: the members of the group as the sender has applied them |
//! | 7 | [`FrameKind::Founding`]: how far the sender is with the founding of its cluster, and its mark |
//!
//! The group is the shard the frame is about. A payload is opaque here, and
//! at most [`MAX_PAYLOAD_LEN`] bytes long: the receiver refuses a longer
//! frame from its length field alone, before it has stored any of it.
//!
//! A stream of frames cannot be picked up again behind a frame that is not
//! valid, since nothing but the length fields says where a frame begins.
//! Any [`FrameError`] therefore ends the connection.
//!
//! # Reading and writing
//!
//! This module does no I/O. The sending side appends to a byte vector
//! ([`Hello::encode`], [`encode_frame`], [`FrameWriter`]). The receiving
//! side either hands every chunk of received bytes to an [`Inbound`], which
//! keeps what is incomplete and gives out the hello and the frames as they
//! become complete, however the stream was cut into chunks; or it keeps the
//! bytes itself and calls [`Hello::decode`] and [`Frame::decode`].
//!
//! ```
//! use shardcoredb_replication::peer::{Event, FrameKind, Hello, Inbound, encode_frame};
//!
//! let hello = Hello {
//!     cluster: 7,
//!     node: 1,
//!     thread: 2,
//!     threads: 4,
//!     shard_layout: 0x5eed,
//!     snapshot_format: 1,
//!     max_memory: 1 << 30,
//! };
//! let mut sent = Vec::new();
//! hello.encode(&mut sent);
//! encode_frame(&mut sent, FrameKind::Message, 2, b"a message").unwrap();
//!
//! // The other node, which received the bytes in two pieces.
//! let ours = Hello { node: 3, ..hello };
//! let mut inbound = Inbound::new();
//! inbound.push(&sent[..70]);
//! match inbound.next_event().unwrap() {
//!     Some(Event::Hello(theirs)) => ours.accept(&theirs, Some(1)).unwrap(),
//!     other => panic!("{other:?}"),
//! }
//! assert_eq!(inbound.next_event().unwrap(), None);
//! inbound.push(&sent[70..]);
//! match inbound.next_event().unwrap() {
//!     Some(Event::Frame(frame)) => {
//!         assert_eq!((frame.kind, frame.group), (FrameKind::Message, 2));
//!         assert_eq!(frame.payload, b"a message");
//!     }
//!     other => panic!("{other:?}"),
//! }
//! ```

use raft::eraftpb::Message;
use raft::protocompat::PbMessage;
use xxhash_rust::xxh3::xxh3_64;

/// The version of the protocol this code speaks.
pub const PROTOCOL_VERSION: u32 = 3;

/// Length of the handshake.
pub const HELLO_LEN: usize = 64;

/// Bytes of a frame before its payload.
pub const FRAME_HEADER_LEN: usize = 9;
/// Bytes of a frame that are not payload: its header and its checksum.
pub const FRAME_OVERHEAD: usize = FRAME_HEADER_LEN + CHECKSUM_LEN;
/// The longest payload a frame may have, 4 MiB.
pub const MAX_PAYLOAD_LEN: usize = 4 << 20;

const MAGIC: &[u8; 8] = b"SCDBPEER";
/// Bytes of the length field of a frame.
const LENGTH_LEN: usize = 4;
const CHECKSUM_LEN: usize = 4;
/// What the length field of a frame without payload says: the kind, the
/// group and the checksum.
const MIN_LENGTH: usize = FRAME_OVERHEAD - LENGTH_LEN;
/// Bytes of the handshake under its checksum.
const HELLO_BODY_LEN: usize = HELLO_LEN - 8;

/// What a node says about itself when a connection begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Hello {
    /// The cluster the node belongs to.
    pub cluster: u64,
    /// The node; not 0.
    pub node: u64,
    /// The thread of the node that holds this end of the connection, and
    /// with it the shard the connection is for.
    pub thread: u32,
    /// The number of threads, and so of shards, of the node.
    pub threads: u32,
    /// Identifies the rule that assigns keys to shards: the hash, its
    /// seed and whatever else decides the shard of a key (the server's
    /// hash tags). The value the server writes into its snapshots for the
    /// same purpose.
    pub shard_layout: u64,
    /// The format version of the snapshots the node writes and reads.
    pub snapshot_format: u32,
    /// The memory limit of the node in bytes. Not compared by
    /// [`accept`](Self::accept).
    pub max_memory: u64,
}

/// Why received bytes are not a handshake this code can talk to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakeError {
    /// The bytes do not begin with the magic number of the protocol: the
    /// other end is something else.
    BadMagic,
    /// The checksum of the handshake does not match.
    BadChecksum,
    /// The other node speaks a version of the protocol this code does not
    /// know.
    UnknownVersion(u32),
    /// The other node gave 0 as its node.
    NoNode,
    /// The other node named a thread it does not have.
    ThreadOutOfRange {
        /// The thread it named.
        thread: u32,
        /// The number of threads it said it has.
        threads: u32,
    },
}

impl std::fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadMagic => write!(f, "the peer does not speak the peer protocol"),
            Self::BadChecksum => write!(f, "the handshake of the peer is damaged"),
            Self::UnknownVersion(version) => write!(
                f,
                "the peer speaks protocol version {version}, this server speaks version \
                 {PROTOCOL_VERSION}"
            ),
            Self::NoNode => write!(f, "the peer gave 0 as its node id"),
            Self::ThreadOutOfRange { thread, threads } => write!(
                f,
                "the peer named its thread {thread}, and has {threads} threads"
            ),
        }
    }
}

impl std::error::Error for HandshakeError {}

/// A difference between two nodes that keeps them from replicating to each
/// other. `ours` is the value of the node that compared, `theirs` that of
/// the node it is connected to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mismatch {
    /// The nodes belong to different clusters.
    Cluster {
        /// The cluster of this node.
        ours: u64,
        /// The cluster of the other node.
        theirs: u64,
    },
    /// The other node is not the one this connection was meant to reach.
    Node {
        /// The node expected at the other end.
        expected: u64,
        /// The node that answered.
        theirs: u64,
    },
    /// The other node has the id of this one.
    SameNode(u64),
    /// The nodes run different numbers of threads, so their shards are not
    /// the same sets of keys.
    Threads {
        /// The number of threads of this node.
        ours: u32,
        /// The number of threads of the other node.
        theirs: u32,
    },
    /// The connection joins threads with different numbers, which hold
    /// different shards.
    Thread {
        /// The thread at this end.
        ours: u32,
        /// The thread at the other end.
        theirs: u32,
    },
    /// The nodes assign keys to shards by different rules.
    ShardLayout {
        /// The identifier of the rule of this node.
        ours: u64,
        /// The identifier of the rule of the other node.
        theirs: u64,
    },
    /// The nodes write snapshots in different formats, so one could not
    /// load what the other sends.
    SnapshotFormat {
        /// The format version of this node.
        ours: u32,
        /// The format version of the other node.
        theirs: u32,
    },
}

impl std::fmt::Display for Mismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cluster { ours, theirs } => write!(
                f,
                "the peer belongs to cluster {theirs}, this server to cluster {ours}"
            ),
            Self::Node { expected, theirs } => {
                write!(f, "the peer is node {theirs}, expected node {expected}")
            }
            Self::SameNode(node) => write!(f, "the peer has the node id of this server, {node}"),
            Self::Threads { ours, theirs } => {
                write!(f, "the peer runs {theirs} threads, this server runs {ours}")
            }
            Self::Thread { ours, theirs } => write!(
                f,
                "the connection reached thread {theirs} of the peer from thread {ours}"
            ),
            Self::ShardLayout { ours, theirs } => write!(
                f,
                "the peer assigns keys to shards by rule {theirs:#x}, this server by \
                 {ours:#x}"
            ),
            Self::SnapshotFormat { ours, theirs } => write!(
                f,
                "the peer writes snapshots in format version {theirs}, this server in version \
                 {ours}"
            ),
        }
    }
}

impl std::error::Error for Mismatch {}

impl Hello {
    /// Appends the handshake to `out`.
    ///
    /// # Panics
    ///
    /// If the node is 0 or the thread is not one of the node's threads: no
    /// node would read such a handshake.
    pub fn encode(&self, out: &mut Vec<u8>) {
        assert!(self.node != 0, "a node id is not 0");
        assert!(
            self.thread < self.threads,
            "thread {} of {} threads",
            self.thread,
            self.threads
        );
        let start = out.len();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        out.extend_from_slice(&self.thread.to_le_bytes());
        out.extend_from_slice(&self.threads.to_le_bytes());
        out.extend_from_slice(&self.snapshot_format.to_le_bytes());
        out.extend_from_slice(&self.cluster.to_le_bytes());
        out.extend_from_slice(&self.node.to_le_bytes());
        out.extend_from_slice(&self.shard_layout.to_le_bytes());
        out.extend_from_slice(&self.max_memory.to_le_bytes());
        let checksum = xxh3_64(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
        debug_assert_eq!(out.len() - start, HELLO_LEN);
    }

    /// Reads the handshake at the start of `bytes`, the first bytes
    /// received on a connection. `None` if there are not enough bytes yet;
    /// the handshake is then the first [`HELLO_LEN`] bytes, and what
    /// follows them are frames.
    ///
    /// Bytes that cannot become a handshake are refused as soon as they
    /// differ from the magic number, without waiting for the rest.
    pub fn decode(bytes: &[u8]) -> Result<Option<Self>, HandshakeError> {
        let magic = bytes.len().min(MAGIC.len());
        if bytes[..magic] != MAGIC[..magic] {
            return Err(HandshakeError::BadMagic);
        }
        let Some(hello) = bytes.get(..HELLO_LEN) else {
            return Ok(None);
        };
        // Before anything else is believed, the version included: a node of
        // another version is to be told apart from damage.
        if xxh3_64(&hello[..HELLO_BODY_LEN]) != u64_at(hello, HELLO_BODY_LEN) {
            return Err(HandshakeError::BadChecksum);
        }
        let version = u32_at(hello, 8);
        if version != PROTOCOL_VERSION {
            return Err(HandshakeError::UnknownVersion(version));
        }
        let hello = Self {
            thread: u32_at(hello, 12),
            threads: u32_at(hello, 16),
            snapshot_format: u32_at(hello, 20),
            cluster: u64_at(hello, 24),
            node: u64_at(hello, 32),
            shard_layout: u64_at(hello, 40),
            max_memory: u64_at(hello, 48),
        };
        if hello.node == 0 {
            return Err(HandshakeError::NoNode);
        }
        if hello.thread >= hello.threads {
            return Err(HandshakeError::ThreadOutOfRange {
                thread: hello.thread,
                threads: hello.threads,
            });
        }
        Ok(Some(hello))
    }

    /// Whether this node can replicate with the node that sent `theirs`
    /// over this connection; if not, the first difference.
    ///
    /// `expected` is the node the connection was made to, for the side that
    /// made it; the side that accepted a connection passes `None` and
    /// learns who the other node is from `theirs`.
    ///
    /// The two memory limits are not compared. A caller that wants to warn
    /// about a difference compares [`max_memory`](Self::max_memory) itself.
    pub fn accept(&self, theirs: &Self, expected: Option<u64>) -> Result<(), Mismatch> {
        // A node of another cluster first: nothing else it says is of
        // interest.
        if theirs.cluster != self.cluster {
            return Err(Mismatch::Cluster {
                ours: self.cluster,
                theirs: theirs.cluster,
            });
        }
        if let Some(expected) = expected
            && theirs.node != expected
        {
            return Err(Mismatch::Node {
                expected,
                theirs: theirs.node,
            });
        }
        if theirs.node == self.node {
            return Err(Mismatch::SameNode(self.node));
        }
        if theirs.threads != self.threads {
            return Err(Mismatch::Threads {
                ours: self.threads,
                theirs: theirs.threads,
            });
        }
        if theirs.thread != self.thread {
            return Err(Mismatch::Thread {
                ours: self.thread,
                theirs: theirs.thread,
            });
        }
        if theirs.shard_layout != self.shard_layout {
            return Err(Mismatch::ShardLayout {
                ours: self.shard_layout,
                theirs: theirs.shard_layout,
            });
        }
        if theirs.snapshot_format != self.snapshot_format {
            return Err(Mismatch::SnapshotFormat {
                ours: self.snapshot_format,
                theirs: theirs.snapshot_format,
            });
        }
        Ok(())
    }
}

/// What a frame carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FrameKind {
    /// A message of the consensus protocol.
    Message,
    /// The start of a snapshot: what it contains and how long it is.
    SnapshotBegin,
    /// The next bytes of the snapshot that was begun.
    SnapshotChunk,
    /// The end of the snapshot that was begun.
    SnapshotEnd,
    /// What the sender knows about the node as a whole, as opposed to one
    /// group.
    NodeState,
    /// The members of the group as the sender has applied them: the epoch,
    /// the highest id and the table
    /// ([`MemberTable::encode`](crate::members::MemberTable::encode)).
    /// Sent behind the handshake and again after every change. It tells a
    /// node that was removed that it was.
    Members,
    /// What the sender has on its disk of the founding of its cluster
    /// ([`Says`](crate::founding::Says)), with a number of the sender's
    /// for this connection and the one the other node has sent on it.
    /// Sent behind the handshake and again when it changes. Two nodes
    /// take the other frames of each other only if they have the same
    /// mark; see [`Link`](crate::shard::Link).
    Founding,
}

impl FrameKind {
    /// Every kind, in the order of their numbers.
    pub const ALL: [Self; 7] = [
        Self::Message,
        Self::SnapshotBegin,
        Self::SnapshotChunk,
        Self::SnapshotEnd,
        Self::NodeState,
        Self::Members,
        Self::Founding,
    ];

    fn code(self) -> u8 {
        match self {
            Self::Message => 1,
            Self::SnapshotBegin => 2,
            Self::SnapshotChunk => 3,
            Self::SnapshotEnd => 4,
            Self::NodeState => 5,
            Self::Members => 6,
            Self::Founding => 7,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Message,
            2 => Self::SnapshotBegin,
            3 => Self::SnapshotChunk,
            4 => Self::SnapshotEnd,
            5 => Self::NodeState,
            6 => Self::Members,
            7 => Self::Founding,
            _ => return None,
        })
    }
}

/// One frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    /// What the frame carries.
    pub kind: FrameKind,
    /// The group, that is the shard, the frame is about.
    pub group: u32,
    /// The payload. Opaque to this module.
    pub payload: &'a [u8],
}

/// Why received bytes are not a frame. The stream cannot be read any
/// further.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameError {
    /// The length field says less than the shortest frame has.
    TooShort(u32),
    /// The length field says more than the longest frame has.
    TooLong(u32),
    /// The checksum of the frame does not match.
    BadChecksum,
    /// The frame is intact and of a kind this code does not know.
    UnknownKind(u8),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooShort(length) => write!(
                f,
                "a frame of the peer gives its length as {length}, the shortest is {MIN_LENGTH}"
            ),
            Self::TooLong(length) => write!(
                f,
                "a frame of the peer gives its length as {length}, the longest is {}",
                MIN_LENGTH + MAX_PAYLOAD_LEN
            ),
            Self::BadChecksum => write!(f, "a frame of the peer is damaged"),
            Self::UnknownKind(kind) => write!(f, "a frame of the peer has the unknown kind {kind}"),
        }
    }
}

impl std::error::Error for FrameError {}

/// A payload is longer than a frame can carry: its length in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PayloadTooLong(pub usize);

impl std::fmt::Display for PayloadTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a payload of {} bytes does not fit a frame, which carries {MAX_PAYLOAD_LEN}",
            self.0
        )
    }
}

impl std::error::Error for PayloadTooLong {}

/// Appends a frame to `out`. Nothing is appended if the payload is longer
/// than [`MAX_PAYLOAD_LEN`].
pub fn encode_frame(
    out: &mut Vec<u8>,
    kind: FrameKind,
    group: u32,
    payload: &[u8],
) -> Result<(), PayloadTooLong> {
    if payload.len() > MAX_PAYLOAD_LEN {
        return Err(PayloadTooLong(payload.len()));
    }
    out.reserve(FRAME_OVERHEAD + payload.len());
    let writer = FrameWriter::begin(out, kind, group);
    out.extend_from_slice(payload);
    writer.finish(out)
}

/// `true` if one of the frames in `bytes`, which are whole frames one
/// after another, is a message with entries of a log.
pub fn holds_entries(mut bytes: &[u8]) -> bool {
    while let Ok(Some((frame, len))) = Frame::decode(bytes) {
        let entries = frame.kind == FrameKind::Message
            && Message::decode(frame.payload).is_ok_and(|message| !message.entries.is_empty());
        if entries {
            return true;
        }
        bytes = &bytes[len..];
    }
    false
}

/// Writes a frame whose payload is produced straight into the output, so
/// that it need not exist anywhere else first.
///
/// ```
/// use shardcoredb_replication::peer::{Frame, FrameKind, FrameWriter};
///
/// let mut out = Vec::new();
/// let frame = FrameWriter::begin(&mut out, FrameKind::SnapshotChunk, 3);
/// out.extend_from_slice(b"first part, ");
/// out.extend_from_slice(b"second part");
/// frame.finish(&mut out).unwrap();
///
/// let (frame, len) = Frame::decode(&out).unwrap().unwrap();
/// assert_eq!(frame.payload, b"first part, second part");
/// assert_eq!(len, out.len());
/// ```
#[derive(Debug)]
#[must_use = "a frame that is not finished is not a frame"]
pub struct FrameWriter {
    start: usize,
}

impl FrameWriter {
    /// Starts a frame at the end of `out`. The payload is whatever is
    /// appended to `out` until [`finish`](Self::finish).
    pub fn begin(out: &mut Vec<u8>, kind: FrameKind, group: u32) -> Self {
        let start = out.len();
        out.extend_from_slice(&[0; LENGTH_LEN]);
        out.push(kind.code());
        out.extend_from_slice(&group.to_le_bytes());
        Self { start }
    }

    /// Completes the frame: `out` must be the vector it was begun in, with
    /// nothing but the payload added. If the payload is longer than
    /// [`MAX_PAYLOAD_LEN`], the frame is taken out of `out` again.
    ///
    /// # Panics
    ///
    /// If `out` is shorter than it was when the frame was begun.
    pub fn finish(self, out: &mut Vec<u8>) -> Result<(), PayloadTooLong> {
        let body = self.start + LENGTH_LEN;
        let payload = out
            .len()
            .checked_sub(self.start + FRAME_HEADER_LEN)
            .expect("the output still holds the start of the frame");
        if payload > MAX_PAYLOAD_LEN {
            out.truncate(self.start);
            return Err(PayloadTooLong(payload));
        }
        let length = u32::try_from(MIN_LENGTH + payload).expect("bounded by the longest payload");
        out[self.start..body].copy_from_slice(&length.to_le_bytes());
        let checksum = checksum(&out[body..]);
        out.extend_from_slice(&checksum.to_le_bytes());
        Ok(())
    }
}

impl<'a> Frame<'a> {
    /// Reads the frame at the start of `bytes`. Returns it with its length
    /// in bytes: the next frame starts that far into `bytes`. `None` if
    /// the frame is not complete yet.
    ///
    /// A length field that no frame can have is an error as soon as its
    /// four bytes are there. Nothing else of a frame is looked at until
    /// all of it has arrived, so the result does not depend on how the
    /// stream was cut.
    pub fn decode(bytes: &'a [u8]) -> Result<Option<(Self, usize)>, FrameError> {
        if bytes.len() < LENGTH_LEN {
            return Ok(None);
        }
        let length = u32_at(bytes, 0);
        // A `usize` holds any `u32` on the platforms the server runs on;
        // elsewhere a length that does not fit is too long all the same.
        let rest = usize::try_from(length).unwrap_or(usize::MAX);
        if rest < MIN_LENGTH {
            return Err(FrameError::TooShort(length));
        }
        if rest > MIN_LENGTH + MAX_PAYLOAD_LEN {
            return Err(FrameError::TooLong(length));
        }
        let len = LENGTH_LEN + rest;
        let Some(frame) = bytes.get(..len) else {
            return Ok(None);
        };
        let (body, sum) = frame[LENGTH_LEN..].split_at(rest - CHECKSUM_LEN);
        if checksum(body) != u32_at(sum, 0) {
            return Err(FrameError::BadChecksum);
        }
        // Behind the checksum: an unknown kind is then what the other node
        // sent, not what damage made of it.
        let kind = FrameKind::from_code(body[0]).ok_or(FrameError::UnknownKind(body[0]))?;
        let frame = Self {
            kind,
            group: u32_at(body, 1),
            payload: &body[FRAME_HEADER_LEN - LENGTH_LEN..],
        };
        Ok(Some((frame, len)))
    }
}

/// The checksum of a frame, over its kind, group and payload.
fn checksum(body: &[u8]) -> u32 {
    // The low half, on purpose.
    xxh3_64(body) as u32
}

/// Why the bytes received on a connection cannot be read any further.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundError {
    /// The connection did not begin with a handshake this code can talk to.
    Handshake(HandshakeError),
    /// A frame is not valid.
    Frame(FrameError),
}

impl std::fmt::Display for InboundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Handshake(error) => error.fmt(f),
            Self::Frame(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for InboundError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Handshake(error) => Some(error),
            Self::Frame(error) => Some(error),
        }
    }
}

impl From<HandshakeError> for InboundError {
    fn from(error: HandshakeError) -> Self {
        Self::Handshake(error)
    }
}

impl From<FrameError> for InboundError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

/// What the other node sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// Its handshake: always the first event of a connection, and only the
    /// first. Whether the node is one to talk to is for the receiver to
    /// decide ([`Hello::accept`]).
    Hello(Hello),
    /// A frame.
    Frame(Frame<'a>),
}

/// The receiving side of one connection: takes the bytes as they arrive,
/// in pieces of any size, and gives out the handshake and then the frames.
///
/// The bytes of an incomplete handshake or frame are kept until the rest
/// arrives. A caller that takes every event out after each
/// [`push`](Self::push) never has more kept here than one incomplete frame,
/// which is bounded by [`MAX_PAYLOAD_LEN`].
#[derive(Clone, Debug, Default)]
pub struct Inbound {
    /// Bytes received and not given out yet, from `start` on.
    buf: Vec<u8>,
    start: usize,
    greeted: bool,
    failed: Option<InboundError>,
}

impl Inbound {
    /// The receiving side of a connection on which nothing has arrived.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds bytes received on the connection. They are dropped if the
    /// connection has failed.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        // Here and not when an event is taken, which leaves bytes borrowed.
        if self.start == self.buf.len() {
            self.buf.clear();
        } else {
            self.buf.drain(..self.start);
        }
        self.start = 0;
        self.buf.extend_from_slice(bytes);
    }

    /// The number of bytes received that are not part of an event given
    /// out: those of an incomplete handshake or frame, and of events not
    /// taken yet.
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.start
    }

    /// The next thing the other node sent, or `None` if it has not arrived
    /// completely.
    ///
    /// An error is final: the connection must be closed, and every later
    /// call returns the same error.
    pub fn next_event(&mut self) -> Result<Option<Event<'_>>, InboundError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        let bytes = &self.buf[self.start..];
        if !self.greeted {
            return match Hello::decode(bytes) {
                Ok(Some(hello)) => {
                    self.greeted = true;
                    self.start += HELLO_LEN;
                    Ok(Some(Event::Hello(hello)))
                }
                Ok(None) => Ok(None),
                Err(error) => {
                    let error = InboundError::Handshake(error);
                    self.failed = Some(error);
                    Err(error)
                }
            };
        }
        match Frame::decode(bytes) {
            Ok(Some((frame, len))) => {
                self.start += len;
                Ok(Some(Event::Frame(frame)))
            }
            Ok(None) => Ok(None),
            Err(error) => {
                let error = InboundError::Frame(error);
                self.failed = Some(error);
                Err(error)
            }
        }
    }
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

#[cfg(test)]
mod tests;
