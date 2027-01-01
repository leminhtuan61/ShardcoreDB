//! Tests of the handshake and of the frames.
//!
//! What one node writes is read back by the receiving side of another, with
//! the stream cut into pieces in every way, cut short, and damaged. The
//! receiver must give out exactly what was written when the bytes arrive
//! intact, whatever the pieces; and when they do not, it must give out what
//! was written before the cut or the damage and nothing else, never an
//! event that was not sent.

use proptest::prelude::*;

use super::*;

const HELLO: Hello = Hello {
    cluster: 0xc1c2_c3c4_c5c6_c7c8,
    node: 2,
    thread: 3,
    threads: 8,
    shard_layout: 0xef76_6572_6b69_6c6c,
    snapshot_format: 2,
    max_memory: 0x0000_0001_0000_0000,
};

/// An event that owns its payload.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Sent {
    Hello(Hello),
    Frame(FrameKind, u32, Vec<u8>),
}

impl Sent {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Hello(hello) => hello.encode(out),
            Self::Frame(kind, group, payload) => {
                encode_frame(out, *kind, *group, payload).unwrap();
            }
        }
    }
}

/// Takes every event that is complete. Returns the error the stream ended
/// with, if it did.
fn drain(inbound: &mut Inbound, into: &mut Vec<Sent>) -> Option<InboundError> {
    loop {
        match inbound.next_event() {
            Ok(Some(Event::Hello(hello))) => into.push(Sent::Hello(hello)),
            Ok(Some(Event::Frame(frame))) => {
                into.push(Sent::Frame(frame.kind, frame.group, frame.payload.to_vec()));
            }
            Ok(None) => return None,
            Err(error) => {
                // An error is final.
                assert_eq!(inbound.next_event(), Err(error));
                return Some(error);
            }
        }
    }
}

/// Reads a stream that arrives in the given pieces.
fn receive<'a>(pieces: impl IntoIterator<Item = &'a [u8]>) -> (Vec<Sent>, Option<InboundError>) {
    let mut inbound = Inbound::new();
    let mut events = Vec::new();
    for piece in pieces {
        inbound.push(piece);
        if let Some(error) = drain(&mut inbound, &mut events) {
            return (events, Some(error));
        }
    }
    (events, None)
}

/// A handshake and frames of every kind, with payloads of several lengths,
/// the empty one included.
fn sample() -> Vec<Sent> {
    vec![
        Sent::Hello(HELLO),
        Sent::Frame(FrameKind::Message, 3, b"append entries".to_vec()),
        Sent::Frame(FrameKind::NodeState, 0, Vec::new()),
        Sent::Frame(FrameKind::SnapshotBegin, 3, vec![0xab; 40]),
        Sent::Frame(FrameKind::SnapshotChunk, u32::MAX, (0..=255).collect()),
        Sent::Frame(FrameKind::SnapshotEnd, 3, vec![0]),
        Sent::Frame(FrameKind::Message, 7, b"x".to_vec()),
    ]
}

/// The bytes of a stream, and where each of its events ends.
fn stream(events: &[Sent]) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = Vec::new();
    let mut ends = Vec::new();
    for event in events {
        event.encode(&mut bytes);
        ends.push(bytes.len());
    }
    (bytes, ends)
}

/// The number of events that end at or before `at`.
fn complete_before(ends: &[usize], at: usize) -> usize {
    ends.iter().take_while(|&&end| end <= at).count()
}

/// A handshake with these bytes under a checksum that matches them.
fn sealed_hello(mut body: Vec<u8>) -> Vec<u8> {
    assert_eq!(body.len(), HELLO_BODY_LEN);
    let checksum = xxh3_64(&body);
    body.extend_from_slice(&checksum.to_le_bytes());
    body
}

/// A frame of any kind byte, with a checksum that matches.
fn raw_frame(kind: u8, group: u32, payload: &[u8]) -> Vec<u8> {
    let mut body = vec![kind];
    body.extend_from_slice(&group.to_le_bytes());
    body.extend_from_slice(payload);
    let mut frame = ((body.len() + CHECKSUM_LEN) as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&body);
    frame.extend_from_slice(&checksum(&body).to_le_bytes());
    frame
}

// The handshake.

#[test]
fn hello_has_the_documented_layout() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    assert_eq!(bytes.len(), HELLO_LEN);
    assert_eq!(&bytes[0..8], b"SCDBPEER");
    assert_eq!(bytes[8..12], 3u32.to_le_bytes());
    assert_eq!(bytes[12..16], 3u32.to_le_bytes());
    assert_eq!(bytes[16..20], 8u32.to_le_bytes());
    assert_eq!(bytes[20..24], 2u32.to_le_bytes());
    assert_eq!(bytes[24..32], 0xc1c2_c3c4_c5c6_c7c8u64.to_le_bytes());
    assert_eq!(bytes[32..40], 2u64.to_le_bytes());
    assert_eq!(bytes[40..48], 0xef76_6572_6b69_6c6cu64.to_le_bytes());
    assert_eq!(bytes[48..56], 0x0000_0001_0000_0000u64.to_le_bytes());
    assert_eq!(bytes[56..64], xxh3_64(&bytes[..56]).to_le_bytes());
    assert_eq!(Hello::decode(&bytes), Ok(Some(HELLO)));
}

#[test]
fn hello_is_appended_and_read_from_the_front() {
    let mut bytes = b"before".to_vec();
    HELLO.encode(&mut bytes);
    bytes.extend_from_slice(b"after");
    assert_eq!(&bytes[..6], b"before");
    assert_eq!(Hello::decode(&bytes[6..]), Ok(Some(HELLO)));
}

#[test]
fn an_incomplete_hello_is_waited_for() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    for len in 0..HELLO_LEN {
        assert_eq!(Hello::decode(&bytes[..len]), Ok(None), "{len} bytes");
    }
}

#[test]
fn something_else_is_refused_at_its_first_wrong_byte() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    for at in 0..MAGIC.len() {
        let mut other = bytes.clone();
        other[at] ^= 0x20;
        for len in 0..=HELLO_LEN {
            let expected = if len > at {
                Err(HandshakeError::BadMagic)
            } else {
                Ok(None)
            };
            assert_eq!(
                Hello::decode(&other[..len]),
                expected,
                "byte {at}, {len} bytes"
            );
        }
    }
    // What a client of the server would send to the wrong port.
    assert_eq!(
        Hello::decode(b"*1\r\n$4\r\nPING\r\n"),
        Err(HandshakeError::BadMagic)
    );
}

#[test]
fn every_flipped_bit_of_a_hello_is_refused() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    for bit in 0..HELLO_LEN * 8 {
        let mut damaged = bytes.clone();
        damaged[bit / 8] ^= 1 << (bit % 8);
        let expected = if bit / 8 < MAGIC.len() {
            HandshakeError::BadMagic
        } else {
            HandshakeError::BadChecksum
        };
        assert_eq!(Hello::decode(&damaged), Err(expected), "bit {bit}");
    }
}

#[test]
fn another_protocol_version_is_named() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    for version in [0u32, 1, 2, 4, u32::MAX] {
        let mut body = bytes[..HELLO_BODY_LEN].to_vec();
        body[8..12].copy_from_slice(&version.to_le_bytes());
        let other = sealed_hello(body);
        assert_eq!(
            Hello::decode(&other),
            Err(HandshakeError::UnknownVersion(version))
        );
        // Whatever else a later version put in its fields.
        let mut body = other[..HELLO_BODY_LEN].to_vec();
        body[12..].fill(0);
        assert_eq!(
            Hello::decode(&sealed_hello(body)),
            Err(HandshakeError::UnknownVersion(version))
        );
    }
    // Without a matching checksum it is damage, not a version.
    let mut damaged = bytes.clone();
    damaged[8] = 2;
    assert_eq!(Hello::decode(&damaged), Err(HandshakeError::BadChecksum));
}

#[test]
fn a_hello_that_makes_no_sense_is_refused() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);

    let mut body = bytes[..HELLO_BODY_LEN].to_vec();
    body[32..40].copy_from_slice(&0u64.to_le_bytes());
    assert_eq!(
        Hello::decode(&sealed_hello(body)),
        Err(HandshakeError::NoNode)
    );

    for (thread, threads) in [(8u32, 8u32), (9, 8), (0, 0), (u32::MAX, 1)] {
        let mut body = bytes[..HELLO_BODY_LEN].to_vec();
        body[12..16].copy_from_slice(&thread.to_le_bytes());
        body[16..20].copy_from_slice(&threads.to_le_bytes());
        assert_eq!(
            Hello::decode(&sealed_hello(body)),
            Err(HandshakeError::ThreadOutOfRange { thread, threads })
        );
    }
}

#[test]
#[should_panic(expected = "a node id is not 0")]
fn a_hello_without_a_node_is_not_written() {
    Hello { node: 0, ..HELLO }.encode(&mut Vec::new());
}

#[test]
#[should_panic(expected = "thread 8 of 8 threads")]
fn a_hello_of_a_thread_that_does_not_exist_is_not_written() {
    Hello { thread: 8, ..HELLO }.encode(&mut Vec::new());
}

#[test]
fn nodes_that_agree_accept_each_other() {
    let theirs = Hello { node: 5, ..HELLO };
    assert_eq!(HELLO.accept(&theirs, None), Ok(()));
    assert_eq!(HELLO.accept(&theirs, Some(5)), Ok(()));
    assert_eq!(theirs.accept(&HELLO, None), Ok(()));
    assert_eq!(theirs.accept(&HELLO, Some(2)), Ok(()));
}

#[test]
fn a_different_memory_limit_is_not_a_reason_to_refuse() {
    let theirs = Hello {
        node: 5,
        max_memory: 1,
        ..HELLO
    };
    assert_eq!(HELLO.accept(&theirs, Some(5)), Ok(()));
    assert_eq!(theirs.accept(&HELLO, Some(2)), Ok(()));
}

#[test]
fn every_difference_is_refused_and_names_both_values() {
    let peer = Hello { node: 5, ..HELLO };
    let cases = [
        (
            Hello { cluster: 9, ..peer },
            Mismatch::Cluster {
                ours: HELLO.cluster,
                theirs: 9,
            },
            "the peer belongs to cluster 9, this server to cluster 13961937044701104072",
        ),
        (
            Hello { node: 6, ..peer },
            Mismatch::Node {
                expected: 5,
                theirs: 6,
            },
            "the peer is node 6, expected node 5",
        ),
        (
            Hello {
                thread: 3,
                threads: 4,
                ..peer
            },
            Mismatch::Threads { ours: 8, theirs: 4 },
            "the peer runs 4 threads, this server runs 8",
        ),
        (
            Hello { thread: 4, ..peer },
            Mismatch::Thread { ours: 3, theirs: 4 },
            "the connection reached thread 4 of the peer from thread 3",
        ),
        (
            Hello {
                shard_layout: 0x1234,
                ..peer
            },
            Mismatch::ShardLayout {
                ours: HELLO.shard_layout,
                theirs: 0x1234,
            },
            "the peer assigns keys to shards by rule 0x1234, this server by \
             0xef7665726b696c6c",
        ),
        (
            Hello {
                snapshot_format: 1,
                ..peer
            },
            Mismatch::SnapshotFormat { ours: 2, theirs: 1 },
            "the peer writes snapshots in format version 1, this server in version 2",
        ),
    ];
    for (theirs, mismatch, message) in cases {
        assert_eq!(HELLO.accept(&theirs, Some(5)), Err(mismatch));
        assert_eq!(mismatch.to_string(), message);
    }
}

#[test]
fn a_node_does_not_accept_itself() {
    assert_eq!(HELLO.accept(&HELLO, None), Err(Mismatch::SameNode(2)));
    // The node that was meant, and still the wrong one to talk to.
    assert_eq!(HELLO.accept(&HELLO, Some(2)), Err(Mismatch::SameNode(2)));
    assert_eq!(
        Mismatch::SameNode(2).to_string(),
        "the peer has the node id of this server, 2"
    );
}

#[test]
fn the_cluster_is_compared_before_anything_else() {
    let theirs = Hello {
        cluster: 1,
        node: 2,
        thread: 0,
        threads: 1,
        shard_layout: 0,
        snapshot_format: 0,
        max_memory: 0,
    };
    assert_eq!(
        HELLO.accept(&theirs, Some(4)),
        Err(Mismatch::Cluster {
            ours: HELLO.cluster,
            theirs: 1
        })
    );
}

#[test]
fn without_an_expected_node_any_other_node_is_accepted() {
    for node in [1, 3, u64::MAX] {
        assert_eq!(HELLO.accept(&Hello { node, ..HELLO }, None), Ok(()));
    }
}

// Frames.

#[test]
fn a_frame_has_the_documented_layout() {
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::SnapshotChunk, 0x0102_0304, b"abc").unwrap();
    assert_eq!(bytes.len(), FRAME_OVERHEAD + 3);
    assert_eq!(bytes[0..4], 12u32.to_le_bytes());
    assert_eq!(bytes[4], 3);
    assert_eq!(bytes[5..9], 0x0102_0304u32.to_le_bytes());
    assert_eq!(&bytes[9..12], b"abc");
    let checksum = xxh3_64(&bytes[4..12]) as u32;
    assert_eq!(bytes[12..16], checksum.to_le_bytes());
}

#[test]
fn every_kind_round_trips_with_its_number() {
    for (kind, code) in FrameKind::ALL.into_iter().zip(1u8..) {
        let mut bytes = Vec::new();
        encode_frame(&mut bytes, kind, 9, b"payload").unwrap();
        assert_eq!(bytes[4], code);
        let frame = Frame {
            kind,
            group: 9,
            payload: b"payload",
        };
        assert_eq!(Frame::decode(&bytes), Ok(Some((frame, bytes.len()))));
        assert_eq!(bytes, raw_frame(code, 9, b"payload"));
    }
}

#[test]
fn a_frame_without_payload_round_trips() {
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::SnapshotEnd, 0, b"").unwrap();
    assert_eq!(bytes.len(), FRAME_OVERHEAD);
    let frame = Frame {
        kind: FrameKind::SnapshotEnd,
        group: 0,
        payload: b"",
    };
    assert_eq!(Frame::decode(&bytes), Ok(Some((frame, FRAME_OVERHEAD))));
}

#[test]
fn decoding_reads_one_frame_and_says_where_the_next_starts() {
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, 1, b"first").unwrap();
    let first = bytes.len();
    encode_frame(&mut bytes, FrameKind::Message, 2, b"second").unwrap();
    let (frame, len) = Frame::decode(&bytes).unwrap().unwrap();
    assert_eq!((frame.group, frame.payload, len), (1, &b"first"[..], first));
    let (frame, len) = Frame::decode(&bytes[first..]).unwrap().unwrap();
    assert_eq!(
        (frame.group, frame.payload, len),
        (2, &b"second"[..], bytes.len() - first)
    );
    assert_eq!(Frame::decode(&bytes[bytes.len()..]), Ok(None));
}

#[test]
fn an_incomplete_frame_is_waited_for() {
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, 1, b"some payload").unwrap();
    for len in 0..bytes.len() {
        assert_eq!(Frame::decode(&bytes[..len]), Ok(None), "{len} bytes");
    }
}

#[test]
fn a_writer_frames_what_is_appended_to_the_output() {
    let mut expected = b"before".to_vec();
    encode_frame(&mut expected, FrameKind::Message, 4, b"one two").unwrap();

    let mut out = b"before".to_vec();
    let writer = FrameWriter::begin(&mut out, FrameKind::Message, 4);
    out.extend_from_slice(b"one ");
    out.extend_from_slice(b"two");
    writer.finish(&mut out).unwrap();
    assert_eq!(out, expected);

    // And with nothing appended.
    let mut out = Vec::new();
    FrameWriter::begin(&mut out, FrameKind::NodeState, 0)
        .finish(&mut out)
        .unwrap();
    assert_eq!(out, raw_frame(5, 0, b""));
}

#[test]
fn the_longest_payload_is_carried_and_one_byte_more_is_not() {
    let payload = vec![0x5a; MAX_PAYLOAD_LEN + 1];

    let mut bytes = Vec::new();
    encode_frame(
        &mut bytes,
        FrameKind::SnapshotChunk,
        1,
        &payload[..MAX_PAYLOAD_LEN],
    )
    .unwrap();
    let (frame, len) = Frame::decode(&bytes).unwrap().unwrap();
    assert_eq!(len, bytes.len());
    assert_eq!(frame.payload.len(), MAX_PAYLOAD_LEN);
    assert!(frame.payload == &payload[..MAX_PAYLOAD_LEN]);

    let mut out = b"kept".to_vec();
    assert_eq!(
        encode_frame(&mut out, FrameKind::SnapshotChunk, 1, &payload),
        Err(PayloadTooLong(MAX_PAYLOAD_LEN + 1))
    );
    assert_eq!(out, b"kept");

    let writer = FrameWriter::begin(&mut out, FrameKind::SnapshotChunk, 1);
    out.extend_from_slice(&payload);
    assert_eq!(
        writer.finish(&mut out),
        Err(PayloadTooLong(MAX_PAYLOAD_LEN + 1))
    );
    assert_eq!(out, b"kept");

    // A frame that was written with such a payload all the same.
    let oversize = raw_frame(3, 1, &payload);
    assert_eq!(
        Frame::decode(&oversize),
        Err(FrameError::TooLong(
            (MIN_LENGTH + MAX_PAYLOAD_LEN + 1) as u32
        ))
    );
}

#[test]
fn an_oversize_frame_is_refused_from_its_length_alone() {
    let longest = (MIN_LENGTH + MAX_PAYLOAD_LEN) as u32;
    for length in [longest + 1, longest * 2, u32::MAX] {
        let bytes = length.to_le_bytes();
        assert_eq!(Frame::decode(&bytes), Err(FrameError::TooLong(length)));
        // Not before the length is complete.
        assert_eq!(Frame::decode(&bytes[..3]), Ok(None));

        let mut inbound = Inbound::new();
        let mut hello = Vec::new();
        HELLO.encode(&mut hello);
        inbound.push(&hello);
        inbound.push(&bytes);
        assert_eq!(inbound.next_event(), Ok(Some(Event::Hello(HELLO))));
        assert_eq!(
            inbound.next_event(),
            Err(InboundError::Frame(FrameError::TooLong(length)))
        );
    }
    // The longest length is not refused; the frame is waited for.
    assert_eq!(Frame::decode(&longest.to_le_bytes()), Ok(None));
}

#[test]
fn a_length_shorter_than_a_frame_is_refused() {
    for length in 0..MIN_LENGTH as u32 {
        let mut bytes = length.to_le_bytes().to_vec();
        assert_eq!(Frame::decode(&bytes), Err(FrameError::TooShort(length)));
        bytes.extend_from_slice(&[0; 32]);
        assert_eq!(Frame::decode(&bytes), Err(FrameError::TooShort(length)));
    }
}

#[test]
fn an_unknown_kind_is_named_only_in_an_intact_frame() {
    for kind in [0u8, 8, 0xff] {
        let bytes = raw_frame(kind, 1, b"payload");
        assert_eq!(Frame::decode(&bytes), Err(FrameError::UnknownKind(kind)));
        for len in 0..bytes.len() {
            assert_eq!(Frame::decode(&bytes[..len]), Ok(None));
        }
    }
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, 1, b"payload").unwrap();
    bytes[4] = 7;
    assert_eq!(Frame::decode(&bytes), Err(FrameError::BadChecksum));
}

#[test]
fn the_members_of_a_group_travel_in_a_frame_behind_the_handshake_as_it_was() {
    use crate::members::{MemberChange, MemberTable};

    let members = MemberTable::from_ids(&[1, 2, 3], &[])
        .change(&MemberChange::Add {
            id: 4,
            address: "127.0.0.1:7030".to_owned(),
        })
        .unwrap();
    let mut sent = Vec::new();
    HELLO.encode(&mut sent);
    // The handshake has the length it always had, and says the version
    // of the protocol that has this kind of frame.
    assert_eq!(sent.len(), 64);
    assert_eq!(sent[8..12], 3u32.to_le_bytes());
    let frame = FrameWriter::begin(&mut sent, FrameKind::Members, 3);
    members.encode(&mut sent);
    frame.finish(&mut sent).unwrap();
    assert_eq!(sent[HELLO_LEN + 4], 6, "the kind");

    let mut inbound = Inbound::new();
    inbound.push(&sent);
    assert_eq!(inbound.next_event(), Ok(Some(Event::Hello(HELLO))));
    match inbound.next_event() {
        Ok(Some(Event::Frame(frame))) => {
            assert_eq!((frame.kind, frame.group), (FrameKind::Members, 3));
            assert_eq!(MemberTable::decode(frame.payload), Some(members));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(inbound.next_event(), Ok(None));
}

#[test]
fn errors_say_what_is_wrong() {
    assert_eq!(
        HandshakeError::UnknownVersion(1).to_string(),
        "the peer speaks protocol version 1, this server speaks version 3"
    );
    assert_eq!(
        HandshakeError::ThreadOutOfRange {
            thread: 9,
            threads: 8
        }
        .to_string(),
        "the peer named its thread 9, and has 8 threads"
    );
    assert_eq!(
        FrameError::TooLong(u32::MAX).to_string(),
        "a frame of the peer gives its length as 4294967295, the longest is 4194313"
    );
    assert_eq!(
        FrameError::TooShort(3).to_string(),
        "a frame of the peer gives its length as 3, the shortest is 9"
    );
    assert_eq!(
        InboundError::from(FrameError::UnknownKind(9)).to_string(),
        "a frame of the peer has the unknown kind 9"
    );
    assert_eq!(
        InboundError::from(HandshakeError::BadMagic).to_string(),
        "the peer does not speak the peer protocol"
    );
    assert_eq!(
        PayloadTooLong(5_000_000).to_string(),
        "a payload of 5000000 bytes does not fit a frame, which carries 4194304"
    );
}

// The receiving side of a connection.

#[test]
fn a_stream_is_read_in_one_piece() {
    let events = sample();
    let (bytes, _) = stream(&events);
    assert_eq!(receive([&bytes[..]]), (events, None));
}

#[test]
fn a_stream_is_read_the_same_at_every_split_point() {
    let events = sample();
    let (bytes, ends) = stream(&events);
    for at in 0..=bytes.len() {
        let mut inbound = Inbound::new();
        let mut got = Vec::new();
        inbound.push(&bytes[..at]);
        assert_eq!(drain(&mut inbound, &mut got), None, "split at {at}");
        // Before the second piece: the events that are complete, and the
        // rest kept.
        let complete = complete_before(&ends, at);
        assert_eq!(got, events[..complete], "split at {at}");
        let consumed = complete.checked_sub(1).map_or(0, |last| ends[last]);
        assert_eq!(inbound.buffered(), at - consumed, "split at {at}");

        inbound.push(&bytes[at..]);
        assert_eq!(drain(&mut inbound, &mut got), None, "split at {at}");
        assert_eq!(got, events, "split at {at}");
        assert_eq!(inbound.buffered(), 0);
    }
}

#[test]
fn a_stream_is_read_the_same_at_every_pair_of_split_points() {
    let events = vec![
        Sent::Hello(HELLO),
        Sent::Frame(FrameKind::Message, 3, b"abc".to_vec()),
        Sent::Frame(FrameKind::NodeState, 0, Vec::new()),
    ];
    let (bytes, _) = stream(&events);
    for first in 0..=bytes.len() {
        for second in first..=bytes.len() {
            let pieces = [&bytes[..first], &bytes[first..second], &bytes[second..]];
            assert_eq!(
                receive(pieces),
                (events.clone(), None),
                "split at {first} and {second}"
            );
        }
    }
}

#[test]
fn a_stream_is_read_byte_by_byte() {
    let events = sample();
    let (bytes, _) = stream(&events);
    assert_eq!(receive(bytes.chunks(1)), (events, None));
}

#[test]
fn events_need_not_be_taken_after_every_piece() {
    let events = sample();
    let (bytes, _) = stream(&events);
    let mut inbound = Inbound::new();
    for piece in bytes.chunks(7) {
        inbound.push(piece);
    }
    assert_eq!(inbound.buffered(), bytes.len());
    let mut got = Vec::new();
    assert_eq!(drain(&mut inbound, &mut got), None);
    assert_eq!(got, events);
}

#[test]
fn a_stream_cut_short_gives_the_events_before_the_cut() {
    let events = sample();
    let (bytes, ends) = stream(&events);
    for len in 0..=bytes.len() {
        let complete = complete_before(&ends, len);
        assert_eq!(
            receive([&bytes[..len]]),
            (events[..complete].to_vec(), None),
            "cut at {len}"
        );
    }
}

#[test]
fn every_flipped_bit_stops_the_stream_before_the_damaged_event() {
    let events = sample();
    let (bytes, ends) = stream(&events);
    for bit in 0..bytes.len() * 8 {
        let at = bit / 8;
        let mut damaged = bytes.clone();
        damaged[at] ^= 1 << (bit % 8);
        // The event the bit is in.
        let hit = complete_before(&ends, at);
        let start = hit.checked_sub(1).map_or(0, |last| ends[last]);

        for pieces in [
            vec![&damaged[..]],
            damaged.chunks(1).collect(),
            damaged.chunks(13).collect(),
        ] {
            let (got, error) = receive(pieces);
            assert_eq!(got, events[..hit], "bit {bit}");
            let expected = if hit == 0 {
                Some(InboundError::Handshake(if at < MAGIC.len() {
                    HandshakeError::BadMagic
                } else {
                    HandshakeError::BadChecksum
                }))
            } else if at >= start + LENGTH_LEN {
                Some(InboundError::Frame(FrameError::BadChecksum))
            } else {
                // In a length: the frame now ends somewhere else. Where
                // that is still inside the stream, the checksum is of
                // other bytes; where it is not, the frame is never
                // complete; and some lengths no frame has.
                let length = u32_at(&damaged, start);
                let rest = length as usize;
                if rest < MIN_LENGTH {
                    Some(InboundError::Frame(FrameError::TooShort(length)))
                } else if rest > MIN_LENGTH + MAX_PAYLOAD_LEN {
                    Some(InboundError::Frame(FrameError::TooLong(length)))
                } else if start + LENGTH_LEN + rest <= damaged.len() {
                    Some(InboundError::Frame(FrameError::BadChecksum))
                } else {
                    None
                }
            };
            assert_eq!(error, expected, "bit {bit}");
        }
    }
}

#[test]
fn a_connection_that_failed_stays_failed() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    bytes.extend_from_slice(&raw_frame(9, 0, b""));
    encode_frame(&mut bytes, FrameKind::Message, 1, b"behind the damage").unwrap();

    let mut inbound = Inbound::new();
    inbound.push(&bytes);
    assert_eq!(inbound.next_event(), Ok(Some(Event::Hello(HELLO))));
    let error = InboundError::Frame(FrameError::UnknownKind(9));
    assert_eq!(inbound.next_event(), Err(error));
    assert_eq!(inbound.next_event(), Err(error));

    // What arrives afterwards is not kept and not read.
    let buffered = inbound.buffered();
    let mut more = Vec::new();
    encode_frame(&mut more, FrameKind::Message, 1, b"later").unwrap();
    inbound.push(&more);
    assert_eq!(inbound.buffered(), buffered);
    assert_eq!(inbound.next_event(), Err(error));
}

#[test]
fn a_connection_that_does_not_begin_with_a_hello_fails() {
    // A frame first.
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, 1, b"payload").unwrap();
    let mut inbound = Inbound::new();
    inbound.push(&bytes);
    let error = InboundError::Handshake(HandshakeError::BadMagic);
    assert_eq!(inbound.next_event(), Err(error));

    // A request of a client, from its first byte.
    let mut inbound = Inbound::new();
    inbound.push(b"*");
    assert_eq!(inbound.next_event(), Err(error));
}

#[test]
fn a_second_hello_is_not_a_frame() {
    let mut bytes = Vec::new();
    HELLO.encode(&mut bytes);
    HELLO.encode(&mut bytes);
    let (got, error) = receive([&bytes[..]]);
    assert_eq!(got, [Sent::Hello(HELLO)]);
    // "SCDB" read as a length.
    let length = u32::from_le_bytes(*b"SCDB");
    assert_eq!(
        error,
        Some(InboundError::Frame(FrameError::TooLong(length)))
    );
}

#[test]
fn nothing_received_is_no_event() {
    let mut inbound = Inbound::new();
    assert_eq!(inbound.next_event(), Ok(None));
    inbound.push(&[]);
    assert_eq!(inbound.next_event(), Ok(None));
    assert_eq!(inbound.buffered(), 0);
}

// Properties.

fn hello() -> impl Strategy<Value = Hello> {
    (
        any::<u64>(),
        1..=u64::MAX,
        (1u32..=64).prop_flat_map(|threads| (0..threads, Just(threads))),
        any::<u64>(),
        any::<u32>(),
        any::<u64>(),
    )
        .prop_map(
            |(cluster, node, (thread, threads), shard_layout, snapshot_format, max_memory)| Hello {
                cluster,
                node,
                thread,
                threads,
                shard_layout,
                snapshot_format,
                max_memory,
            },
        )
}

/// A hello that differs from another in few fields, so that a pair of them
/// agrees often enough.
fn hello_near(base: Hello) -> impl Strategy<Value = Hello> {
    (
        prop_oneof![3 => Just(base.cluster), 1 => any::<u64>()],
        prop_oneof![1 => Just(base.node), 3 => 1..=u64::MAX],
        prop_oneof![
            3 => Just((base.thread, base.threads)),
            1 => (1u32..=64).prop_flat_map(|threads| (0..threads, Just(threads))),
        ],
        prop_oneof![3 => Just(base.shard_layout), 1 => any::<u64>()],
        prop_oneof![3 => Just(base.snapshot_format), 1 => any::<u32>()],
        any::<u64>(),
    )
        .prop_map(
            |(cluster, node, (thread, threads), shard_layout, snapshot_format, max_memory)| Hello {
                cluster,
                node,
                thread,
                threads,
                shard_layout,
                snapshot_format,
                max_memory,
            },
        )
}

fn frame() -> impl Strategy<Value = Sent> {
    (
        proptest::sample::select(FrameKind::ALL.to_vec()),
        any::<u32>(),
        proptest::collection::vec(any::<u8>(), 0..60),
    )
        .prop_map(|(kind, group, payload)| Sent::Frame(kind, group, payload))
}

fn events() -> impl Strategy<Value = Vec<Sent>> {
    (hello(), proptest::collection::vec(frame(), 0..8)).prop_map(|(hello, frames)| {
        let mut events = vec![Sent::Hello(hello)];
        events.extend(frames);
        events
    })
}

/// Cuts `bytes` behind every position for which `cuts` says so.
fn pieces<'a>(bytes: &'a [u8], cuts: &[bool]) -> Vec<&'a [u8]> {
    let mut pieces = Vec::new();
    let mut start = 0;
    for at in 1..bytes.len() {
        if cuts[at % cuts.len()] {
            pieces.push(&bytes[start..at]);
            start = at;
        }
    }
    pieces.push(&bytes[start..]);
    pieces
}

proptest! {
    #[test]
    fn hellos_round_trip(hello in hello()) {
        let mut bytes = Vec::new();
        hello.encode(&mut bytes);
        prop_assert_eq!(bytes.len(), HELLO_LEN);
        prop_assert_eq!(Hello::decode(&bytes), Ok(Some(hello)));
    }

    #[test]
    fn nodes_accept_each_other_exactly_when_they_agree(
        (ours, theirs) in hello().prop_flat_map(|ours| (Just(ours), hello_near(ours))),
        expected in proptest::option::of(1u64..4),
    ) {
        let agree = ours.cluster == theirs.cluster
            && ours.node != theirs.node
            && ours.threads == theirs.threads
            && ours.thread == theirs.thread
            && ours.shard_layout == theirs.shard_layout
            && ours.snapshot_format == theirs.snapshot_format;
        // Either both ends accept or both refuse, so that a connection is
        // never open at one end only.
        prop_assert_eq!(ours.accept(&theirs, None).is_ok(), agree);
        prop_assert_eq!(theirs.accept(&ours, None).is_ok(), agree);
        // The end that made the connection also knows whom it wanted.
        let wanted = expected.is_none_or(|node| node == theirs.node);
        prop_assert_eq!(ours.accept(&theirs, expected).is_ok(), agree && wanted);

        // What is refused over the wire is the hello that was sent.
        let mut bytes = Vec::new();
        theirs.encode(&mut bytes);
        let received = Hello::decode(&bytes).unwrap().unwrap();
        prop_assert_eq!(ours.accept(&received, expected), ours.accept(&theirs, expected));
    }

    #[test]
    fn a_stream_is_read_the_same_however_it_is_cut(
        events in events(),
        cuts in proptest::collection::vec(any::<bool>(), 1..40),
    ) {
        let (bytes, _) = stream(&events);
        let (got, error) = receive(pieces(&bytes, &cuts));
        prop_assert_eq!(error, None);
        prop_assert_eq!(got, events);
    }

    #[test]
    fn a_stream_cut_short_gives_its_complete_events(
        events in events(),
        cuts in proptest::collection::vec(any::<bool>(), 1..40),
        cut in any::<proptest::sample::Index>(),
    ) {
        let (bytes, ends) = stream(&events);
        let len = cut.index(bytes.len() + 1);
        let (got, error) = receive(pieces(&bytes[..len], &cuts));
        prop_assert_eq!(error, None);
        prop_assert_eq!(&got[..], &events[..complete_before(&ends, len)]);
    }

    #[test]
    fn a_flipped_bit_never_gives_an_event_that_was_not_sent(
        events in events(),
        cuts in proptest::collection::vec(any::<bool>(), 1..40),
        bit in any::<proptest::sample::Index>(),
    ) {
        let (mut bytes, ends) = stream(&events);
        let bit = bit.index(bytes.len() * 8);
        bytes[bit / 8] ^= 1 << (bit % 8);
        let hit = complete_before(&ends, bit / 8);

        let (got, error) = receive(pieces(&bytes, &cuts));
        // Everything before the damaged event, not that event, and nothing
        // behind it.
        prop_assert_eq!(&got[..], &events[..hit]);
        // The same in one piece.
        prop_assert_eq!(receive([&bytes[..]]), (got, error));
        // Damage is noticed, unless it made a frame longer than what
        // arrived.
        let start = hit.checked_sub(1).map_or(0, |last| ends[last]);
        if hit == 0 || bit / 8 >= start + LENGTH_LEN {
            prop_assert!(error.is_some());
        }
    }

    #[test]
    fn garbage_behind_a_stream_is_not_read_as_events(
        events in events(),
        garbage in proptest::collection::vec(any::<u8>(), 1..80),
        cuts in proptest::collection::vec(any::<bool>(), 1..40),
    ) {
        let (mut bytes, _) = stream(&events);
        bytes.extend_from_slice(&garbage);
        let (got, error) = receive(pieces(&bytes, &cuts));
        prop_assert_eq!(&got[..], &events[..]);
        prop_assert_eq!(receive([&bytes[..]]), (got, error));
    }

    #[test]
    fn arbitrary_bytes_are_read_without_panic_and_the_same_however_cut(
        greeted in any::<bool>(),
        bytes in proptest::collection::vec(any::<u8>(), 0..200),
        cuts in proptest::collection::vec(any::<bool>(), 1..40),
    ) {
        let mut all = Vec::new();
        if greeted {
            HELLO.encode(&mut all);
        }
        all.extend_from_slice(&bytes);
        let whole = receive([&all[..]]);
        prop_assert_eq!(receive(pieces(&all, &cuts)), whole);
        let _ = Hello::decode(&bytes);
        let _ = Frame::decode(&bytes);
    }

    #[test]
    fn arbitrary_frames_with_a_matching_checksum_are_read_without_panic(
        kind in any::<u8>(),
        group in any::<u32>(),
        payload in proptest::collection::vec(any::<u8>(), 0..80),
    ) {
        let bytes = raw_frame(kind, group, &payload);
        match Frame::decode(&bytes) {
            Ok(Some((frame, len))) => {
                prop_assert_eq!(frame.kind.code(), kind);
                prop_assert_eq!(frame.group, group);
                prop_assert_eq!(frame.payload, &payload[..]);
                prop_assert_eq!(len, bytes.len());
            }
            Err(FrameError::UnknownKind(unknown)) => {
                prop_assert_eq!(unknown, kind);
                prop_assert!(FrameKind::from_code(kind).is_none());
            }
            other => prop_assert!(false, "{:?}", other),
        }
    }

    #[test]
    fn a_frame_written_in_parts_is_the_frame_written_at_once(
        kind in proptest::sample::select(FrameKind::ALL.to_vec()),
        group in any::<u32>(),
        parts in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..20), 0..5),
    ) {
        let mut out = Vec::new();
        let writer = FrameWriter::begin(&mut out, kind, group);
        for part in &parts {
            out.extend_from_slice(part);
        }
        writer.finish(&mut out).unwrap();
        let mut expected = Vec::new();
        encode_frame(&mut expected, kind, group, &parts.concat()).unwrap();
        prop_assert_eq!(out, expected);
    }
}

#[test]
fn frames_that_hold_entries_are_told_from_those_that_do_not() {
    use raft::eraftpb::{Entry, MessageType};

    let message = |kind: MessageType, entries: usize| {
        let mut message = Message {
            to: 2,
            from: 1,
            term: 3,
            entries: vec![Entry::default(); entries],
            ..Default::default()
        };
        message.set_msg_type(kind);
        let mut payload = Vec::new();
        message.encode(&mut payload).unwrap();
        let mut frame = Vec::new();
        encode_frame(&mut frame, FrameKind::Message, 0, &payload).unwrap();
        frame
    };
    let heartbeat = message(MessageType::MsgHeartbeat, 0);
    let commit = message(MessageType::MsgAppend, 0);
    let entries = message(MessageType::MsgAppend, 2);
    // The payload of another kind of frame is not a message, whatever it
    // looks like.
    let mut piece = Vec::new();
    let payload = &entries[FRAME_HEADER_LEN..entries.len() - CHECKSUM_LEN];
    encode_frame(&mut piece, FrameKind::SnapshotChunk, 0, payload).unwrap();

    assert!(!holds_entries(&[]));
    assert!(!holds_entries(&[heartbeat.clone(), commit, piece].concat()));
    assert!(holds_entries(&entries));
    assert!(holds_entries(
        &[&heartbeat[..], &entries, &heartbeat].concat()
    ));
}
