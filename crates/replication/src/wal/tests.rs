//! Tests of the write-ahead log format against a model.
//!
//! A log is written from a list of actions, and next to it the test keeps
//! what the log should hold after each record. Reading the log back must
//! give the model after the last record; reading a log that was cut short
//! or damaged must give the model after the last record before the cut or
//! the damage, never anything else, and say where the records ended.

use proptest::prelude::*;

use super::*;

const IDENTITY: Identity = Identity {
    cluster: 0xc1,
    node: 2,
    shard: 3,
    shards: 8,
};

/// Term, kind and data of an entry.
type ModelEntry = (u64, u8, Vec<u8>);

/// What is written to a log, in terms that are valid whatever the log
/// holds at that point.
#[derive(Clone, Debug)]
enum Action {
    HardState(HardState),
    /// A snapshot `ahead` entries behind the last entry of the log.
    Snapshot {
        ahead: u8,
        term: u64,
    },
    /// A run that replaces the last `back` entries (as many as there are)
    /// and adds these. In a log that has never held an entry, `back` is
    /// how far behind index 1 the log starts.
    Append {
        back: u8,
        entries: Vec<ModelEntry>,
    },
}

/// What a log should hold.
#[derive(Clone, Debug, Default, PartialEq)]
struct Model {
    hard_state: Option<HardState>,
    snapshot: Option<SnapshotMark>,
    first: u64,
    entries: Vec<ModelEntry>,
    /// The index of the next entry while there are none.
    after_snapshot: Option<u64>,
}

impl Model {
    fn last(&self) -> Option<u64> {
        (!self.entries.is_empty()).then(|| self.first + self.entries.len() as u64 - 1)
    }

    /// Applies an action; returns the first index of the run to write for
    /// an `Append`, or the mark for a `Snapshot`.
    fn apply(&mut self, action: &Action) -> (Option<u64>, Option<SnapshotMark>) {
        match action {
            Action::HardState(state) => {
                self.hard_state = Some(*state);
                (None, None)
            }
            Action::Snapshot { ahead, term } => {
                let base = self
                    .last()
                    .or(self.after_snapshot.map(|next| next - 1))
                    .unwrap_or(0);
                let mark = SnapshotMark {
                    index: base + u64::from(*ahead),
                    term: *term,
                };
                self.entries.clear();
                self.after_snapshot = Some(mark.index + 1);
                self.snapshot = Some(mark);
                (None, Some(mark))
            }
            Action::Append { back, entries } => {
                let first = match self.last() {
                    Some(last) => {
                        let back = usize::from(*back).min(self.entries.len());
                        self.entries.truncate(self.entries.len() - back);
                        last + 1 - back as u64
                    }
                    None => {
                        let first = self.after_snapshot.unwrap_or(1 + u64::from(*back));
                        self.first = first;
                        first
                    }
                };
                self.entries.extend(entries.iter().cloned());
                (Some(first), None)
            }
        }
    }

    fn assert_matches(&self, state: &LogState) {
        assert_eq!(state.hard_state(), self.hard_state);
        assert_eq!(state.snapshot(), self.snapshot);
        assert_eq!(state.len(), self.entries.len());
        assert_eq!(state.is_empty(), self.entries.is_empty());
        assert_eq!(state.last_index(), self.last());
        assert_eq!(
            state.first_index(),
            (!self.entries.is_empty()).then_some(self.first)
        );
        let held: Vec<(u64, ModelEntry)> = state
            .entries()
            .map(|(index, entry)| (index, (entry.term, entry.kind, entry.data.clone())))
            .collect();
        let expected: Vec<(u64, ModelEntry)> =
            (self.first..).zip(self.entries.iter().cloned()).collect();
        assert_eq!(held, expected);
        if let Some(last) = self.last() {
            assert_eq!(
                state.entry(last).map(|entry| entry.term),
                Some(expected.last().unwrap().1.0)
            );
            assert_eq!(state.entry(last + 1), None);
            assert_eq!(state.entry(self.first.wrapping_sub(1)), None);
        }
    }
}

/// A log written from actions, with what it should hold after each record.
#[derive(Debug)]
struct Written {
    segments: Vec<Vec<u8>>,
    /// For each record, the segment it is in and where it ends there.
    ends: Vec<(usize, usize)>,
    /// `models[k]` is the log after `k` records.
    models: Vec<Model>,
}

impl Written {
    /// The records of segment 0 end at these offsets.
    fn ends_in_first(&self) -> Vec<usize> {
        self.ends
            .iter()
            .filter(|(segment, _)| *segment == 0)
            .map(|&(_, end)| end)
            .collect()
    }
}

fn header(sequence: u64, first_index: u64) -> SegmentHeader {
    SegmentHeader {
        identity: IDENTITY,
        sequence,
        first_index,
    }
}

/// Writes `actions` as records. A new segment is begun before record `i`
/// if `splits[i]` is set.
fn write_log(actions: &[Action], splits: &[bool]) -> Written {
    let mut model = Model::default();
    let mut written = Written {
        segments: vec![Vec::new()],
        ends: Vec::new(),
        models: vec![model.clone()],
    };
    let mut writer = RecordWriter::new(header(10, 1).encode(&mut written.segments[0]));
    for (i, action) in actions.iter().enumerate() {
        if i > 0 && splits.get(i).copied().unwrap_or(false) {
            let sequence = 10 + written.segments.len() as u64;
            let next = model.last().map_or(1, |last| last + 1);
            let mut segment = Vec::new();
            writer = RecordWriter::new(header(sequence, next).encode(&mut segment));
            written.segments.push(segment);
        }
        let out = written.segments.last_mut().unwrap();
        match (action, model.apply(action)) {
            (Action::HardState(state), _) => writer.hard_state(out, *state),
            (Action::Snapshot { .. }, (_, Some(mark))) => writer.snapshot(out, mark),
            (Action::Append { entries, .. }, (Some(first), _)) => {
                let run = entries.iter().map(|(term, kind, data)| EntryRef {
                    term: *term,
                    kind: *kind,
                    data,
                });
                assert_eq!(writer.entries(out, first, run) as usize, entries.len());
            }
            _ => unreachable!(),
        }
        let end = out.len();
        written.ends.push((written.segments.len() - 1, end));
        written.models.push(model.clone());
    }
    written
}

fn replay_all(written: &Written) -> (Replay, Vec<SegmentReport>) {
    let mut replay = Replay::new(IDENTITY);
    let reports = written
        .segments
        .iter()
        .map(|segment| replay.segment(segment).unwrap())
        .collect();
    (replay, reports)
}

/// A single-segment log cut to `len` bytes must read as the records that
/// are complete.
fn check_cut(written: &Written, len: usize) {
    let segment = &written.segments[0][..len];
    let mut replay = Replay::new(IDENTITY);
    if len < SEGMENT_HEADER_LEN {
        assert_eq!(
            replay.segment(segment),
            Err(ReplayError::Header(HeaderError::Truncated))
        );
        return;
    }
    let ends = written.ends_in_first();
    let complete = ends.iter().filter(|&&end| end <= len).count();
    let valid_len = if complete == 0 {
        SEGMENT_HEADER_LEN
    } else {
        ends[complete - 1]
    };
    let report = replay.segment(segment).unwrap();
    assert_eq!(report.records, complete as u64, "cut to {len} bytes");
    assert_eq!(report.valid_len, valid_len, "cut to {len} bytes");
    // A cut can leave nothing but zeroes of the record it goes through,
    // which reads as space never written.
    assert_eq!(report.stop == Stop::End, len == valid_len, "cut to {len}");
    written.models[complete].assert_matches(replay.state());
}

/// A single-segment log with one bit changed must read as the records
/// before the one the bit is in.
fn check_flip(written: &Written, bit: usize) {
    let mut segment = written.segments[0].clone();
    let byte = bit / 8;
    segment[byte] ^= 1 << (bit % 8);
    let mut replay = Replay::new(IDENTITY);
    if byte < SEGMENT_HEADER_LEN {
        let error = replay.segment(&segment).unwrap_err();
        assert!(
            matches!(error, ReplayError::Header(_)),
            "bit {bit}: {error:?}"
        );
        return;
    }
    let ends = written.ends_in_first();
    let before = ends.iter().filter(|&&end| end <= byte).count();
    let valid_len = if before == 0 {
        SEGMENT_HEADER_LEN
    } else {
        ends[before - 1]
    };
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.records, before as u64, "bit {bit}");
    assert_eq!(report.valid_len, valid_len, "bit {bit}");
    assert!(
        matches!(report.stop, Stop::Invalid(_)),
        "bit {bit}: {:?}",
        report.stop
    );
    written.models[before].assert_matches(replay.state());
}

fn entry(term: u64, data: &[u8]) -> ModelEntry {
    (term, 0, data.to_vec())
}

/// A log with every kind of record, runs that replace entries, and a
/// snapshot in the middle.
fn sample() -> Vec<Action> {
    vec![
        Action::HardState(HardState {
            term: 1,
            vote: 2,
            commit: 0,
        }),
        Action::Append {
            back: 0,
            entries: vec![entry(1, b"a"), entry(1, b"bb"), entry(1, b"")],
        },
        Action::Append {
            back: 2,
            entries: vec![entry(2, b"c"), (2, 1, b"conf".to_vec())],
        },
        Action::HardState(HardState {
            term: 2,
            vote: 0,
            commit: 3,
        }),
        Action::Snapshot { ahead: 5, term: 2 },
        Action::Append {
            back: 0,
            entries: vec![entry(3, b"after the snapshot")],
        },
        Action::Append {
            back: 0,
            entries: vec![entry(3, &[0; 300])],
        },
    ]
}

#[test]
fn a_log_reads_back_as_written() {
    let written = write_log(&sample(), &[]);
    let (replay, reports) = replay_all(&written);
    let report = reports[0];
    assert_eq!(report.header, header(10, 1));
    assert_eq!(report.records, 7);
    assert_eq!(report.valid_len, written.segments[0].len());
    assert_eq!(report.stop, Stop::End);

    let state = replay.into_state();
    written.models[7].assert_matches(&state);
    // Spelled out once, so that the model itself is checked.
    assert_eq!(
        state.hard_state(),
        Some(HardState {
            term: 2,
            vote: 0,
            commit: 3
        })
    );
    assert_eq!(state.snapshot(), Some(SnapshotMark { index: 8, term: 2 }));
    assert_eq!(state.first_index(), Some(9));
    assert_eq!(state.last_index(), Some(10));
    assert_eq!(state.entry(9).unwrap().data, b"after the snapshot");
    assert_eq!(state.entry(8), None);
}

#[test]
fn a_run_replaces_the_entries_from_its_first_index_on() {
    let written = write_log(&sample()[..3], &[]);
    let (replay, _) = replay_all(&written);
    let entries: Vec<_> = replay
        .state()
        .entries()
        .map(|(index, entry)| (index, entry.term, entry.kind, entry.data.as_slice()))
        .collect();
    assert_eq!(
        entries,
        [
            (1, 1, 0, &b"a"[..]),
            (2, 2, 0, &b"c"[..]),
            (3, 2, 1, &b"conf"[..]),
        ]
    );
}

/// The indexes and terms of the entries of a log.
fn held(state: &LogState) -> Vec<(u64, u64)> {
    state
        .entries()
        .map(|(index, entry)| (index, entry.term))
        .collect()
}

#[test]
fn a_snapshot_keeps_the_entries_behind_it_only_if_they_follow_it() {
    // Entries 1 to 5 with the terms 1, 1, 2, 2, 3, and then a snapshot.
    let with = |mark: SnapshotMark| {
        let mut segment = Vec::new();
        let mut writer = RecordWriter::new(header(0, 1).encode(&mut segment));
        let terms = [1, 1, 2, 2, 3];
        let run = terms.iter().map(|term| EntryRef {
            term: *term,
            kind: 0,
            data: b"e",
        });
        writer.entries(&mut segment, 1, run);
        writer.snapshot(&mut segment, mark);
        let mut replay = Replay::new(IDENTITY);
        replay.segment(&segment).unwrap();
        let state = replay.into_state();
        assert_eq!(state.snapshot(), Some(mark));
        (held(&state), segment, writer)
    };
    let at = |index, term| SnapshotMark { index, term };

    // The log holds the entry the snapshot ends at: what is behind it
    // stays.
    assert_eq!(with(at(3, 2)).0, [(4, 2), (5, 3)]);
    assert_eq!(with(at(5, 3)).0, []);
    // It holds another entry there, or none: nothing stays.
    assert_eq!(with(at(3, 1)).0, []);
    assert_eq!(with(at(5, 2)).0, []);
    assert_eq!(with(at(6, 3)).0, []);
    // The log begins right behind the snapshot: all of it stays.
    assert_eq!(with(at(0, 0)).0.len(), 5);

    // Either way the next run begins right behind what is held.
    for (mark, next) in [(at(3, 2), 6), (at(3, 1), 4), (at(8, 3), 9), (at(0, 0), 6)] {
        let (_, mut segment, mut writer) = with(mark);
        let entry = EntryRef {
            term: 4,
            kind: 0,
            data: b"n",
        };
        writer.entries(&mut segment, next, [entry]);
        let mut replay = Replay::new(IDENTITY);
        replay.segment(&segment).unwrap();
        assert_eq!(replay.state().last_index(), Some(next));
        assert_eq!(replay.state().first_index(), Some(mark.index + 1));
    }

    // A snapshot of a log that begins right behind it changes nothing.
    let mut segment = Vec::new();
    let mut writer = RecordWriter::new(header(0, 4).encode(&mut segment));
    let entry = EntryRef {
        term: 2,
        kind: 0,
        data: b"e",
    };
    writer.snapshot(&mut segment, at(3, 2));
    writer.entries(&mut segment, 4, [entry, entry]);
    writer.snapshot(&mut segment, at(3, 2));
    let mut replay = Replay::new(IDENTITY);
    replay.segment(&segment).unwrap();
    assert_eq!(held(replay.state()), [(4, 2), (5, 2)]);
}

#[test]
fn an_empty_segment_is_an_empty_log() {
    let mut segment = Vec::new();
    header(0, 1).encode(&mut segment);
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.records, 0);
    assert_eq!(report.valid_len, SEGMENT_HEADER_LEN);
    assert_eq!(report.stop, Stop::End);
    assert_eq!(replay.into_state(), LogState::new());
}

#[test]
fn a_run_without_entries_is_not_written() {
    let mut segment = Vec::new();
    let mut writer = RecordWriter::new(header(0, 1).encode(&mut segment));
    let chain = writer.chain();
    assert_eq!(writer.entries(&mut segment, 1, []), 0);
    assert_eq!(segment.len(), SEGMENT_HEADER_LEN);
    assert_eq!(writer.chain(), chain);
}

#[test]
fn a_log_cut_at_any_length_ends_with_its_last_complete_record() {
    let written = write_log(&sample(), &[]);
    for len in 0..=written.segments[0].len() {
        check_cut(&written, len);
    }
}

#[test]
fn a_flipped_bit_anywhere_ends_the_log_before_its_record() {
    let written = write_log(&sample(), &[]);
    for bit in 0..written.segments[0].len() * 8 {
        check_flip(&written, bit);
    }
}

#[test]
fn space_that_was_never_written_is_a_clean_end() {
    let written = write_log(&sample(), &[]);
    let len = written.segments[0].len();
    let mut segment = written.segments[0].clone();
    segment.resize(len + 4096, 0);
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.stop, Stop::Unwritten);
    assert_eq!(report.valid_len, len);
    written.models[7].assert_matches(replay.state());

    // A segment may follow it.
    let mut next = Vec::new();
    header(11, 11).encode(&mut next);
    assert_eq!(replay.segment(&next).unwrap().stop, Stop::End);

    // One byte in that space that is not zero is not clean any more.
    segment[len + 100] = 1;
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.stop, Stop::Invalid(Invalid::UnknownKind(0)));
    assert_eq!(report.valid_len, len);
}

#[test]
fn the_reasons_a_log_ends() {
    let mut segment = Vec::new();
    let mut writer = RecordWriter::new(header(0, 1).encode(&mut segment));
    writer.hard_state(&mut segment, HardState::default());
    let len = segment.len();
    let stop = |segment: &[u8]| {
        let report = Replay::new(IDENTITY).segment(segment).unwrap();
        assert_eq!(report.valid_len, len);
        report.stop
    };

    writer.snapshot(&mut segment, SnapshotMark { index: 1, term: 1 });
    assert_eq!(stop(&segment[..len + 7]), Stop::Invalid(Invalid::HeaderCut));
    assert_eq!(
        stop(&segment[..len + RECORD_HEADER_LEN + 3]),
        Stop::Invalid(Invalid::PayloadCut)
    );

    let mut kind = segment.clone();
    kind[len + 4] = 4;
    assert_eq!(stop(&kind), Stop::Invalid(Invalid::UnknownKind(4)));

    let mut reserved = segment.clone();
    reserved[len + 6] = 1;
    assert_eq!(stop(&reserved), Stop::Invalid(Invalid::Reserved));

    let mut payload = segment.clone();
    *payload.last_mut().unwrap() ^= 1;
    assert_eq!(stop(&payload), Stop::Invalid(Invalid::Checksum));

    // A valid record of another kind: the kind is part of what is summed.
    let mut other_kind = segment.clone();
    other_kind[len + 4] = RecordKind::HardState.code();
    assert_eq!(stop(&other_kind), Stop::Invalid(Invalid::Checksum));
}

#[test]
fn records_are_valid_only_behind_their_predecessor() {
    let written = write_log(&sample(), &[]);
    let segment = &written.segments[0];
    let ends = written.ends_in_first();

    // The second record left out.
    let mut skipped = segment[..ends[0]].to_vec();
    skipped.extend_from_slice(&segment[ends[1]..]);
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&skipped).unwrap();
    assert_eq!(report.records, 1);
    assert_eq!(report.stop, Stop::Invalid(Invalid::Checksum));

    // The second record twice.
    let mut repeated = segment[..ends[1]].to_vec();
    repeated.extend_from_slice(&segment[ends[0]..]);
    let report = Replay::new(IDENTITY).segment(&repeated).unwrap();
    assert_eq!(report.records, 2);
    assert_eq!(report.stop, Stop::Invalid(Invalid::Checksum));

    // The same records behind the header of another segment.
    let mut moved = Vec::new();
    header(11, 1).encode(&mut moved);
    moved.extend_from_slice(&segment[SEGMENT_HEADER_LEN..]);
    let report = Replay::new(IDENTITY).segment(&moved).unwrap();
    assert_eq!(report.records, 0);
    assert_eq!(report.stop, Stop::Invalid(Invalid::Checksum));
}

#[test]
fn what_an_earlier_log_left_in_the_file_is_not_read() {
    // A long log, then a shorter one written over its beginning: the same
    // disk blocks used again without being cleared.
    let old = write_log(&sample(), &[]);
    let actions = [
        Action::HardState(HardState {
            term: 9,
            vote: 1,
            commit: 0,
        }),
        Action::Append {
            back: 0,
            entries: vec![entry(9, b"new")],
        },
    ];
    let mut new = write_log(&actions, &[]);
    // Another segment number, as a new segment would have.
    let mut segment = Vec::new();
    let mut writer = RecordWriter::new(header(99, 1).encode(&mut segment));
    writer.hard_state(&mut segment, new.models[1].hard_state.unwrap());
    writer.entries(
        &mut segment,
        1,
        [EntryRef {
            term: 9,
            kind: 0,
            data: b"new",
        }],
    );
    let len = segment.len();
    assert!(len < old.segments[0].len());
    segment.extend_from_slice(&old.segments[0][len..]);
    new.segments[0] = segment;

    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&new.segments[0]).unwrap();
    assert_eq!(report.records, 2);
    assert_eq!(report.valid_len, len);
    assert!(matches!(report.stop, Stop::Invalid(_)));
    new.models[2].assert_matches(replay.state());
}

#[test]
fn writing_goes_on_behind_the_last_valid_record() {
    let actions = sample();
    let written = write_log(&actions[..4], &[]);
    // A crash in the middle of the fourth record.
    let ends = written.ends_in_first();
    let mut segment = written.segments[0][..ends[3] - 5].to_vec();
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.records, 3);
    assert_eq!(report.stop, Stop::Invalid(Invalid::PayloadCut));

    // Recovery cuts the segment there and goes on writing.
    segment.truncate(report.valid_len);
    let mut writer = RecordWriter::new(report.chain);
    let state = HardState {
        term: 4,
        vote: 4,
        commit: 2,
    };
    writer.hard_state(&mut segment, state);
    writer.entries(
        &mut segment,
        4,
        [EntryRef {
            term: 4,
            kind: 0,
            data: b"d",
        }],
    );

    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(&segment).unwrap();
    assert_eq!(report.records, 5);
    assert_eq!(report.stop, Stop::End);
    let state_read = replay.into_state();
    assert_eq!(state_read.hard_state(), Some(state));
    assert_eq!(state_read.last_index(), Some(4));
    assert_eq!(state_read.entry(4).unwrap().data, b"d");
    assert_eq!(state_read.entry(3).unwrap().data, b"conf");
}

#[test]
fn headers_that_are_not_headers() {
    let mut segment = Vec::new();
    let checksum = header(5, 77).encode(&mut segment);
    assert_eq!(segment.len(), SEGMENT_HEADER_LEN);
    assert_eq!(
        SegmentHeader::decode(&segment),
        Ok((header(5, 77), checksum))
    );
    // Bytes behind the header do not matter to it.
    segment.push(1);
    assert_eq!(
        SegmentHeader::decode(&segment),
        Ok((header(5, 77), checksum))
    );

    assert_eq!(
        SegmentHeader::decode(&segment[..SEGMENT_HEADER_LEN - 1]),
        Err(HeaderError::Truncated)
    );
    assert_eq!(SegmentHeader::decode(&[]), Err(HeaderError::Truncated));

    let mut magic = segment.clone();
    magic[0] = b'X';
    assert_eq!(SegmentHeader::decode(&magic), Err(HeaderError::BadMagic));

    let mut damaged = segment.clone();
    damaged[40] ^= 1;
    assert_eq!(
        SegmentHeader::decode(&damaged),
        Err(HeaderError::BadChecksum)
    );

    // Another version and a reserved field in use, each with a checksum
    // that matches: not damage, but not readable either.
    let resum = |bytes: &mut Vec<u8>| {
        let checksum = xxh3_64(&bytes[..56]);
        bytes[56..64].copy_from_slice(&checksum.to_le_bytes());
    };
    let mut version = segment.clone();
    version[8] = 2;
    resum(&mut version);
    assert_eq!(
        SegmentHeader::decode(&version),
        Err(HeaderError::UnknownVersion(2))
    );
    let mut reserved = segment.clone();
    reserved[20] = 1;
    resum(&mut reserved);
    assert_eq!(SegmentHeader::decode(&reserved), Err(HeaderError::Reserved));
}

#[test]
fn segments_must_belong_to_the_log_and_follow_each_other() {
    let written = write_log(&sample(), &[false, false, true, false, true, false, false]);
    assert_eq!(written.segments.len(), 3);
    let (replay, reports) = replay_all(&written);
    assert!(reports.iter().all(|report| report.stop == Stop::End));
    assert_eq!(reports.iter().map(|report| report.records).sum::<u64>(), 7);
    written.models[7].assert_matches(replay.state());

    // A segment left out.
    let mut replay = Replay::new(IDENTITY);
    replay.segment(&written.segments[0]).unwrap();
    assert_eq!(
        replay.segment(&written.segments[2]),
        Err(ReplayError::Sequence {
            expected: 11,
            found: 12
        })
    );

    // The same segment twice.
    let mut replay = Replay::new(IDENTITY);
    replay.segment(&written.segments[0]).unwrap();
    assert_eq!(
        replay.segment(&written.segments[0]),
        Err(ReplayError::Sequence {
            expected: 11,
            found: 10
        })
    );

    // The log of another shard, of another node, of another cluster, and
    // of a node with another number of shards.
    for other in [
        Identity {
            shard: 4,
            ..IDENTITY
        },
        Identity {
            node: 3,
            ..IDENTITY
        },
        Identity {
            cluster: 0xc2,
            ..IDENTITY
        },
        Identity {
            shards: 16,
            ..IDENTITY
        },
    ] {
        assert_eq!(
            Replay::new(other).segment(&written.segments[0]),
            Err(ReplayError::Identity {
                expected: other,
                found: IDENTITY
            })
        );
    }

    // Not a segment at all.
    assert_eq!(
        Replay::new(IDENTITY).segment(b"not a log segment"),
        Err(ReplayError::Header(HeaderError::Truncated))
    );
}

#[test]
fn an_invalid_tail_is_accepted_in_the_last_segment_only() {
    let written = write_log(&sample(), &[false, false, false, true]);
    assert_eq!(written.segments.len(), 2);
    let cut = &written.segments[0][..written.segments[0].len() - 1];

    // As the last segment: the log ends before the record that was cut.
    let mut replay = Replay::new(IDENTITY);
    let report = replay.segment(cut).unwrap();
    assert!(matches!(report.stop, Stop::Invalid(_)));
    written.models[2].assert_matches(replay.state());

    // With a segment behind it: records are missing in the middle.
    assert_eq!(
        replay.segment(&written.segments[1]),
        Err(ReplayError::DamagedBefore)
    );
}

/// Appends a record with any payload, valid or not.
fn raw_record(writer: &mut RecordWriter, out: &mut Vec<u8>, kind: RecordKind, payload: &[u8]) {
    let at = begin(out, kind);
    out.extend_from_slice(payload);
    writer.seal(out, at);
}

/// The payload of a run of `count` entries without data.
fn run_payload(first: u64, count: u32) -> Vec<u8> {
    let mut payload = first.to_le_bytes().to_vec();
    payload.extend_from_slice(&count.to_le_bytes());
    for _ in 0..count {
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.push(0);
        payload.extend_from_slice(&0u32.to_le_bytes());
    }
    payload
}

/// Reads a segment of well-formed records followed by one record with
/// `payload`; returns the error.
fn malformed(before: &[Action], kind: RecordKind, payload: &[u8]) -> Malformed {
    let mut written = write_log(before, &[]);
    let chain = replay_all(&written).1[0].chain;
    let offset = written.segments[0].len();
    raw_record(
        &mut RecordWriter::new(chain),
        &mut written.segments[0],
        kind,
        payload,
    );
    let mut replay = Replay::new(IDENTITY);
    match replay.segment(&written.segments[0]) {
        Err(ReplayError::Malformed {
            offset: at,
            problem,
        }) => {
            assert_eq!(at, offset);
            // The log is as it was before the record.
            written.models[before.len()].assert_matches(replay.state());
            problem
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn records_that_make_no_sense_are_errors_not_the_end_of_the_log() {
    let three = [Action::Append {
        back: 4,
        entries: vec![entry(1, b"a"), entry(1, b"b"), entry(1, b"c")],
    }];
    // Entries 5, 6 and 7.
    assert_eq!(write_log(&three, &[]).models[1].first, 5);

    assert_eq!(
        malformed(&[], RecordKind::HardState, &[0; 23]),
        Malformed::Length
    );
    assert_eq!(
        malformed(&[], RecordKind::HardState, &[0; 25]),
        Malformed::Length
    );
    assert_eq!(
        malformed(&[], RecordKind::Snapshot, &[0; 8]),
        Malformed::Length
    );
    assert_eq!(
        malformed(&[], RecordKind::Snapshot, &[0xff; 16]),
        Malformed::Index
    );

    assert_eq!(
        malformed(&[], RecordKind::Entries, &[]),
        Malformed::RunTruncated
    );
    assert_eq!(
        malformed(&[], RecordKind::Entries, &run_payload(1, 0)),
        Malformed::RunEmpty
    );
    assert_eq!(
        malformed(&[], RecordKind::Entries, &run_payload(0, 1)),
        Malformed::Index
    );
    assert_eq!(
        malformed(&[], RecordKind::Entries, &run_payload(u64::MAX, 2)),
        Malformed::Index
    );
    let mut cut = run_payload(1, 2);
    cut.pop();
    assert_eq!(
        malformed(&[], RecordKind::Entries, &cut),
        Malformed::RunTruncated
    );
    let mut long = run_payload(1, 2);
    long.push(0);
    assert_eq!(
        malformed(&[], RecordKind::Entries, &long),
        Malformed::RunTrailingBytes
    );
    // More entries claimed than any payload could hold.
    let mut many = run_payload(1, 1);
    many[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        malformed(&[], RecordKind::Entries, &many),
        Malformed::RunTruncated
    );

    // A run must continue the log or replace a part of it.
    assert_eq!(
        malformed(&three, RecordKind::Entries, &run_payload(9, 1)),
        Malformed::Gap {
            expected: 8,
            found: 9
        }
    );
    assert_eq!(
        malformed(&three, RecordKind::Entries, &run_payload(4, 1)),
        Malformed::BeforeFirst { first: 5, found: 4 }
    );
    // And begin right behind a snapshot.
    let snapshot = [three[0].clone(), Action::Snapshot { ahead: 2, term: 1 }];
    assert_eq!(
        malformed(&snapshot, RecordKind::Entries, &run_payload(11, 1)),
        Malformed::Gap {
            expected: 10,
            found: 11
        }
    );
    assert_eq!(
        malformed(&snapshot, RecordKind::Entries, &run_payload(9, 1)),
        Malformed::BeforeFirst {
            first: 10,
            found: 9
        }
    );
}

#[test]
fn a_run_may_reach_the_largest_index() {
    let mut segment = Vec::new();
    let mut writer = RecordWriter::new(header(0, 1).encode(&mut segment));
    let entry = EntryRef {
        term: 1,
        kind: 0,
        data: b"",
    };
    writer.entries(&mut segment, u64::MAX - 1, [entry, entry]);
    // Replacing the last one is still possible; adding one more is not.
    writer.entries(&mut segment, u64::MAX, [entry]);
    let mut replay = Replay::new(IDENTITY);
    assert_eq!(replay.segment(&segment).unwrap().records, 2);
    assert_eq!(replay.state().first_index(), Some(u64::MAX - 1));
    assert_eq!(replay.state().last_index(), Some(u64::MAX));
    assert_eq!(replay.state().len(), 2);
}

#[test]
#[should_panic(expected = "start at 1")]
fn a_run_cannot_start_at_index_zero() {
    let mut segment = Vec::new();
    RecordWriter::new(0).entries(
        &mut segment,
        0,
        [EntryRef {
            term: 1,
            kind: 0,
            data: b"",
        }],
    );
}

#[test]
fn errors_say_what_is_wrong() {
    let text = ReplayError::Sequence {
        expected: 4,
        found: 6,
    }
    .to_string();
    assert_eq!(
        text,
        "log segment 6 follows segment 3: segment 4 is missing or the segments are out of order"
    );
    let text = ReplayError::Malformed {
        offset: 64,
        problem: Malformed::Gap {
            expected: 8,
            found: 9,
        },
    }
    .to_string();
    assert_eq!(
        text,
        "the record at offset 64 of the log segment has entries are missing: a run starts at \
         index 9, the log ends before 8"
    );
    assert_eq!(
        ReplayError::Header(HeaderError::UnknownVersion(2)).to_string(),
        "the log segment has format version 2, this server reads version 1"
    );
    assert_eq!(
        Invalid::Checksum.to_string(),
        "the checksum of a record does not match"
    );
}

fn model_entry() -> impl Strategy<Value = ModelEntry> {
    (
        1u64..6,
        0u8..3,
        proptest::collection::vec(any::<u8>(), 0..24),
    )
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        4 => (0u8..4, proptest::collection::vec(model_entry(), 1..4))
            .prop_map(|(back, entries)| Action::Append { back, entries }),
        1 => (any::<u64>(), any::<u64>(), any::<u64>())
            .prop_map(|(term, vote, commit)| Action::HardState(HardState { term, vote, commit })),
        1 => (0u8..3, 1u64..6).prop_map(|(ahead, term)| Action::Snapshot { ahead, term }),
    ]
}

fn actions() -> impl Strategy<Value = Vec<Action>> {
    proptest::collection::vec(action(), 1..12)
}

proptest! {
    #[test]
    fn any_log_reads_back_as_written(
        actions in actions(),
        splits in proptest::collection::vec(any::<bool>(), 12),
        padding in 0usize..64,
    ) {
        let mut written = write_log(&actions, &splits);
        // Space reserved and not used, at the end of every segment.
        for segment in &mut written.segments {
            segment.resize(segment.len() + padding, 0);
        }
        let (replay, reports) = replay_all(&written);
        let clean = if padding == 0 { Stop::End } else { Stop::Unwritten };
        for report in &reports {
            prop_assert_eq!(report.stop, clean);
        }
        prop_assert_eq!(
            reports.iter().map(|report| report.records).sum::<u64>(),
            actions.len() as u64
        );
        written.models[actions.len()].assert_matches(replay.state());
    }

    /// A crash while the log is being written: the file ends anywhere.
    #[test]
    fn a_torn_tail_ends_the_log_at_the_last_complete_record(
        actions in actions(),
        cut in any::<proptest::sample::Index>(),
    ) {
        let written = write_log(&actions, &[]);
        let len = cut.index(written.segments[0].len() + 1);
        check_cut(&written, len);
    }

    /// A crash while the log is being written, in a file that already had
    /// something else in it: the complete records are followed by whatever.
    #[test]
    fn garbage_behind_the_records_is_not_read(
        actions in actions(),
        keep in any::<proptest::sample::Index>(),
        garbage in proptest::collection::vec(any::<u8>(), 1..80),
    ) {
        let written = write_log(&actions, &[]);
        let keep = keep.index(actions.len() + 1);
        let len = if keep == 0 { SEGMENT_HEADER_LEN } else { written.ends[keep - 1].1 };
        let mut segment = written.segments[0][..len].to_vec();
        segment.extend_from_slice(&garbage);

        let mut replay = Replay::new(IDENTITY);
        let report = replay.segment(&segment).unwrap();
        prop_assert_eq!(report.records, keep as u64);
        prop_assert_eq!(report.valid_len, len);
        prop_assert_ne!(report.stop, Stop::End);
        written.models[keep].assert_matches(replay.state());
    }

    #[test]
    fn a_flipped_bit_ends_the_log_before_the_record_it_is_in(
        actions in actions(),
        bit in any::<proptest::sample::Index>(),
    ) {
        let written = write_log(&actions, &[]);
        check_flip(&written, bit.index(written.segments[0].len() * 8));
    }

    /// A flipped bit in any segment of a log of several: the log is either
    /// refused or ends before the record the bit is in, and it ends there
    /// only if the bit is in the last segment.
    #[test]
    fn a_flipped_bit_in_a_log_of_several_segments_is_noticed(
        actions in actions(),
        splits in proptest::collection::vec(any::<bool>(), 12),
        which in any::<proptest::sample::Index>(),
        bit in any::<proptest::sample::Index>(),
    ) {
        let mut written = write_log(&actions, &splits);
        let which = which.index(written.segments.len());
        let bit = bit.index(written.segments[which].len() * 8);
        written.segments[which][bit / 8] ^= 1 << (bit % 8);

        let mut replay = Replay::new(IDENTITY);
        let mut failed = None;
        let mut records = 0;
        for (number, segment) in written.segments.iter().enumerate() {
            match replay.segment(segment) {
                Ok(report) => {
                    records += report.records as usize;
                    if number == which {
                        prop_assert!(matches!(report.stop, Stop::Invalid(_)));
                    } else {
                        prop_assert_eq!(report.stop, Stop::End);
                    }
                }
                Err(error) => {
                    failed = Some((number, error));
                    break;
                }
            }
        }
        // The records before the damaged one, and nothing after them.
        let before = written
            .ends
            .iter()
            .filter(|&&(segment, end)| segment < which || (segment == which && end <= bit / 8))
            .count();
        match failed {
            // The header of the damaged segment.
            Some((number, ReplayError::Header(_))) => {
                prop_assert_eq!(number, which);
                prop_assert!(bit / 8 < SEGMENT_HEADER_LEN);
            }
            // The segment behind the damaged one.
            Some((number, ReplayError::DamagedBefore)) => {
                prop_assert_eq!(number, which + 1);
                prop_assert_eq!(records, before);
            }
            Some((_, error)) => prop_assert!(false, "{:?}", error),
            None => {
                prop_assert_eq!(which, written.segments.len() - 1);
                prop_assert_eq!(records, before);
                written.models[before].assert_matches(replay.state());
            }
        }
    }

    /// Whatever follows a valid header, reading it neither panics nor
    /// reports more than is there.
    #[test]
    fn arbitrary_bytes_are_read_without_panic(
        bytes in proptest::collection::vec(any::<u8>(), 0..200),
        kind in 0u8..5,
        len in 0u32..64,
    ) {
        let mut segment = Vec::new();
        header(10, 1).encode(&mut segment);
        // Steer some of the cases past the first checks.
        let mut bytes = bytes;
        if bytes.len() >= RECORD_HEADER_LEN {
            bytes[..4].copy_from_slice(&len.to_le_bytes());
            bytes[4] = kind;
            bytes[5..8].fill(0);
        }
        segment.extend_from_slice(&bytes);
        let mut replay = Replay::new(IDENTITY);
        if let Ok(report) = replay.segment(&segment) {
            prop_assert!(report.valid_len <= segment.len());
            prop_assert_eq!(report.records, 0);
            prop_assert_eq!(report.valid_len, SEGMENT_HEADER_LEN);
        }
    }

    /// The payload of a record can be anything: decoding it never panics,
    /// and a run that decodes holds what it says.
    #[test]
    fn arbitrary_payloads_are_decoded_without_panic(
        payload in proptest::collection::vec(any::<u8>(), 0..80),
        kind in prop_oneof![
            Just(RecordKind::Entries),
            Just(RecordKind::HardState),
            Just(RecordKind::Snapshot)
        ],
        count in 0u32..4,
    ) {
        let mut payload = payload;
        if kind == RecordKind::Entries && payload.len() >= RUN_HEADER_LEN {
            payload[8..12].copy_from_slice(&count.to_le_bytes());
        }
        if let Ok(Record::Entries(run)) = Record::decode(kind, &payload) {
            prop_assert_eq!(run.entries().len(), run.len());
            prop_assert!(!run.is_empty());
            let data: usize = run.entries().map(|entry| entry.data.len()).sum();
            prop_assert_eq!(
                RUN_HEADER_LEN + run.len() * RUN_ENTRY_HEADER_LEN + data,
                payload.len()
            );
            prop_assert_eq!(run.last_index() - run.first_index(), run.len() as u64 - 1);
            // Applying it to an empty log takes it as it is.
            let mut state = LogState::new();
            state.apply(Record::Entries(run)).unwrap();
            prop_assert_eq!(state.first_index(), Some(run.first_index()));
            prop_assert_eq!(state.last_index(), Some(run.last_index()));
        }
    }
}
