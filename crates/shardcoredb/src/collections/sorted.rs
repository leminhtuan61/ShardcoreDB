//! The commands on sorted sets: `ZADD`, `ZINCRBY`, `ZREM`, `ZSCORE`,
//! `ZRANK`, `ZCARD` and `ZRANGE` by rank and by score.
//!
//! Options may be combined as in Redis, and what is wrong with a request is
//! reported in the same order. Where they differ:
//!
//! * A score is a decimal number or an infinity, not a hexadecimal number.
//! * `ZRANGE ... BYLEX` is an error.

use std::cell::Cell;
use std::io::{Cursor, Write};

use shardcoredb_resp::{Request, encode};
use shardcoredb_storage::{ScoreBound, SortedAddRule};

use super::{CollectionCommand, WRONG_TYPE, bulk, collection_error, range_of, with_slice, within};
use crate::command::{Engine, NOT_AN_INTEGER, parse_i64};
use crate::dispatch::ServerStore;

const NOT_A_FLOAT: &str = "ERR value is not a valid float";
const SYNTAX: &str = "ERR syntax error";

/// Reads a score.
fn parse_score(text: &[u8]) -> Option<f64> {
    let score: f64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    // What is too large or too small for a score is an error, unlike an
    // infinity or a zero that is written as one.
    let digits = || text.iter().take_while(|byte| !matches!(byte, b'e' | b'E'));
    let exact = if score.is_infinite() {
        text.iter().any(|byte| matches!(byte, b'i' | b'I'))
    } else {
        score != 0.0 || digits().all(|byte| !(b'1'..=b'9').contains(byte))
    };
    // There is one zero only.
    (exact && !score.is_nan()).then_some(score + 0.0)
}

/// Reads an end of a range of scores: a score, behind a `(` if it does not
/// belong to the range itself. Returns whether it does, too.
fn parse_end(text: &[u8]) -> Option<(f64, bool)> {
    let (text, included) = match text.strip_prefix(b"(") {
        Some(rest) => (rest, false),
        None => (text, true),
    };
    if text.is_empty() {
        return Some((0.0, included));
    }
    let text = std::str::from_utf8(text.trim_ascii_start()).ok()?;
    let score: f64 = text.parse().ok()?;
    (!score.is_nan()).then_some((score, included))
}

/// A score as text.
struct ScoreText {
    bytes: [u8; 40],
    len: usize,
}

impl ScoreText {
    /// The shortest digits that are read as the same number again. Integers
    /// are written in full up to 2^62. What is longer than the digits by
    /// more than six zeros has an exponent.
    fn new(score: f64) -> Self {
        let mut out = Cursor::new([0; 40]);
        Self::write(&mut out, score).expect("there is room for the longest");
        let len = out.position() as usize;
        let bytes = out.into_inner();
        Self { bytes, len }
    }

    fn write(out: &mut Cursor<[u8; 40]>, score: f64) -> std::io::Result<()> {
        if score.is_infinite() {
            return write!(out, "{}inf", if score < 0.0 { "-" } else { "" });
        }
        if score.fract() == 0.0 && score.abs() <= (1u64 << 62) as f64 {
            return write!(out, "{}", score as i64);
        }
        // One digit, a point, the others, and the exponent.
        let mut exact = Cursor::new([0; 40]);
        write!(exact, "{:e}", score.abs())?;
        let len = exact.position() as usize;
        let text = &exact.get_ref()[..len];
        let at = (text.iter().position(|&byte| byte == b'e')).expect("there is an exponent");
        let exponent = std::str::from_utf8(&text[at + 1..]).expect("ASCII");
        let exponent: i32 = exponent.parse().expect("a number");
        let mut digits = [0; 20];
        let mut count = 0;
        for &byte in text[..at].iter().filter(|&&byte| byte != b'.') {
            digits[count] = byte;
            count += 1;
        }
        let digits = &digits[..count];

        if score < 0.0 {
            out.write_all(b"-")?;
        }
        // The number is the digits times ten to the power of this.
        let shift = exponent - (count as i32 - 1);
        if shift >= 0 && exponent < count as i32 + 7 {
            out.write_all(digits)?;
            write!(out, "{:0<1$}", "", shift as usize)
        } else if shift < 0 && (shift > -7 || exponent.abs() < 4) {
            if exponent < 0 {
                write!(out, "0.{:0<1$}", "", (-exponent - 1) as usize)?;
                out.write_all(digits)
            } else {
                let (whole, rest) = digits.split_at(exponent as usize + 1);
                out.write_all(whole)?;
                out.write_all(b".")?;
                out.write_all(rest)
            }
        } else {
            let (first, rest) = digits.split_at(1);
            out.write_all(first)?;
            if !rest.is_empty() {
                out.write_all(b".")?;
                out.write_all(rest)?;
            }
            write!(out, "e{exponent:+}")
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// Appends a score as a bulk string.
fn score_reply(out: &mut Vec<u8>, score: f64) {
    encode::bulk_string(out, ScoreText::new(score).bytes());
}

/// What a `ZADD` or `ZINCRBY` says besides the scores and members.
struct Add {
    rule: SortedAddRule,
    /// The reply counts the members whose score has changed, too.
    counts_changes: bool,
    /// The score is added to the one the member has.
    increments: bool,
    /// Which argument is the first score.
    first: usize,
}

impl Add {
    fn parse(command: CollectionCommand, request: Request<'_, '_>) -> Result<Self, &'static str> {
        let mut add = Self {
            rule: SortedAddRule::default(),
            counts_changes: false,
            increments: command == CollectionCommand::Zincrby,
            first: 2,
        };
        while let Some(option) = request.get(add.first) {
            let is = |name: &str| option.eq_ignore_ascii_case(name.as_bytes());
            if is("NX") {
                add.rule.only_new = true;
            } else if is("XX") {
                add.rule.only_old = true;
            } else if is("GT") {
                add.rule.only_greater = true;
            } else if is("LT") {
                add.rule.only_less = true;
            } else if is("CH") {
                add.counts_changes = true;
            } else if is("INCR") {
                add.increments = true;
            } else {
                break;
            }
            add.first += 1;
        }
        let rest = request.len() - add.first;
        if rest == 0 || !rest.is_multiple_of(2) {
            return Err(SYNTAX);
        }
        let rule = add.rule;
        if rule.only_new && rule.only_old {
            return Err("ERR XX and NX options at the same time are not compatible");
        }
        if u8::from(rule.only_new) + u8::from(rule.only_greater) + u8::from(rule.only_less) > 1 {
            return Err("ERR GT, LT, and/or NX options at the same time are not compatible");
        }
        if add.increments && rest > 2 {
            return Err("ERR INCR option supports a single increment-element pair");
        }
        Ok(add)
    }
}

/// The members with their scores from argument `first` on, `None` for a score
/// that is not a number.
fn members_from<'a>(
    first: usize,
    request: Request<'_, 'a>,
) -> impl ExactSizeIterator<Item = (&'a [u8], Option<f64>)> {
    let arg = move |index| request.get(index).unwrap_or_default();
    (first..request.len())
        .step_by(2)
        .map(move |at| (arg(at + 1), parse_score(arg(at))))
}

impl CollectionCommand {
    /// The members the command adds to a sorted set, if it is one that adds
    /// any, each with its score if that is known before it runs.
    pub(crate) fn scored<'a>(
        self,
        request: Request<'_, 'a>,
    ) -> impl ExactSizeIterator<Item = (&'a [u8], Option<f64>)> {
        let adds = matches!(self, Self::Zadd | Self::Zincrby);
        // One that is malformed adds nothing.
        let add = adds.then(|| Add::parse(self, request).ok()).flatten();
        let (first, increments) = match add {
            Some(add) => (add.first, add.increments),
            None => (request.len(), false),
        };
        members_from(first, request)
            .map(move |(member, score)| (member, score.filter(|_| !increments)))
    }
}

/// What a `ZRANGE` says besides the ends of the range.
#[derive(Default)]
struct RangeOptions {
    by_score: bool,
    reversed: bool,
    with_scores: bool,
    /// How many to leave out, and how many to return, all if it is negative.
    limit: Option<(i64, i64)>,
}

impl RangeOptions {
    fn parse(request: Request<'_, '_>) -> Result<Self, &'static str> {
        let mut options = Self::default();
        let mut by_lex = false;
        let mut at = 4;
        while let Some(option) = request.get(at) {
            let is = |name: &str| option.eq_ignore_ascii_case(name.as_bytes());
            if is("WITHSCORES") {
                options.with_scores = true;
            } else if is("REV") {
                options.reversed = true;
            } else if is("BYSCORE") && !by_lex {
                options.by_score = true;
            } else if is("BYLEX") && !options.by_score {
                by_lex = true;
            } else if is("LIMIT")
                && let (Some(offset), Some(count)) = (request.get(at + 1), request.get(at + 2))
            {
                let (Some(offset), Some(count)) = (parse_i64(offset), parse_i64(count)) else {
                    return Err(NOT_AN_INTEGER);
                };
                options.limit = Some((offset, count));
                at += 2;
            } else {
                return Err(SYNTAX);
            }
            at += 1;
        }
        // A limit of -1 is none.
        let limited = options.limit.is_some_and(|(_, count)| count != -1);
        if limited && !options.by_score && !by_lex {
            return Err(
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or \
                 BYLEX",
            );
        }
        if by_lex && options.with_scores {
            return Err("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
        }
        if by_lex {
            return Err("ERR ranges by member (BYLEX) are not supported");
        }
        Ok(options)
    }
}

impl<S: ServerStore> Engine<S> {
    /// `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]`
    /// and `ZINCRBY key increment member`.
    pub(super) fn zadd(
        &mut self,
        command: CollectionCommand,
        request: Request<'_, '_>,
        out: &mut Vec<u8>,
    ) {
        let key = request.get(1).unwrap_or_default();
        let add = match Add::parse(command, request) {
            Ok(add) => add,
            Err(error) => return encode::error(out, error),
        };
        if add.increments {
            return match members_from(add.first, request).next() {
                Some((member, Some(by))) => self.zincrby(key, member, by, add.rule, out),
                _ => encode::error(out, NOT_A_FLOAT),
            };
        }
        let sound = Cell::new(true);
        let members = members_from(add.first, request).map(|(member, score)| {
            sound.set(sound.get() && score.is_some());
            (member, score.unwrap_or_default())
        });
        let (store, now_ms) = (&mut self.store, self.now_ms);
        let answer = with_slice(members, Default::default(), |members| {
            (sound.get()).then(|| store.sorted_add(key, members, add.rule, now_ms))
        });
        match answer {
            None => encode::error(out, NOT_A_FLOAT),
            Some(Err(error)) => collection_error(out, error),
            Some(Ok(done)) if add.counts_changes => {
                encode::integer(out, (done.added + done.changed) as i64);
            }
            Some(Ok(done)) => encode::integer(out, done.added as i64),
        }
    }

    /// Adds `by` to the score of a member, which counts as 0 if it is
    /// missing, unless the rule is against it.
    fn zincrby(
        &mut self,
        key: &[u8],
        member: &[u8],
        by: f64,
        rule: SortedAddRule,
        out: &mut Vec<u8>,
    ) {
        let Ok(old) = self.store.sorted_score(key, member, self.now_ms) else {
            return encode::error(out, WRONG_TYPE);
        };
        if old.is_some() && rule.only_new {
            return encode::null(out);
        }
        let score = old.unwrap_or(0.0) + by;
        if score.is_nan() {
            return encode::error(out, "ERR resulting score is not a number (NaN)");
        }
        if !rule.admits(old, score) {
            return encode::null(out);
        }
        let rule = SortedAddRule::default();
        match (self.store).sorted_add(key, &[(member, score)], rule, self.now_ms) {
            Ok(_) => score_reply(out, score),
            Err(error) => collection_error(out, error),
        }
    }

    /// `ZREM key member [member ...]`.
    pub(super) fn zrem(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let arg = |index| request.get(index).unwrap_or_default();
        let (store, now_ms) = (&mut self.store, self.now_ms);
        let members = (2..request.len()).map(arg);
        let answer = with_slice(members, Default::default(), |members| {
            store.sorted_remove(arg(1), members, now_ms)
        });
        match answer {
            Ok(removed) => encode::integer(out, removed as i64),
            Err(_) => encode::error(out, WRONG_TYPE),
        }
    }

    /// `ZSCORE key member`.
    pub(super) fn zscore(&mut self, key: &[u8], member: &[u8], out: &mut Vec<u8>) {
        match self.store.sorted_score(key, member, self.now_ms) {
            Ok(Some(score)) => score_reply(out, score),
            Ok(None) => encode::null(out),
            Err(_) => encode::error(out, WRONG_TYPE),
        }
    }

    /// `ZRANK key member [WITHSCORE]`.
    pub(super) fn zrank(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let arg = |index| request.get(index).unwrap_or_default();
        let with_score = request.len() == 4;
        if with_score && !arg(3).eq_ignore_ascii_case(b"WITHSCORE") {
            return encode::error(out, SYNTAX);
        }
        match self.store.sorted_rank(arg(1), arg(2), self.now_ms) {
            Ok(Some((rank, score))) => {
                if with_score {
                    encode::array_header(out, 2);
                }
                encode::integer(out, rank as i64);
                if with_score {
                    score_reply(out, score);
                }
            }
            Ok(None) if with_score => encode::null_array(out),
            Ok(None) => encode::null(out),
            Err(_) => encode::error(out, WRONG_TYPE),
        }
    }

    /// `ZCARD key`.
    pub(super) fn zcard(&mut self, key: &[u8], out: &mut Vec<u8>) {
        match self.store.sorted_size(key, self.now_ms) {
            Ok(size) => encode::integer(out, size.members as i64),
            Err(_) => encode::error(out, WRONG_TYPE),
        }
    }

    /// `ZRANGE key start stop [BYSCORE] [REV] [LIMIT offset count]
    /// [WITHSCORES]`.
    pub(super) fn zrange(&mut self, request: Request<'_, '_>, out: &mut Vec<u8>) {
        let arg = |index| request.get(index).unwrap_or_default();
        let (key, now_ms) = (arg(1), self.now_ms);
        let options = match RangeOptions::parse(request) {
            Ok(options) => options,
            Err(error) => return encode::error(out, error),
        };
        let range = if options.by_score {
            // The first end is where the reply begins.
            let (low, high) = match options.reversed {
                true => (arg(3), arg(2)),
                false => (arg(2), arg(3)),
            };
            let (Some(low), Some(high)) = (parse_end(low), parse_end(high)) else {
                return encode::error(out, "ERR min or max is not a float");
            };
            Range::Scores(low, high)
        } else {
            let (Some(start), Some(stop)) = (parse_i64(arg(2)), parse_i64(arg(3))) else {
                return encode::error(out, NOT_AN_INTEGER);
            };
            Range::Ranks(start, stop)
        };
        let Ok(size) = self.store.sorted_size(key, now_ms) else {
            return encode::error(out, WRONG_TYPE);
        };
        let (from, count) = match range {
            Range::Ranks(start, stop) => range_of(start, stop, size.members),
            Range::Scores((low, with_low), (high, with_high)) => {
                let mut before = |score, after| {
                    let bound = ScoreBound { score, after };
                    // It is a sorted set or nothing: the size has just been
                    // asked for.
                    self.store.sorted_before(key, bound, now_ms).unwrap_or(0)
                };
                let (first, end) = (before(low, !with_low), before(high, with_high));
                let from = match options.reversed {
                    true => size.members - end,
                    false => first,
                };
                let found = end.saturating_sub(first);
                let (offset, most) = options.limit.unwrap_or((0, -1));
                let offset = usize::try_from(offset).unwrap_or(usize::MAX).min(found);
                let most = usize::try_from(most).unwrap_or(usize::MAX);
                (from + offset, most.min(found - offset))
            }
        };

        let (start, limit) = (out.len(), self.limit());
        // How long the members are is known of the whole set only.
        let bytes = match count == size.members {
            true => size.bytes,
            false => 0,
        };
        let replies = count * if options.with_scores { 2 } else { 1 };
        if !self.begin_list(replies, bytes, out) {
            return;
        }
        let _ = self.store.sorted_range(
            key,
            (from, count),
            options.reversed,
            now_ms,
            &mut |member, score| {
                bulk(out, member);
                if options.with_scores {
                    score_reply(out, score);
                }
                within(out.len() - start, limit)
            },
        );
        if out.len() - start > limit {
            self.too_long(start, out);
        }
    }
}

/// Which members a `ZRANGE` is for.
enum Range {
    Ranks(i64, i64),
    /// From one score to another, each with whether it belongs to the range.
    Scores((f64, bool), (f64, bool)),
}

#[cfg(test)]
mod tests {
    use super::super::tests::{Both, WRONG};
    use super::*;

    fn bulk(text: &str) -> String {
        format!("${}\r\n{text}\r\n", text.len())
    }

    fn array(texts: &str) -> String {
        let texts: Vec<&str> = texts.split(' ').filter(|text| !text.is_empty()).collect();
        let elements: String = texts.iter().map(|text| bulk(text)).collect();
        format!("*{}\r\n{elements}", texts.len())
    }

    #[test]
    fn scores_are_written_as_redis_writes_them() {
        for (text, expected) in [
            ("0", "0"),
            ("-0", "0"),
            ("1", "1"),
            ("+1", "1"),
            ("1.", "1"),
            (".5", "0.5"),
            ("-1.50", "-1.5"),
            ("1E5", "100000"),
            ("1e17", "100000000000000000"),
            ("9007199254740993", "9007199254740992"),
            ("4.611686018427387e18", "4611686018427386880"),
            ("4611686018427387904", "4611686018427387904"),
            ("-4611686018427387904", "-4611686018427387904"),
            ("4611686018427388928", "4611686018427389000"),
            ("4.7e18", "4.7e+18"),
            ("-5e18", "-5e+18"),
            ("100000000000000000000", "1e+20"),
            ("12345678901234567890", "12345678901234567000"),
            ("123456789012345678901234", "123456789012345690000000"),
            ("1.5e300", "1.5e+300"),
            ("1.7976931348623157e308", "1.7976931348623157e+308"),
            ("12345.678901", "12345.678901"),
            ("3.0000000000000004", "3.0000000000000004"),
            ("0.001", "0.001"),
            ("-0.00001", "-0.00001"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1e-7"),
            ("0.00012345", "1.2345e-4"),
            ("0.00123456", "0.00123456"),
            ("1e-310", "1e-310"),
            ("5e-324", "5e-324"),
            ("-1.7976931348623157e-300", "-1.7976931348623157e-300"),
            ("0e-999", "0"),
            ("inf", "inf"),
            ("+Infinity", "inf"),
            ("-INF", "-inf"),
        ] {
            let score = parse_score(text.as_bytes()).expect(text);
            let written = ScoreText::new(score);
            assert_eq!(written.bytes(), expected.as_bytes(), "{text}");
            assert_eq!(parse_score(written.bytes()), Some(score), "{text}");
        }
        for text in [
            "", " 1", "1 ", ".", "+", "-", "1e", "1_0", "nan", "x", "1e999", "-1e999", "1e-400",
            "0x10",
        ] {
            assert_eq!(parse_score(text.as_bytes()), None, "{text}");
        }
    }

    #[test]
    fn members_are_added_with_scores_and_removed() {
        let mut e = Both::new();
        assert_eq!(e.run("ZADD z 1 a 2 b 2 c 3 d"), ":4\r\n");
        assert_eq!(e.run("TYPE z"), "+zset\r\n");
        assert_eq!(e.run("ZCARD z"), ":4\r\n");
        assert_eq!(e.run("ZCARD none"), ":0\r\n");
        assert_eq!(e.run("ZSCORE z b"), bulk("2"));
        assert_eq!(e.run("ZSCORE z q"), "$-1\r\n");
        assert_eq!(e.run("ZSCORE none q"), "$-1\r\n");
        assert_eq!(e.run("ZRANK z c"), ":2\r\n");
        assert_eq!(e.run("ZRANK z c withscore"), "*2\r\n:2\r\n$1\r\n2\r\n");
        assert_eq!(e.run("ZRANK z q"), "$-1\r\n");
        assert_eq!(e.run("ZRANK z q WITHSCORE"), "*-1\r\n");
        // Every change counts, also of a member that is there twice.
        assert_eq!(e.run("zadd z ch 9 a 9 a 8 a 1 n"), ":3\r\n");
        assert_eq!(e.run("ZADD z 1 a 5 e"), ":1\r\n");
        assert_eq!(e.run("ZADD z XX GT CH 5 a 1 d 7 new"), ":1\r\n");
        assert_eq!(e.run("ZADD z LT 4 a 4 d 6 f"), ":1\r\n");
        assert_eq!(
            e.run("ZRANGE z 0 -1 WITHSCORES"),
            array("n 1 b 2 c 2 d 3 a 4 e 5 f 6")
        );
        assert_eq!(e.run("ZADD z NX 9 a 9 g"), ":1\r\n");
        assert_eq!(e.run("ZSCORE z a"), bulk("4"));
        assert_eq!(e.run("ZADD none XX 1 a"), ":0\r\n");
        assert_eq!(e.run("EXISTS none"), ":0\r\n");
        // A member can have the name of an option.
        assert_eq!(e.run("ZADD z CH 1 nx"), ":1\r\n");
        assert_eq!(e.run("PEXPIRE z 100"), ":1\r\n");
        assert_eq!(e.run("ZREM z a q a nx"), ":2\r\n");
        assert_eq!(e.run("ZREM none a"), ":0\r\n");
        assert_eq!(e.run("PTTL z"), ":100\r\n");
        assert_eq!(e.run("ZREM z b c d e f g n"), ":7\r\n");
        assert_eq!(e.run("EXISTS z"), ":0\r\n");
    }

    #[test]
    fn scores_are_incremented() {
        let mut e = Both::new();
        assert_eq!(e.run("ZINCRBY z 0.1 f"), bulk("0.1"));
        assert_eq!(e.run("ZINCRBY z 0.2 f"), bulk("0.30000000000000004"));
        assert_eq!(e.run("ZADD z INCR -1 a"), bulk("-1"));
        assert_eq!(e.run("ZINCRBY z 1 a"), bulk("0"));
        assert_eq!(e.run("ZINCRBY z 0 a"), bulk("0"));
        for refused in [
            "ZADD z XX INCR 1 q",
            "ZADD z NX INCR 1 a",
            "ZADD z GT INCR -1 a",
            "ZADD z GT INCR 0 a",
            "ZADD z LT INCR 1 a",
            "ZADD none XX INCR 1 a",
        ] {
            assert_eq!(e.run(refused), "$-1\r\n", "{refused}");
        }
        assert_eq!(e.run("ZADD z GT INCR 5 a"), bulk("5"));
        assert_eq!(e.run("ZINCRBY z inf a"), bulk("inf"));
        assert_eq!(
            e.run("ZINCRBY z -inf a"),
            "-ERR resulting score is not a number (NaN)\r\n"
        );
        assert_eq!(e.run("ZSCORE z a"), bulk("inf"));
    }

    #[test]
    fn ranges_go_by_rank_and_by_score() {
        let mut e = Both::new();
        e.run("ZADD z 1 a 2 b 2 c 3 d");
        for (range, members) in [
            ("0 -1", "a b c d"),
            ("0 -1 REV", "d c b a"),
            ("1 2 withscores REV", "c 2 b 2"),
            ("-2 9", "c d"),
            ("2 1", ""),
            ("4 9", ""),
            // (A count of -1 is none, and the offset is not looked at.)
            ("0 1 LIMIT 5 -1", "a b"),
            ("1 2 BYSCORE", "a b c"),
            ("(1 2 BYSCORE", "b c"),
            ("1 (2 BYSCORE", "a"),
            ("(2 (2 BYSCORE", ""),
            ("(2 2 BYSCORE", ""),
            ("2 1 BYSCORE", ""),
            ("2 1 BYSCORE REV", "c b a"),
            ("2 (1 REV BYSCORE WITHSCORES", "c 2 b 2"),
            ("1 2 BYSCORE REV", ""),
            ("-inf +inf BYSCORE LIMIT 1 2", "b c"),
            ("+inf -inf BYSCORE REV LIMIT 1 2", "c b"),
            ("-inf +inf BYSCORE LIMIT 1 -5", "b c d"),
            ("-inf +inf BYSCORE LIMIT 1 0", ""),
            ("-inf +inf BYSCORE LIMIT 9 1", ""),
            ("-inf +inf BYSCORE LIMIT -1 2", ""),
            ("-1e999 1e999 BYSCORE", "a b c d"),
            ("( 2 BYSCORE", "a b c"),
        ] {
            let command = format!("ZRANGE z {range}");
            assert_eq!(e.run(&command), array(members), "{command}");
        }
        assert_eq!(e.run("ZRANGE none 0 -1"), "*0\r\n");
        assert_eq!(e.run("ZRANGE none 0 1 BYSCORE WITHSCORES"), "*0\r\n");
    }

    #[test]
    fn what_is_wrong_is_reported_in_the_order_of_redis() {
        let mut e = Both::new();
        e.run("SET str 1");
        e.run("ZADD z 1 a");
        let xx_nx = "ERR XX and NX options at the same time are not compatible";
        let gt_lt = "ERR GT, LT, and/or NX options at the same time are not compatible";
        let limit = "ERR syntax error, LIMIT is only supported in combination with either \
                     BYSCORE or BYLEX";
        let wrong = &WRONG[1..WRONG.len() - 2];
        for (command, error) in [
            ("ZADD z NX XX 1", SYNTAX),
            ("ZADD z 1 a 2", SYNTAX),
            ("ZADD z NX CH", SYNTAX),
            ("ZINCRBY z nx a", SYNTAX),
            ("ZADD str NX XX 1 a", xx_nx),
            ("ZADD z GT LT 1 a", gt_lt),
            ("ZADD z NX GT x a", gt_lt),
            (
                "ZADD z INCR 1 a 2 b",
                "ERR INCR option supports a single increment-element pair",
            ),
            ("ZADD str 1 a x b", NOT_A_FLOAT),
            ("ZINCRBY z x a", NOT_A_FLOAT),
            ("ZADD str 1 a", wrong),
            ("ZINCRBY str 1 a", wrong),
            ("ZREM str a", wrong),
            ("ZSCORE str a", wrong),
            ("ZCARD str", wrong),
            ("ZRANK str a", wrong),
            ("ZRANK str a FOO", SYNTAX),
            (
                "ZRANK z a WITHSCORE x",
                "ERR wrong number of arguments for 'zrank' command",
            ),
            ("ZRANGE str 0 1", wrong),
            ("ZRANGE str x 1", NOT_AN_INTEGER),
            ("ZRANGE z 0 1 FOO", SYNTAX),
            ("ZRANGE z 0 1 LIMIT 0", SYNTAX),
            ("ZRANGE z 0 1 LIMIT a 1", NOT_AN_INTEGER),
            ("ZRANGE z 0 1 LIMIT 0 1", limit),
            ("ZRANGE z 0 1 BYSCORE BYLEX", SYNTAX),
            (
                "ZRANGE z 0 1 BYLEX WITHSCORES",
                "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
            ),
            (
                "ZRANGE z [a [b BYLEX",
                "ERR ranges by member (BYLEX) are not supported",
            ),
            ("ZRANGE str nan 1 BYSCORE", "ERR min or max is not a float"),
            ("ZRANGE z ((1 2 BYSCORE", "ERR min or max is not a float"),
            ("SADD z a", wrong),
            ("GET z", wrong),
        ] {
            assert_eq!(e.run(command), format!("-{error}\r\n"), "{command}");
        }
        assert_eq!(e.run("ZRANGE z 0 -1 WITHSCORES"), array("a 1"));
    }

    /// The members are read from the chunks of a large set until the reply is
    /// too long, and not at all if that is known before.
    #[test]
    fn a_reply_that_is_too_long_is_an_error() {
        let mut e = Both::new();
        for i in 0..200 {
            e.run(&format!("ZADD z {} member{i}", i % 50));
        }
        e.model.set_reply_limit(1_000);
        e.real.set_reply_limit(1_000);
        let too_long = "-ERR the reply is longer than the hard limit of the output buffer, \
                        1000 bytes\r\n";
        for range in [
            "0 -1",
            "0 150",
            "0 60 WITHSCORES",
            "0 40 BYSCORE",
            "0 -1 REV",
        ] {
            assert_eq!(e.run(&format!("ZRANGE z {range}")), too_long, "{range}");
        }
        let reply = e.run("ZRANGE z 0 40");
        assert!(reply.starts_with("*41\r\n"), "{reply}");
    }

    #[test]
    fn what_a_write_adds_is_known_before_it_runs() {
        let scored = |command: &str| {
            let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            let mut raw = Vec::new();
            encode::command(&mut raw, words.iter().copied());
            let mut parser = shardcoredb_resp::Parser::new();
            let Ok(shardcoredb_resp::Parsed::Request(request)) = parser.parse(&raw) else {
                panic!("{command}");
            };
            let upper = words[0].to_ascii_uppercase();
            let name = CollectionCommand::parse(&upper).unwrap();
            let members = name.scored(request);
            members
                .map(|(member, score)| (String::from_utf8_lossy(member).into_owned(), score))
                .collect::<Vec<_>>()
        };
        let (a, b) = (|| "a".to_owned(), || "b".to_owned());
        assert_eq!(
            scored("ZADD z XX CH 1 a -2 b"),
            [(a(), Some(1.0)), (b(), Some(-2.0))]
        );
        assert_eq!(scored("ZADD z INCR 1 a"), [(a(), None)]);
        assert_eq!(scored("ZINCRBY z 1 a"), [(a(), None)]);
        for none in ["ZADD z 1 a 2", "ZADD z NX XX 1 a", "ZREM z a", "SADD z a"] {
            assert_eq!(scored(none), [], "{none}");
        }
    }
}
