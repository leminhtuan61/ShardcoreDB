//! Random command sequences and the replies they must get.
//!
//! [`Script::generate`] produces the requests of one connection together
//! with the reply to each, computed by [`Model`]: a plain map that executes
//! the same sequence on a single thread. A server passes if every connection
//! reads exactly its script's replies, in order, however its threads
//! interleave.
//!
//! The model is only valid for a connection whose keys no other connection
//! touches, so every script uses keys under its own tag.

use std::collections::HashMap;

/// A small deterministic generator (SplitMix64); the tests need
/// reproducibility, not quality.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0..bound`.
    pub fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    /// A number in `low..=high`.
    pub fn between(&mut self, low: usize, high: usize) -> usize {
        low + self.below(high - low + 1)
    }
}

/// Encodes a request as a RESP array of bulk strings.
pub fn request(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

pub fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

const NULL: &[u8] = b"$-1\r\n";
const OK: &[u8] = b"+OK\r\n";

/// The reference: one map, one thread, commands executed one after another.
///
/// Time does not pass in the model: a key either has a time limit that is
/// far away, or none, and the scripts never ask how much of it is left.
#[derive(Debug, Default)]
pub struct Model {
    map: HashMap<Vec<u8>, Entry>,
}

#[derive(Debug)]
struct Entry {
    value: Vec<u8>,
    /// The key has a time limit (far in the future).
    limited: bool,
}

fn integer(value: i64) -> Vec<u8> {
    format!(":{value}\r\n").into_bytes()
}

impl Model {
    pub fn get(&self, key: &[u8]) -> Vec<u8> {
        self.map
            .get(key)
            .map_or(NULL.to_vec(), |entry| bulk(&entry.value))
    }

    pub fn mget(&self, keys: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", keys.len()).into_bytes();
        for key in keys {
            out.extend(self.get(key));
        }
        out
    }

    pub fn exists(&self, keys: &[&[u8]]) -> Vec<u8> {
        let found = keys
            .iter()
            .filter(|key| self.map.contains_key(**key))
            .count();
        integer(found as i64)
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.store(key, value, false)
    }

    /// `SET key value EX <far away>`, `SETEX`, `PSETEX`.
    pub fn set_limited(&mut self, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.store(key, value, true)
    }

    /// `SET key value KEEPTTL`.
    pub fn set_keeping_limit(&mut self, key: &[u8], value: &[u8]) -> Vec<u8> {
        let limited = self.map.get(key).is_some_and(|entry| entry.limited);
        self.store(key, value, limited)
    }

    fn store(&mut self, key: &[u8], value: &[u8], limited: bool) -> Vec<u8> {
        let value = value.to_vec();
        self.map.insert(key.to_vec(), Entry { value, limited });
        OK.to_vec()
    }

    /// `SET key value NX` (`if_absent`) or `XX`.
    pub fn set_if(&mut self, key: &[u8], value: &[u8], if_absent: bool) -> Vec<u8> {
        if self.map.contains_key(key) == if_absent {
            NULL.to_vec()
        } else {
            self.set(key, value)
        }
    }

    /// `MSET key value [key value ...]`.
    pub fn mset(&mut self, pairs: &[(&[u8], &[u8])]) -> Vec<u8> {
        for (key, value) in pairs {
            self.set(key, value);
        }
        OK.to_vec()
    }

    /// `MSETNX key value [key value ...]`.
    pub fn msetnx(&mut self, pairs: &[(&[u8], &[u8])]) -> Vec<u8> {
        if pairs.iter().any(|(key, _)| self.map.contains_key(*key)) {
            return integer(0);
        }
        self.mset(pairs);
        integer(1)
    }

    pub fn del(&mut self, keys: &[&[u8]]) -> Vec<u8> {
        let removed = keys
            .iter()
            .filter(|key| self.map.remove(**key).is_some())
            .count();
        integer(removed as i64)
    }

    /// `INCRBY key delta` and its relatives. The scripts only store values
    /// that are not numbers or small ones, so nothing overflows.
    pub fn incr_by(&mut self, key: &[u8], delta: i64) -> Vec<u8> {
        let current = match self.map.get(key) {
            None => Some(0),
            Some(entry) => std::str::from_utf8(&entry.value)
                .ok()
                .and_then(|text| text.parse::<i64>().ok())
                // "+1", "01" and "-0" are not numbers to the server.
                .filter(|number| number.to_string().as_bytes() == entry.value),
        };
        let Some(current) = current else {
            return b"-ERR value is not an integer or out of range\r\n".to_vec();
        };
        let sum = current + delta;
        self.set_keeping_limit(key, sum.to_string().as_bytes());
        integer(sum)
    }

    /// `EXPIRE key <far away>`.
    pub fn limit(&mut self, key: &[u8]) -> Vec<u8> {
        match self.map.get_mut(key) {
            Some(entry) => {
                entry.limited = true;
                integer(1)
            }
            None => integer(0),
        }
    }

    /// `PERSIST key`.
    pub fn persist(&mut self, key: &[u8]) -> Vec<u8> {
        match self.map.get_mut(key) {
            Some(entry) if entry.limited => {
                entry.limited = false;
                integer(1)
            }
            _ => integer(0),
        }
    }

    /// `TTL key` or `PTTL key` for a key without a time limit; `None` if the
    /// key has one, because the reply then depends on the time.
    pub fn ttl(&self, key: &[u8]) -> Option<Vec<u8>> {
        match self.map.get(key) {
            None => Some(integer(-2)),
            Some(entry) if !entry.limited => Some(integer(-1)),
            Some(_) => None,
        }
    }

    /// The keys and values left at the end.
    pub fn into_map(self) -> HashMap<Vec<u8>, Vec<u8>> {
        self.map
            .into_iter()
            .map(|(key, entry)| (key, entry.value))
            .collect()
    }
}

/// One request and the reply it must get. The reply is empty for a request
/// that gets none.
#[derive(Debug, Clone)]
pub struct Step {
    pub request: Vec<u8>,
    pub reply: Vec<u8>,
    /// The command, for failure messages.
    pub text: String,
}

#[derive(Debug)]
pub struct Script {
    pub steps: Vec<Step>,
    /// The state the script leaves behind.
    pub model: Model,
}

/// The name of key `n` of a script whose keys are named after `tag`:
/// `<tag>:<n>`, and for every third key `{<tag>}:<n>`. The keys of the second
/// kind share a hash tag and are therefore all on one shard.
pub fn key_name(tag: &str, n: usize) -> Vec<u8> {
    if n % 3 == 2 {
        format!("{{{tag}}}:{n}").into_bytes()
    } else {
        format!("{tag}:{n}").into_bytes()
    }
}

impl Script {
    /// Generates `len` commands on `keys` keys named by [`key_name`]. With
    /// few keys and several shards, almost every multi-key command spans
    /// shards and commands on the same key follow each other closely.
    pub fn generate(rng: &mut Rng, tag: &str, keys: usize, len: usize) -> Self {
        let names: Vec<Vec<u8>> = (0..keys).map(|n| key_name(tag, n)).collect();
        // The keys that share a hash tag.
        let tagged: Vec<&[u8]> = (2..keys).step_by(3).map(|n| names[n].as_slice()).collect();
        let mut model = Model::default();
        let mut steps = Vec::with_capacity(len);
        let mut counter = 0u64;

        for _ in 0..len {
            let key = names[rng.below(keys)].as_slice();
            counter += 1;
            let mut value = format!("{tag}-v{counter}-").into_bytes();
            let padding = match rng.below(40) {
                0 => 0,
                // Now and then a value that spans several receive buffers.
                1 => rng.between(1_000, 20_000),
                _ => rng.below(40),
            };
            if padding == 0 && rng.below(2) == 0 {
                value.clear();
            }
            value.extend((0..padding).map(|i| b'a' + (i % 26) as u8));

            let several = |rng: &mut Rng, most: usize| -> Vec<&[u8]> {
                (0..rng.between(1, most))
                    .map(|_| names[rng.below(keys)].as_slice())
                    .collect()
            };
            let with = |name: &'static [u8], keys: &[&[u8]]| -> Vec<u8> {
                let mut args = vec![name];
                args.extend_from_slice(keys);
                request(&args)
            };

            let (request, reply) = match rng.below(152) {
                0..20 => (request(&[b"GET", key]), model.get(key)),
                20..40 => (request(&[b"SET", key, &value]), model.set(key, &value)),
                40..44 => (
                    request(&[b"set", key, &value, b"NX"]),
                    model.set_if(key, &value, true),
                ),
                44..48 => (
                    request(&[b"SET", key, &value, b"xx"]),
                    model.set_if(key, &value, false),
                ),
                // A time limit far in the future changes nothing but the
                // replies of the commands that ask about it.
                48..50 => (
                    request(&[b"SET", key, &value, b"EX", b"100000"]),
                    model.set_limited(key, &value),
                ),
                // A deadline in the past: stored if the condition holds, and
                // gone at once.
                50..52 => {
                    let reply = model.set_if(key, &value, true);
                    if reply == OK {
                        model.del(&[key]);
                    }
                    (request(&[b"SET", key, &value, b"NX", b"PXAT", b"1"]), reply)
                }
                52..60 => (request(&[b"DEL", key]), model.del(&[key])),
                60..72 => {
                    let keys = several(rng, 5);
                    (with(b"DEL", &keys), model.del(&keys))
                }
                72..86 => {
                    let keys = several(rng, 6);
                    (with(b"MGET", &keys), model.mget(&keys))
                }
                86..88 => (request(&[b"PING"]), b"+PONG\r\n".to_vec()),
                88..91 => (request(&[b"PING", &value]), bulk(&value)),
                // Errors: one found by the connection's thread, one by the
                // thread that owns the key.
                91..93 => (
                    request(&[b"GET", key, key]),
                    b"-ERR wrong number of arguments for 'get' command\r\n".to_vec(),
                ),
                93..95 => (
                    request(&[b"SET", key, &value, b"GET"]),
                    b"-ERR syntax error\r\n".to_vec(),
                ),
                // An inline command; the generated keys contain no blanks.
                95..98 => {
                    let mut line = b"GET ".to_vec();
                    line.extend_from_slice(key);
                    line.extend_from_slice(b"\r\n");
                    (line, model.get(key))
                }
                // An empty request gets no reply at all.
                98..100 => (b"*0\r\n".to_vec(), Vec::new()),
                100..108 => {
                    let keys = several(rng, 6);
                    (with(b"EXISTS", &keys), model.exists(&keys))
                }
                // Counters. Most values are not numbers, so now and then a
                // key is set to one first.
                108..112 => {
                    let number = (rng.below(2_000) as i64 - 1_000).to_string();
                    (
                        request(&[b"SET", key, number.as_bytes(), b"KEEPTTL"]),
                        model.set_keeping_limit(key, number.as_bytes()),
                    )
                }
                112..116 => (request(&[b"INCR", key]), model.incr_by(key, 1)),
                116..118 => (request(&[b"decr", key]), model.incr_by(key, -1)),
                118..122 => {
                    let delta = rng.below(200_001) as i64 - 100_000;
                    let (name, sign): (&[u8], i64) = if rng.below(2) == 0 {
                        (b"INCRBY", 1)
                    } else {
                        (b"DECRBY", -1)
                    };
                    (
                        request(&[name, key, delta.to_string().as_bytes()]),
                        model.incr_by(key, sign * delta),
                    )
                }
                // Time limits, all far away or long gone.
                122..125 => (
                    request(&[b"SETEX", key, b"100000", &value]),
                    model.set_limited(key, &value),
                ),
                125..127 => (
                    request(&[b"PSETEX", key, b"100000000", &value]),
                    model.set_limited(key, &value),
                ),
                127..130 => (request(&[b"EXPIRE", key, b"100000"]), model.limit(key)),
                130..132 => (
                    request(&[b"PEXPIREAT", key, b"99999999999999", b"NX"]),
                    if model.ttl(key).is_some() {
                        model.limit(key)
                    } else {
                        b":0\r\n".to_vec()
                    },
                ),
                132..134 => (request(&[b"PEXPIRE", key, b"0"]), model.del(&[key])),
                134..137 => (request(&[b"PERSIST", key]), model.persist(key)),
                // Values that differ from one pair to the next, so that the
                // order in which the pairs of a repeated key are stored
                // shows.
                140..146 => {
                    let keys = several(rng, 6);
                    let values: Vec<Vec<u8>> = (0..keys.len())
                        .map(|i| {
                            let mut value = value.clone();
                            value.extend_from_slice(i.to_string().as_bytes());
                            value
                        })
                        .collect();
                    let pairs: Vec<(&[u8], &[u8])> = keys
                        .iter()
                        .copied()
                        .zip(values.iter().map(Vec::as_slice))
                        .collect();
                    let mut args: Vec<&[u8]> = vec![b"MSET"];
                    for (key, value) in &pairs {
                        args.extend([*key, *value]);
                    }
                    (request(&args), model.mset(&pairs))
                }
                // Keys on one shard: the tagged ones, or one key, repeated.
                146..152 => {
                    let keys: Vec<&[u8]> = if tagged.is_empty() || rng.below(4) == 0 {
                        vec![key; rng.between(1, 2)]
                    } else {
                        (0..rng.between(1, 3))
                            .map(|_| tagged[rng.below(tagged.len())])
                            .collect()
                    };
                    let pairs: Vec<(&[u8], &[u8])> =
                        keys.iter().map(|&key| (key, value.as_slice())).collect();
                    let mut args: Vec<&[u8]> = vec![b"MSETNX"];
                    for (key, value) in &pairs {
                        args.extend([*key, *value]);
                    }
                    (request(&args), model.msetnx(&pairs))
                }
                _ => {
                    let name: &[u8] = if rng.below(2) == 0 { b"TTL" } else { b"PTTL" };
                    match model.ttl(key) {
                        Some(reply) => (request(&[name, key]), reply),
                        // How much time is left is not for the model to say.
                        None => (request(&[b"EXISTS", key]), model.exists(&[key])),
                    }
                }
            };
            let text = String::from_utf8_lossy(&request[..request.len().min(120)])
                .escape_debug()
                .to_string();
            steps.push(Step {
                request,
                reply,
                text,
            });
        }
        Self { steps, model }
    }

    /// All requests, back to back.
    pub fn input(&self) -> Vec<u8> {
        self.steps
            .iter()
            .flat_map(|step| step.request.iter().copied())
            .collect()
    }

    /// All replies, back to back.
    pub fn output(&self) -> Vec<u8> {
        self.steps
            .iter()
            .flat_map(|step| step.reply.iter().copied())
            .collect()
    }
}
