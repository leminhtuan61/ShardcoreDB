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
#[derive(Debug, Default)]
pub struct Model {
    map: HashMap<Vec<u8>, Vec<u8>>,
}

impl Model {
    pub fn get(&self, key: &[u8]) -> Vec<u8> {
        self.map.get(key).map_or(NULL.to_vec(), |value| bulk(value))
    }

    pub fn mget(&self, keys: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", keys.len()).into_bytes();
        for key in keys {
            out.extend(self.get(key));
        }
        out
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.map.insert(key.to_vec(), value.to_vec());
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

    pub fn del(&mut self, keys: &[&[u8]]) -> Vec<u8> {
        let removed = keys
            .iter()
            .filter(|key| self.map.remove(**key).is_some())
            .count();
        format!(":{removed}\r\n").into_bytes()
    }

    /// The keys and values left at the end.
    pub fn into_map(self) -> HashMap<Vec<u8>, Vec<u8>> {
        self.map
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

impl Script {
    /// Generates `len` commands on `keys` keys named `<tag>:<n>`. With few
    /// keys and several shards, almost every multi-key command spans shards
    /// and commands on the same key follow each other closely.
    pub fn generate(rng: &mut Rng, tag: &str, keys: usize, len: usize) -> Self {
        let names: Vec<Vec<u8>> = (0..keys)
            .map(|n| format!("{tag}:{n}").into_bytes())
            .collect();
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

            let (request, reply) = match rng.below(100) {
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
                // A time limit far in the future changes nothing.
                48..50 => (
                    request(&[b"SET", key, &value, b"EX", b"100000"]),
                    model.set(key, &value),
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
                    request(&[b"SET", key, &value, b"KEEPTTL"]),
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
                _ => (b"*0\r\n".to_vec(), Vec::new()),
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
