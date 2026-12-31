//! What clients asked and what they were told, and whether a store that
//! takes one request at a time could have told them that.
//!
//! The requests are of two kinds, on a few keys: *append* an element to
//! the value of a key, and *read* the value of a key. Every element is
//! appended by one request only, and ends with `;`, so a value that was
//! read says which appends had taken effect by then, and in which order.
//! That makes the check simple and complete, where a check of arbitrary
//! writes would have to search:
//!
//! A history is **linearizable** if every request can be given one moment
//! between its arrival and its reply at which it took effect, such that
//! the replies are those of a store that executed the requests in the
//! order of those moments. A request without a reply may have taken effect
//! at any moment after its arrival, or never; a request that was refused
//! must not have taken effect.
//!
//! For one key, let `L` be the longest value read. The history is
//! linearizable if and only if
//!
//! * every value read is a beginning of `L` (the appends took effect in
//!   one order, that of `L`), and `L` holds no element twice;
//! * every element of `L` was appended by a request, and not by one that
//!   was refused;
//! * an append that was acknowledged with an element was acknowledged
//!   with its own: the reply is that of the request it answers, and not
//!   of another client's;
//! * a value read holds every element whose append was acknowledged
//!   before the read arrived, and no element whose append arrived after
//!   the read was answered;
//! * an append that was acknowledged before another arrived stands before
//!   it in `L`, if both are in `L`;
//! * a read that was answered before another arrived was not given a
//!   longer value.
//!
//! An append that was acknowledged and is in no value read can only be
//! told to be lost by a read that arrived after the acknowledgement. A
//! test that ends with a read of every key leaves none of them
//! unexamined.
//!
//! A refusal says that nothing was done, and that holds for every store
//! there is, read or not: [`History::check_held`] looks at a value that a
//! store holds, whoever it belongs to.

use std::collections::BTreeMap;

use super::check::{Kind, Violation};
use super::clock::Micros;

/// What a request asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Appends `element` to the value of `key`. The element ends with `;`
    /// and holds no other, and no other request appends the same.
    Append {
        /// The key.
        key: Vec<u8>,
        /// The element.
        element: Vec<u8>,
    },
    /// Reads the value of `key`.
    Read {
        /// The key.
        key: Vec<u8>,
    },
}

impl Action {
    fn key(&self) -> &[u8] {
        match self {
            Self::Append { key, .. } | Self::Read { key } => key,
        }
    }
}

/// How a request ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It was carried out. For a read, with the value of the key (empty
    /// for a key that has none). For an append, with the element that the
    /// store appended when it executed the request the reply is for, or
    /// with nothing if the node does not say.
    Done(Vec<u8>),
    /// It was refused, and the reply says that it did not take effect.
    Refused,
}

#[derive(Clone, Debug)]
struct Call {
    action: Action,
    invoked: Micros,
    done: Option<(Micros, Outcome)>,
}

/// The requests of a run and their replies; see the [module](self).
#[derive(Clone, Debug, Default)]
pub struct History {
    calls: BTreeMap<u64, Call>,
    /// What is wrong with the history before any value is looked at.
    malformed: Option<String>,
}

/// An acknowledged append of one key.
struct Append<'a> {
    id: u64,
    element: &'a [u8],
    invoked: Micros,
    /// When it was acknowledged, if it was.
    acknowledged: Option<Micros>,
    refused: bool,
}

/// An answered read of one key.
struct Read<'a> {
    id: u64,
    invoked: Micros,
    answered: Micros,
    elements: Vec<&'a [u8]>,
}

impl History {
    /// A history without requests.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records that the request `id` was made at `time`.
    pub fn invoke(&mut self, id: u64, time: Micros, action: Action) {
        let call = Call {
            action,
            invoked: time,
            done: None,
        };
        if self.calls.insert(id, call).is_some() {
            self.flaw(format!("request {id} was made twice"));
        }
    }

    /// Records that the request `id` was answered at `time`.
    pub fn complete(&mut self, id: u64, time: Micros, outcome: Outcome) {
        match self.calls.get_mut(&id) {
            None => self.flaw(format!("request {id} was answered and never made")),
            Some(call) if call.done.is_some() => {
                self.flaw(format!("request {id} was answered twice"));
            }
            Some(call) => call.done = Some((time, outcome)),
        }
    }

    fn flaw(&mut self, flaw: String) {
        self.malformed.get_or_insert(flaw);
    }

    /// Number of requests.
    pub fn len(&self) -> usize {
        self.calls.len()
    }

    /// `true` if no request was made.
    pub fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    /// Number of requests that were carried out, that were refused, and
    /// that got no reply.
    pub fn outcomes(&self) -> (usize, usize, usize) {
        let mut counts = (0, 0, 0);
        for call in self.calls.values() {
            match call.done {
                Some((_, Outcome::Done(_))) => counts.0 += 1,
                Some((_, Outcome::Refused)) => counts.1 += 1,
                None => counts.2 += 1,
            }
        }
        counts
    }

    /// Number of reads that were answered with a value.
    pub fn reads_done(&self) -> usize {
        self.calls
            .values()
            .filter(|call| {
                matches!(call.action, Action::Read { .. })
                    && matches!(call.done, Some((_, Outcome::Done(_))))
            })
            .count()
    }

    /// Checks a value that a store holds for `key`, whether or not a
    /// client has read it: every element of it was appended by a request
    /// for that key, and not by one that was refused. `place` says whose
    /// store it is, for the report.
    pub fn check_held(&self, place: &str, key: &[u8], value: &[u8]) -> Result<(), Violation> {
        let fail = |detail: String| {
            let key = String::from_utf8_lossy(key);
            let detail = format!("key {key:?}, {place}: {detail}");
            Err(Violation::new(Kind::Linearizability, detail))
        };
        for element in value.split_inclusive(|&byte| byte == b';') {
            let shown = String::from_utf8_lossy(element);
            let appends = |call: &&Call| {
                matches!(&call.action, Action::Append { key: of, element: appended }
                    if of == key && appended == element)
            };
            let Some((id, call)) = self.calls.iter().find(|(_, call)| appends(call)) else {
                return fail(format!("element {shown} was appended by no request"));
            };
            if matches!(call.done, Some((_, Outcome::Refused))) {
                return fail(format!(
                    "append {id} of element {shown} was refused and took effect"
                ));
            }
        }
        Ok(())
    }

    /// Checks that the history is linearizable; see the [module](self).
    pub fn check(&self) -> Result<(), Violation> {
        let fail = |detail: String| Err(Violation::new(Kind::Linearizability, detail));
        if let Some(flaw) = &self.malformed {
            return fail(flaw.clone());
        }
        let mut keys: Vec<&[u8]> = self.calls.values().map(|call| call.action.key()).collect();
        keys.sort_unstable();
        keys.dedup();
        for key in keys {
            if let Err(detail) = self.check_key(key) {
                return fail(format!("key {:?}: {detail}", String::from_utf8_lossy(key)));
            }
        }
        Ok(())
    }

    fn check_key(&self, key: &[u8]) -> Result<(), String> {
        let mut appends: BTreeMap<&[u8], Append<'_>> = BTreeMap::new();
        let mut reads: Vec<Read<'_>> = Vec::new();
        for (&id, call) in &self.calls {
            if call.action.key() != key {
                continue;
            }
            match (&call.action, &call.done) {
                (Action::Append { element, .. }, done) => {
                    let whole = element.ends_with(b";")
                        && element.iter().filter(|&&byte| byte == b';').count() == 1;
                    if !whole {
                        return Err(format!("request {id} appends {element:?}, not an element"));
                    }
                    if let Some((_, Outcome::Done(told))) = done
                        && !told.is_empty()
                        && told != element
                    {
                        return Err(format!(
                            "append {id} of element {} was answered with the reply to the \
                             append of element {}",
                            String::from_utf8_lossy(element),
                            String::from_utf8_lossy(told)
                        ));
                    }
                    let append = Append {
                        id,
                        element,
                        invoked: call.invoked,
                        acknowledged: match done {
                            Some((at, Outcome::Done(_))) => Some(*at),
                            _ => None,
                        },
                        refused: matches!(done, Some((_, Outcome::Refused))),
                    };
                    if let Some(other) = appends.insert(element, append) {
                        return Err(format!(
                            "requests {} and {id} append the same element",
                            other.id
                        ));
                    }
                }
                (Action::Read { .. }, Some((answered, Outcome::Done(value)))) => {
                    let elements: Vec<&[u8]> =
                        value.split_inclusive(|&byte| byte == b';').collect();
                    reads.push(Read {
                        id,
                        invoked: call.invoked,
                        answered: *answered,
                        elements,
                    });
                }
                (Action::Read { .. }, _) => {}
            }
        }
        let show = |element: &[u8]| String::from_utf8_lossy(element).into_owned();

        // The order in which the appends took effect.
        let Some(longest) = reads.iter().max_by_key(|read| read.elements.len()) else {
            return Ok(());
        };
        let order = &longest.elements;
        for read in &reads {
            if !order.starts_with(&read.elements) {
                return Err(format!(
                    "read {} and read {} were given values of which neither begins the other",
                    read.id, longest.id
                ));
            }
        }
        let mut position: BTreeMap<&[u8], usize> = BTreeMap::new();
        for (at, &element) in order.iter().enumerate() {
            if position.insert(element, at).is_some() {
                return Err(format!("element {} was appended twice", show(element)));
            }
            match appends.get(element) {
                None => {
                    return Err(format!(
                        "element {} was appended by no request",
                        show(element)
                    ));
                }
                Some(append) if append.refused => {
                    return Err(format!(
                        "append {} of element {} was refused and took effect",
                        append.id,
                        show(element)
                    ));
                }
                Some(_) => {}
            }
        }

        for read in &reads {
            let seen = read.elements.len();
            for append in appends.values() {
                let at = position.get(append.element).copied();
                // Acknowledged before the read arrived: the read sees it.
                if append.acknowledged.is_some_and(|time| time < read.invoked)
                    && at.is_none_or(|at| at >= seen)
                {
                    return Err(format!(
                        "append {} of element {} was acknowledged before read {} arrived, \
                         which does not hold it",
                        append.id,
                        show(append.element),
                        read.id
                    ));
                }
                // Arrived after the read was answered: the read cannot
                // have seen it.
                if append.invoked > read.answered && at.is_some_and(|at| at < seen) {
                    return Err(format!(
                        "read {} holds element {}, whose append {} arrived after the read \
                         was answered",
                        read.id,
                        show(append.element),
                        append.id
                    ));
                }
            }
            for earlier in &reads {
                if earlier.answered < read.invoked && earlier.elements.len() > seen {
                    return Err(format!(
                        "read {} was answered before read {} arrived, and was given more",
                        earlier.id, read.id
                    ));
                }
            }
        }

        // Acknowledged before another arrived: before it in the order.
        for (at, &later) in order.iter().enumerate() {
            let Some(acknowledged) = appends[later].acknowledged else {
                continue;
            };
            for &earlier in &order[..at] {
                if acknowledged < appends[earlier].invoked {
                    return Err(format!(
                        "append {} was acknowledged before append {} arrived, and took effect \
                         after it",
                        appends[later].id, appends[earlier].id
                    ));
                }
            }
        }
        Ok(())
    }
}
