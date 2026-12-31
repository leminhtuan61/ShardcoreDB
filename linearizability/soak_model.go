package main

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"time"
)

// The long run checks what the cluster holds without keeping a history: a
// key is written by one writer only, which sends one command at a time, so
// the writer knows what every one of its keys must hold. What it keeps of a
// key is small: the number of the last write and the length of the value,
// from which the value can be made again.
//
// A write without a reply may have been executed or not, and may still be
// executed a moment later. Its key is left alone from then on (it is `open`)
// and may hold what it held or what the write would have left. Once the
// cluster has been quiet for a while the key is read, must hold one of the
// two, and is written again.

// The kinds of keys.
const (
	// A value that is replaced as a whole.
	soakString = 's'
	// A number that is counted up and down.
	soakCounter = 'c'
	// A value that is written with a time to live.
	soakVolatile = 'e'
)

// soakValue is what a key holds.
type soakValue struct {
	present bool
	// The number of the write that left the value, or the count of a
	// counter.
	seq int64
	// The length of the value of a string.
	size int
	// For a value with a time to live: the time to live, when the write was
	// sent and when it was answered. The value is there until `bound`
	// before `sent+ttl` and gone `bound` after `acked+ttl`. A write that was
	// never answered has no `acked`.
	ttl         time.Duration
	sent, acked time.Time
}

// soakKey is one key of a writer.
type soakKey struct {
	name string
	kind byte
	cur  soakValue
	// What the key may hold instead, after a write without a reply, and
	// since when.
	open  []soakValue
	since time.Time
	// The number of the last write of the key, answered or not.
	writes int64
	// Until when a key with a time to live that has run out may still be
	// counted by the server.
	counted time.Time
}

// soakText is the value of the write `seq` of a key: its number and length,
// and a filler that follows from the key and the number, so that a value
// that was mixed up with another or cut short does not pass.
func soakText(key string, seq int64, size int) string {
	head := strconv.FormatInt(seq, 10) + ":" + strconv.Itoa(size) + ":"
	if size <= len(head) {
		return head
	}
	h := fnv.New64a()
	h.Write([]byte(key))
	state := h.Sum64() ^ uint64(seq)*0x9e3779b97f4a7c15 | 1
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	text := make([]byte, size)
	copy(text, head)
	for i := len(head); i < size; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		text[i] = letters[state%uint64(len(letters))]
	}
	return string(text)
}

// text is the reply to a GET of the key while it holds the value.
func (k *soakKey) text(v soakValue) string {
	if !v.present {
		return replyNil
	}
	if k.kind == soakCounter {
		return "$" + strconv.FormatInt(v.seq, 10)
	}
	return "$" + soakText(k.name, v.seq, v.size)
}

// explains reports whether a key that holds the value can have answered a
// read, sent at `call` and answered at `ret`, with the reply.
func (k *soakKey) explains(v soakValue, reply string, call, ret time.Time, bound time.Duration) bool {
	if reply == replyNil {
		return !v.present || (v.ttl > 0 && ret.After(v.sent.Add(v.ttl-bound)))
	}
	if !v.present {
		return false
	}
	if v.ttl > 0 && !v.acked.IsZero() && call.After(v.acked.Add(v.ttl+bound)) {
		return false
	}
	return reply == k.text(v)
}

// observe holds the reply to a read of the key against what the key may
// hold, and returns what is wrong with it, if anything. With `settle` a key
// that is open is taken to hold what the read saw from here on.
func (k *soakKey) observe(reply string, call, ret time.Time, bound time.Duration, settle bool) error {
	candidates := append([]soakValue{k.cur}, k.open...)
	for i, v := range candidates {
		if !k.explains(v, reply, call, ret, bound) {
			continue
		}
		if len(k.open) > 0 && !settle {
			return nil
		}
		if i > 0 && v.ttl > 0 {
			// The write was executed at some time before this read.
			v.acked = ret
		}
		k.cur, k.open = v, nil
		if reply == replyNil {
			k.gone()
		}
		return nil
	}
	return fmt.Errorf("the key %s holds %s, and %s", k.name, shorten(reply), k.expected(candidates))
}

// gone notes that the key was seen to be missing.
func (k *soakKey) gone() {
	if k.cur.present && k.cur.ttl > 0 {
		// The server may count the key for a moment longer.
		k.counted = time.Now().Add(3 * time.Second)
	}
	k.cur = soakValue{}
}

// expected says what the key may hold, for the message of a failure.
func (k *soakKey) expected(candidates []soakValue) string {
	text := ""
	for i, v := range candidates {
		if i > 0 {
			text += ", or "
		}
		switch {
		case !v.present:
			text += "nothing"
		case k.kind == soakCounter:
			text += "the count " + strconv.FormatInt(v.seq, 10)
		default:
			text += fmt.Sprintf("the value of write %d (%d bytes: %s)", v.seq, v.size, shorten(k.text(v)))
			if v.ttl > 0 {
				text += fmt.Sprintf(" with a time to live of %v, sent %v ago", v.ttl, time.Since(v.sent).Round(time.Millisecond))
			}
		}
	}
	if len(candidates) == 1 {
		return "its last acknowledged write left " + text
	}
	return "the writes that were acknowledged or got no reply can have left " + text
}

// span says how many keys the server may count for this one: at least `low`
// and at most `high`.
func (k *soakKey) span(now time.Time, bound time.Duration) (low, high int) {
	low, high = 1, 0
	for _, v := range append([]soakValue{k.cur}, k.open...) {
		switch {
		case !v.present:
			low = 0
		case v.ttl > 0:
			// It may have run out, and it may be counted a moment after
			// it has.
			low, high = 0, 1
		default:
			high = 1
		}
	}
	if now.Before(k.counted) {
		high = 1
	}
	return low, high
}

// shorten cuts a long reply for a message.
func shorten(text string) string {
	if len(text) > 60 {
		return fmt.Sprintf("%s... (%d bytes)", text[:60], len(text))
	}
	return text
}
