//! RESP2 encoding: replies for the server to send, and requests for clients and tests.
//!
//! Every function appends to a `Vec<u8>` and performs no allocation of its own beyond
//! growing that vector.

/// Appends a simple string: `+OK\r\n`.
///
/// Simple strings cannot contain line breaks, so any `\r` or `\n` in `text` is written as a
/// space. Use [`bulk_string`] for arbitrary data.
pub fn simple_string(out: &mut Vec<u8>, text: &str) {
    out.push(b'+');
    push_line(out, text);
}

/// Appends an error: `-ERR unknown command\r\n`.
///
/// `message` is the whole text after `-`, error code included (`ERR ...`, `WRONGTYPE ...`).
/// Any `\r` or `\n` in it is written as a space, so client-supplied text cannot break the
/// reply stream.
pub fn error(out: &mut Vec<u8>, message: &str) {
    out.push(b'-');
    push_line(out, message);
}

/// Appends an integer: `:42\r\n`.
pub fn integer(out: &mut Vec<u8>, value: i64) {
    out.push(b':');
    if value < 0 {
        out.push(b'-');
    }
    push_number(out, value.unsigned_abs());
}

/// Appends a bulk string: `$5\r\nhello\r\n`. Binary safe.
pub fn bulk_string(out: &mut Vec<u8>, data: &[u8]) {
    out.push(b'$');
    push_number(out, data.len() as u64);
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

/// Appends the null bulk string, `$-1\r\n`: the reply for a missing value.
pub fn null(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

/// Appends an array header, `*<len>\r\n`. The caller must then append exactly `len` replies,
/// which may themselves be arrays.
pub fn array_header(out: &mut Vec<u8>, len: usize) {
    out.push(b'*');
    push_number(out, len as u64);
}

/// Appends the null array, `*-1\r\n`.
pub fn null_array(out: &mut Vec<u8>) {
    out.extend_from_slice(b"*-1\r\n");
}

/// Appends a request as a client sends it: an array of bulk strings, one per argument.
pub fn command<I>(out: &mut Vec<u8>, args: I)
where
    I: IntoIterator,
    I::IntoIter: ExactSizeIterator,
    I::Item: AsRef<[u8]>,
{
    let args = args.into_iter();
    array_header(out, args.len());
    for arg in args {
        bulk_string(out, arg.as_ref());
    }
}

fn push_line(out: &mut Vec<u8>, text: &str) {
    out.extend(text.bytes().map(|byte| match byte {
        b'\r' | b'\n' => b' ',
        other => other,
    }));
    out.extend_from_slice(b"\r\n");
}

/// Appends `value` in decimal and `\r\n`. Written out by hand: every bulk string and array
/// header has a length, and going through `core::fmt` for it showed up in profiles.
fn push_number(out: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0u8; 20];
    let mut start = digits.len();
    loop {
        start -= 1;
        digits[start] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[start..]);
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(encode: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        // Start non-empty to check that encoders append rather than overwrite.
        let mut out = b"+".to_vec();
        encode(&mut out);
        out.split_off(1)
    }

    #[test]
    fn simple_strings() {
        assert_eq!(encoded(|out| simple_string(out, "OK")), b"+OK\r\n");
        assert_eq!(encoded(|out| simple_string(out, "")), b"+\r\n");
        assert_eq!(
            encoded(|out| simple_string(out, "a\r\nb\nc\rd é")),
            "+a  b c d é\r\n".as_bytes()
        );
    }

    #[test]
    fn errors() {
        assert_eq!(
            encoded(|out| error(out, "ERR unknown command 'FOO'")),
            b"-ERR unknown command 'FOO'\r\n"
        );
        assert_eq!(
            encoded(|out| error(out, "ERR bad\r\n+OK")),
            b"-ERR bad  +OK\r\n"
        );
    }

    #[test]
    fn integers() {
        assert_eq!(encoded(|out| integer(out, 0)), b":0\r\n");
        assert_eq!(encoded(|out| integer(out, 42)), b":42\r\n");
        assert_eq!(encoded(|out| integer(out, -1)), b":-1\r\n");
        assert_eq!(
            encoded(|out| integer(out, i64::MAX)),
            b":9223372036854775807\r\n"
        );
        assert_eq!(
            encoded(|out| integer(out, i64::MIN)),
            b":-9223372036854775808\r\n"
        );
    }

    #[test]
    fn numbers_are_written_as_decimal() {
        let mut values: Vec<i64> = (-1100..1100).collect();
        for power in 1..19 {
            let p = 10i64.pow(power);
            values.extend([p - 1, p, p + 1, -p + 1, -p, -p - 1]);
        }
        for value in values {
            assert_eq!(
                encoded(|out| integer(out, value)),
                format!(":{value}\r\n").as_bytes()
            );
        }
        assert_eq!(encoded(|out| array_header(out, 1234567)), b"*1234567\r\n");
    }

    #[test]
    fn bulk_strings() {
        assert_eq!(
            encoded(|out| bulk_string(out, b"hello")),
            b"$5\r\nhello\r\n"
        );
        assert_eq!(encoded(|out| bulk_string(out, b"")), b"$0\r\n\r\n");
        assert_eq!(
            encoded(|out| bulk_string(out, b"\r\n\0\xff")),
            b"$4\r\n\r\n\0\xff\r\n"
        );
        assert_eq!(
            encoded(|out| bulk_string(out, &[b'x'; 1000])).len(),
            1000 + 9
        );
    }

    #[test]
    fn nulls() {
        assert_eq!(encoded(null), b"$-1\r\n");
        assert_eq!(encoded(null_array), b"*-1\r\n");
    }

    #[test]
    fn arrays() {
        assert_eq!(encoded(|out| array_header(out, 0)), b"*0\r\n");
        let nested = encoded(|out| {
            array_header(out, 3);
            bulk_string(out, b"a");
            null(out);
            array_header(out, 2);
            integer(out, 1);
            simple_string(out, "OK");
        });
        assert_eq!(nested, b"*3\r\n$1\r\na\r\n$-1\r\n*2\r\n:1\r\n+OK\r\n");
    }

    #[test]
    fn commands() {
        assert_eq!(
            encoded(|out| command(out, ["SET", "key", "value"])),
            b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
        );
        assert_eq!(
            encoded(|out| command(out, [&b"GET"[..], b"\r\n"])),
            b"*2\r\n$3\r\nGET\r\n$2\r\n\r\n\r\n"
        );
        assert_eq!(
            encoded(|out| command(out, Vec::<Vec<u8>>::new())),
            b"*0\r\n"
        );
    }
}
