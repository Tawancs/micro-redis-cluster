use std::io::Cursor;

use super::{Frame, ParseError};

/// Helper: Parses one frame and returns it with how many bytes it used.
fn parse(bytes: &[u8]) -> Result<(Frame, usize), ParseError> {
    let mut cursor = Cursor::new(bytes);
    let frame = Frame::parse(&mut cursor)?;
    Ok((frame, cursor.position() as usize))
}

/// Helper: Same as `parse`, but goes through `parse_request`.
fn parse_request(bytes: &[u8]) -> Result<(Frame, usize), ParseError> {
    let mut cursor = Cursor::new(bytes);
    let frame = Frame::parse_request(&mut cursor)?;
    Ok((frame, cursor.position() as usize))
}

fn roundtrip(frame: Frame) {
    let bytes = frame.serialize();
    assert_eq!(parse(&bytes), Ok((frame, bytes.len())));
}

fn is_malformed<T: std::fmt::Debug>(result: Result<T, ParseError>) -> bool {
    matches!(result, Err(ParseError::Malformed(_)))
}

#[test]
fn test_roundtrips_every_type() {
    roundtrip(Frame::ok());
    roundtrip(Frame::error("ERR nope"));
    roundtrip(Frame::Integer(-7));
    roundtrip(Frame::bulk("hello"));
    roundtrip(Frame::bulk(""));
    roundtrip(Frame::bulk(&b"bin\r\nary\0"[..]));
    roundtrip(Frame::Null);
    roundtrip(Frame::NullArray);
    roundtrip(Frame::Array(vec![]));
    roundtrip(Frame::Array(vec![
        Frame::bulk("a"),
        Frame::Integer(1),
        Frame::Array(vec![Frame::Null]),
    ]));
}

#[test]
fn test_null_array_is_not_null_bulk() {
    // `*-1` and `$-1` mean different things to a client (BLPOP timeout vs missing key).
    assert_eq!(parse(b"*-1\r\n"), Ok((Frame::NullArray, 5)));
    assert_eq!(parse(b"$-1\r\n"), Ok((Frame::Null, 5)));
}

#[test]
fn test_incomplete_at_every_prefix() {
    let bytes = Frame::Array(vec![Frame::bulk("SET"), Frame::bulk("k"), Frame::bulk("v")]).serialize();
    for cut in 0..bytes.len() {
        assert_eq!(parse(&bytes[..cut]), Err(ParseError::Incomplete), "cut at {cut}");
    }
}

#[test]
fn test_leaves_trailing_bytes_alone() {
    let mut bytes = Frame::bulk("one").serialize();
    let first = bytes.len();
    bytes.extend(Frame::bulk("two").serialize());
    assert_eq!(parse(&bytes), Ok((Frame::bulk("one"), first)));
}

#[test]
fn test_inline_requests() {
    assert_eq!(
        parse_request(b"SET  k v\r\nGET k\r\n"),
        Ok((Frame::Array(vec![Frame::bulk("SET"), Frame::bulk("k"), Frame::bulk("v")]), 10))
    );
    assert_eq!(parse_request(b"PING\n"), Ok((Frame::Array(vec![Frame::bulk("PING")]), 5)));
    assert_eq!(parse_request(b"\r\n"), Ok((Frame::Array(vec![]), 2)));
    assert_eq!(parse_request(b"PIN"), Err(ParseError::Incomplete));
    assert_eq!(parse_request(b""), Err(ParseError::Incomplete));
}

#[test]
fn test_parse_request_still_reads_resp_arrays() {
    let bytes = Frame::Array(vec![Frame::bulk("PING")]).serialize();
    assert_eq!(parse_request(&bytes), Ok((Frame::Array(vec![Frame::bulk("PING")]), bytes.len())));
}

#[test]
fn test_parse_rejects_inline() {
    // Replies are never inline, so the plain parser keeps rejecting them.
    assert_eq!(parse(b"PING\r\n"), Err(ParseError::Malformed("Unknown RESP type byte".into())));
}

#[test]
fn test_protocol_errors() {
    assert!(is_malformed(parse(b"?\r\n")));
    assert!(is_malformed(parse(b":abc\r\n")));
    assert!(is_malformed(parse(b"$-5\r\n")));
    assert!(is_malformed(parse(b"$3\r\nabcXY")));
}

#[test]
fn test_size_limits() {
    assert!(is_malformed(parse(b"$999999999999\r\n")));
    assert!(is_malformed(parse(b"*999999999999\r\n")));
    // A line that never ends is rejected instead of buffered forever.
    let long = vec![b'a'; 70 * 1024];
    let mut simple = vec![b'+'];
    simple.extend_from_slice(&long);
    assert!(is_malformed(parse(&simple)));
    assert!(is_malformed(parse_request(&long)));
}

#[test]
fn test_nesting_limit() {
    let deep = "*1\r\n".repeat(40) + ":1\r\n";
    assert!(is_malformed(parse(deep.as_bytes())));
}

#[test]
fn test_simple_strings_stay_on_one_line() {
    assert_eq!(Frame::error("a\r\nb").serialize(), b"-a  b\r\n");
}
