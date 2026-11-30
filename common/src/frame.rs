//! RESP2 frames: parsing and serializing.
//!
//! The parser understands every RESP2 type, so the same code reads requests
//! coming into a storage node and replies coming back to the router (or to
//! another node). See
//! <https://redis.io/docs/latest/develop/reference/protocol-spec/>.
 
use bytes::Bytes;
use std::io::Cursor;
 
/// A parsed RESP data structure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),
    Null,      // `$-1\r\n`, the null bulk string (GET on a missing key)
    NullArray, // `*-1\r\n`, the null array (BLPOP timeout)
    Array(Vec<Frame>),
}
 
#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    Incomplete, //Not enough to complete a full frame.
    Malformed(String), //Invalid RESP data (e.g., missing CRLF, invalid UTF-8, etc.)
}
 
// Roughly the limits real Redis uses, so a bad peer can't make us allocate
// unbounded memory.
const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
const MAX_ARRAY_LEN: i64 = 1024 * 1024;
const MAX_LINE_LEN: usize = 64 * 1024;
const MAX_DEPTH: usize = 32;
 
impl Frame {
    /// Shorthand for `+OK`.
    pub fn ok() -> Frame {
        Frame::Simple("OK".into())
    }
 
    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }
 
    pub fn bulk(data: impl Into<Bytes>) -> Frame {
        Frame::Bulk(data.into())
    }
 
    /// Attempts to parse a full RESP frame (of any type) from the cursor.
    /// Use this for reading replies.
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        Self::parse_at_depth(src, 0)
    }
 
    /// Attempts to parse one client request from the cursor.
    ///
    /// Clients normally send an array of bulk strings, but Redis also accepts
    /// "inline" commands (a plain line such as `PING\r\n`), which is handy with
    /// `nc` or `telnet`. Inline commands are split on whitespace, without quoting.
    /// An empty line parses as an empty array.
    pub fn parse_request(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        let pos = src.position() as usize;
        match src.get_ref().get(pos) {
            None => Err(ParseError::Incomplete),
            Some(b'*') => Self::parse(src),
            Some(_) => Self::parse_inline(src),
        }
    }
 
    /// Serializes the Frame back into RESP bytes.
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Simple(s) => Self::serialize_line(b'+', s),
            Self::Error(e) => Self::serialize_line(b'-', e),
            Self::Integer(i) => format!(":{}\r\n", i).into_bytes(),
            Self::Null => b"$-1\r\n".to_vec(),
            Self::NullArray => b"*-1\r\n".to_vec(),     // Null Array (Timeout response)
            Self::Bulk(bytes) => Self::serialize_bulk(bytes),
            Self::Array(frames) => Self::serialize_array(frames),
        }
    }
 
    /// Simple strings and errors can't contain CR or LF, so we replace them
    /// with spaces rather than corrupt the stream.
    fn serialize_line(prefix: u8, s: &str) -> Vec<u8> {
        let mut response = Vec::with_capacity(s.len() + 3);
        response.push(prefix);
        response.extend(s.bytes().map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }));
        response.extend_from_slice(b"\r\n");
        response
    }
 
    fn serialize_bulk(bytes: &Bytes) -> Vec<u8> {
        let mut response = format!("${}\r\n", bytes.len()).into_bytes();
        response.extend_from_slice(bytes);
        response.extend_from_slice(b"\r\n");
        response
    }
 
    fn serialize_array(frames: &[Frame]) -> Vec<u8> {
        let mut response = format!("*{}\r\n", frames.len()).into_bytes();
        for frame in frames {
            response.extend(frame.serialize());
        }
        response
    }
 
    fn parse_at_depth(src: &mut Cursor<&[u8]>, depth: usize) -> Result<Frame, ParseError> {
        if depth > MAX_DEPTH {
            return Err(ParseError::Malformed("Arrays nested too deeply".into()));
        }
        match get_u8(src)? {
            b'+' => Self::parse_simple(src),
            b'-' => Self::parse_error(src),
            b':' => Self::parse_integer(src),
            bulk@ b'$' => Self::parse_bulk(src, bulk),
            array@ b'*' => Self::parse_array(src, array, depth),
            _ => Err(ParseError::Malformed("Unknown RESP type byte".into())),
        }
    }
 
    fn parse_inline(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        let start = src.position() as usize;
        let buf = *src.get_ref();
 
        let Some(offset) = buf[start..].iter().position(|&b| b == b'\n') else {
            return if buf.len() - start > MAX_LINE_LEN {
                Err(ParseError::Malformed("Inline request too long".into()))
            } else {
                Err(ParseError::Incomplete)
            };
        };
 
        let end = start + offset;
        let line = buf[start..end].strip_suffix(b"\r").unwrap_or(&buf[start..end]);
        let args = line
            .split(|b| b.is_ascii_whitespace())
            .filter(|part| !part.is_empty())
            .map(|part| Frame::Bulk(Bytes::copy_from_slice(part)))
            .collect();
 
        src.set_position((end + 1) as u64);
        Ok(Frame::Array(args))
    }
 
    fn parse_simple(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        let line = get_line(src)?;
        let string = String::from_utf8(line.to_vec())
            .map_err(|_| ParseError::Malformed("Invalid UTF-8 in Simple String".into()))?;
        Ok(Frame::Simple(string))
    }
 
    fn parse_error(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        let line = get_line(src)?;
        let string = String::from_utf8(line.to_vec())
            .map_err(|_| ParseError::Malformed("Invalid UTF-8 in Error".into()))?;
        Ok(Frame::Error(string))
    }
 
    fn parse_integer(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        let line = get_line(src)?;
        let int_str = std::str::from_utf8(line)
            .map_err(|_| ParseError::Malformed("Invalid UTF-8 in Integer".into()))?;
        let val = int_str.parse::<i64>()
            .map_err(|_| ParseError::Malformed("Cannot parse Integer".into()))?;
        Ok(Frame::Integer(val))
    }
 
    fn parse_bulk(src: &mut Cursor<&[u8]>, prefix: u8) -> Result<Frame, ParseError> {
        let len = Self::get_len(src, prefix)?;
        
        if len == -1 {
            return Ok(Frame::Null);
        }
        if len > MAX_BULK_LEN {
            return Err(ParseError::Malformed("Bulk length too large".into()));
        }
        
        let len = len as usize;
        
        // Ensure we have enough bytes for the payload PLUS the trailing \r\n
        let remaining = src.get_ref().len() - src.position() as usize;
        if remaining < len + 2 {
            return Err(ParseError::Incomplete);
        }
        
        let start = src.position() as usize;
        let end = start + len;
        
        // Verify the trailing CRLF
        if src.get_ref()[end] != b'\r' || src.get_ref()[end + 1] != b'\n' {
            return Err(ParseError::Malformed("Bulk string missing CRLF".into()));
        }
        
        // Copy exactly the length of the string into a zero-copy Bytes object
        let data = Bytes::copy_from_slice(&src.get_ref()[start..end]);
        
        // Advance the cursor past the data and the \r\n
        src.set_position((end + 2) as u64);
        
        Ok(Frame::Bulk(data))
    }
 
    fn parse_array(src: &mut Cursor<&[u8]>, prefix: u8, depth: usize) -> Result<Frame, ParseError> {
        let len = Self::get_len(src, prefix)?;
        if len == -1 {
            return Ok(Frame::NullArray);
        }
        if len > MAX_ARRAY_LEN {
            return Err(ParseError::Malformed("Array length too large".into()));
        }
        
        // Don't trust the declared length for the allocation; grow as elements arrive.
        let mut array = Vec::with_capacity((len as usize).min(1024));
        // Parse each element of the array recursively
        for _ in 0..len {
            array.push(Self::parse_at_depth(src, depth + 1)?);
        }
        
        Ok(Frame::Array(array))
    }
 
    fn get_len(src: &mut Cursor<&[u8]>, prefix_bytes: u8) -> Result<i64, ParseError> {
        let label = match prefix_bytes {
            b'$' => "Bulk",
            b'*' => "Array",
            _ => return Err(ParseError::Malformed("Expected prefix for determining length".into())),
        };
 
        let line = get_line(src)?;
        let len_str = std::str::from_utf8(line)
            .map_err(|_| ParseError::Malformed(format!("Invalid UTF-8 in {} length", label)))?;
        let len = len_str.parse::<i64>()
            .map_err(|_| ParseError::Malformed(format!("Cannot parse {} length", label)))?;
            
        if len < -1 {
           return Err(ParseError::Malformed("Length cannot be less than -1".into()));
        }
        
        Ok(len)
    }
}

/// Gets a single byte and advances the cursor.
fn get_u8(src: &mut Cursor<&[u8]>) -> Result<u8, ParseError> {
    let pos = src.position() as usize;
    let buf = *src.get_ref();
    if pos >= buf.len() {
        return Err(ParseError::Incomplete);
    }
    src.set_position((pos + 1) as u64);
    Ok(buf[pos])
}
 
/// Finds `\r\n` (CRLF). 
/// Returns the bytes before the CRLF, and advances the cursor past the CRLF.
fn get_line<'a>(src: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], ParseError> {
    let start = src.position() as usize;
    let buf = *src.get_ref();
    
    // We need at least 2 bytes left to find \r\n
    if buf.len() - start < 2 {
        return Err(ParseError::Incomplete);
    }
    
    for i in start..buf.len() - 1 {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            src.set_position((i + 2) as u64);
            return Ok(&buf[start..i]);
        }
    }
    
    // No CRLF yet. A huge line with no terminator is a bad peer, not a slow one.
    if buf.len() - start > MAX_LINE_LEN {
        return Err(ParseError::Malformed("Line too long".into()));
    }
    Err(ParseError::Incomplete)
}
 
#[cfg(test)]
mod tests {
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
}
 