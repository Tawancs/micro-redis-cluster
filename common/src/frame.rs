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
mod test;
