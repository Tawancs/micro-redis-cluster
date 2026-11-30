use bytes::Bytes;
use std::io::Cursor;

/// A parsed RESP data structure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),
    Null,
    NullArray,
    Array(Vec<Frame>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    Incomplete, //Not enough to complete a full frame.
    Malformed(String), //Invalid RESP data (e.g., missing CRLF, invalid UTF-8, etc.)
}

impl Frame {
    /// Attempts to parse a full RESP frame from the cursor.
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, ParseError> {
        match get_u8(src)? {
            b'+' => Self::parse_simple(src),
            b'-' => Self::parse_error(src),
            b':' => Self::parse_integer(src),
            bulk@ b'$' => Self::parse_bulk(src, bulk),
            array@ b'*' => Self::parse_array(src, array),
            _ => Err(ParseError::Malformed("Unknown RESP type byte".into())),
        }
    }

    /// Serializes the Frame back into RESP bytes to send back to the client.
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Simple(s) => format!("+{}\r\n", s).into_bytes(),
            Self::Error(e) => format!("-{}\r\n", e).into_bytes(),
            Self::Integer(i) => format!(":{}\r\n", i).into_bytes(),
            Self::Null => b"$-1\r\n".to_vec(),
            Self::NullArray => b"*-1\r\n".to_vec(),     // Null Array (Timeout response)
            Self::Bulk(bytes) => Self::serialize_bulk(bytes),
            Self::Array(frames) => Self::serialize_array(frames),
        }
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

    fn parse_array(src: &mut Cursor<&[u8]>, prefix: u8) -> Result<Frame, ParseError> {
        let len = Self::get_len(src, prefix)?;
        if len == -1 {
            return Ok(Frame::Null);
        }
        
        let mut array = Vec::with_capacity(len as usize);
        // Parse each element of the array recursively
        for _ in 0..len {
            array.push(Frame::parse(src)?);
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
    
    Err(ParseError::Incomplete)
}
