use bytes::Bytes;
use crate::cmd::command::Command;
use crate::db::Db;
use crate::frame::Frame;
use std::io::Cursor;

/// Helper: Formats arbitrary byte arguments into a valid RESP2 wire frame.
/// This allows testing raw binary data, non-UTF8 bytes, null bytes, and CRLF in payloads.
fn encode_resp_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Helper: Simulates wire transmission, parsing, and execution of a command against the DB.
async fn run_wire_command(wire: &[u8], db: &Db, current_db: &mut usize) -> Result<Frame, String> {
    let mut cursor = Cursor::new(wire);
    let frame = Frame::parse(&mut cursor)
        .map_err(|e| format!("Frame parse error: {:?}", e))?;
    let command = Command::from_frame(frame)?;
    Ok(command.execute(db, current_db, true).await)
}

/// Helper: Executes SET followed by GET over simulated RESP wire format,
/// and verifies the value in the database matches byte-for-byte.
async fn assert_set_and_get_roundtrip(key: &[u8], val: &[u8]) {
    let db = Db::new();
    let mut current_db = 0;

    // 1. Send SET key value over wire
    let set_wire = encode_resp_command(&[b"SET", key, val]);
    let set_resp = run_wire_command(&set_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(set_resp, Frame::Simple("OK".to_string()), "SET should return +OK");

    // 2. Direct DB verification: verify bytes inside the internal hashmap
    {
        let stored_bytes = db.get(current_db, key)
            .expect("Expected no WRONGTYPE error")
            .expect("Key must exist in DB");

        assert_eq!(
            stored_bytes.as_ref(),
            val,
            "Bytes stored in DB do not match the input bytes byte-for-byte"
        );
    }

    // 3. Send GET key over wire and verify response
    let get_wire = encode_resp_command(&[b"GET", key]);
    let get_resp = run_wire_command(&get_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(
        get_resp,
        Frame::Bulk(Bytes::copy_from_slice(val)),
        "GET response Frame::Bulk does not match original bytes"
    );
}

// =========================================================================
// 1. Binary Safety & Raw Non-UTF8 Bytes
// =========================================================================

#[tokio::test]
async fn test_full_256_byte_range_roundtrip() {
    let all_256_bytes: Vec<u8> = (0u8..=255).collect();
    let key = b"all_bytes_key";

    assert_set_and_get_roundtrip(key, &all_256_bytes).await;
}

#[tokio::test]
async fn test_invalid_utf8_binary_payloads() {
    let invalid_utf8_key = &[0xFF, 0xFE, 0x80, 0xBF];
    let invalid_utf8_val = &[0xED, 0xA0, 0x80, 0xFF, 0x00, 0x90, 0xA5];

    assert_set_and_get_roundtrip(invalid_utf8_key, invalid_utf8_val).await;
}

// =========================================================================
// 2. Embedded Null Bytes (\0)
// =========================================================================

#[tokio::test]
async fn test_embedded_null_bytes() {
    let key_with_null = b"user\x00id\x00123";
    let val_with_null = b"\x00\x00\x00leading_and_internal\x00data\x00\x00";

    assert_set_and_get_roundtrip(key_with_null, val_with_null).await;
}

// =========================================================================
// 3. CRLF (\r\n) Inside Keys and Payloads
// =========================================================================

#[tokio::test]
async fn test_crlf_inside_payload_and_key() {
    let key = b"header\r\nkey\r\n";
    let val = b"line1\r\nline2\r\nline3\r\n\r\nfinal";

    assert_set_and_get_roundtrip(key, val).await;
}

// =========================================================================
// 4. RESP Control Characters in Payload
// =========================================================================

#[tokio::test]
async fn test_resp_control_characters_as_value() {
    let key = b"confusing_resp_tokens";
    let val = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n+OK\r\n-ERR\r\n:12345\r\n$-1\r\n";

    assert_set_and_get_roundtrip(key, val).await;
}

// =========================================================================
// 5. UTF-8 Multi-Byte Text (Thai, Japanese, Emojis)
// =========================================================================

#[tokio::test]
async fn test_multibyte_utf8_text() {
    let key = "ข้อความภาษาไทย".as_bytes();
    let val = "こんにちは世界！ 🚀🔥 Antigravity Micro-Redis รองรับภาษาไทย 100%".as_bytes();

    assert_set_and_get_roundtrip(key, val).await;
}

// =========================================================================
// 6. Empty Payloads (0 Bytes)
// =========================================================================

#[tokio::test]
async fn test_empty_value_roundtrip() {
    let key = b"empty_value_key";
    let empty_val = b"";

    assert_set_and_get_roundtrip(key, empty_val).await;
}

#[tokio::test]
async fn test_empty_key_roundtrip() {
    let empty_key = b"";
    let val = b"value_for_empty_key";

    assert_set_and_get_roundtrip(empty_key, val).await;
}

// =========================================================================
// 7. Large Data Chunk Roundtrip (64 KB & 512 KB)
// =========================================================================

#[tokio::test]
async fn test_large_byte_payload_roundtrip() {
    let large_val: Vec<u8> = (0..65536).map(|i| (i % 256) as u8).collect();
    let key = b"large_payload_64k";

    assert_set_and_get_roundtrip(key, &large_val).await;
}

// =========================================================================
// 8. Overwrite Updates Value Cleanly
// =========================================================================

#[tokio::test]
async fn test_overwrite_bytes_cleanly() {
    let db = Db::new();
    let mut current_db = 0;
    let key = b"overwrite_target";

    let val1 = b"longer_initial_value_with_extra_padding_bytes";
    let set1 = encode_resp_command(&[b"SET", key, val1]);
    run_wire_command(&set1, &db, &mut current_db).await.unwrap();

    let get1 = encode_resp_command(&[b"GET", key]);
    let resp1 = run_wire_command(&get1, &db, &mut current_db).await.unwrap();
    assert_eq!(resp1, Frame::Bulk(Bytes::from_static(val1)));

    let val2 = b"short";
    let set2 = encode_resp_command(&[b"SET", key, val2]);
    run_wire_command(&set2, &db, &mut current_db).await.unwrap();

    let get2 = encode_resp_command(&[b"GET", key]);
    let resp2 = run_wire_command(&get2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Bulk(Bytes::from_static(val2)));
}

// =========================================================================
// 9. Diverse Types Representation (Integers, Floats, Booleans, JSON)
// =========================================================================

#[tokio::test]
async fn test_key_a_with_integer_value_100() {
    let key = b"A";
    let val = b"100";

    assert_set_and_get_roundtrip(key, val).await;
}

#[tokio::test]
async fn test_key_100_with_float_value_20_93() {
    let key = b"100";
    let val = b"20.93";

    assert_set_and_get_roundtrip(key, val).await;
}

#[tokio::test]
async fn test_multiple_data_type_representations() {
    let test_cases: Vec<(&[u8], &[u8])> = vec![
        (b"key:int:positive", b"100"),
        (b"key:int:negative", b"-42"),
        (b"key:int:zero", b"0"),
        (b"key:int:max_u64", b"18446744073709551615"),
        (b"key:float:price", b"20.93"),
        (b"key:float:pi", b"3.141592653589793"),
        (b"key:float:scientific", b"1e-5"),
        (b"key:float:negative", b"-0.0075"),
        (b"key:bool:true", b"true"),
        (b"key:bool:false", b"false"),
        (b"key:json:payload", b"{\"user_id\":100,\"balance\":20.93,\"is_active\":true,\"roles\":[\"admin\",\"editor\"]}"),
        (b"key:iso:timestamp", b"2026-10-26T01:02:52+07:00"),
        (b"100", b"A"),
        (b"3.14", b"2.718"),
    ];

    let db = Db::new();
    let mut current_db = 0;

    for (k, v) in test_cases {
        let set_wire = encode_resp_command(&[b"SET", k, v]);
        let set_resp = run_wire_command(&set_wire, &db, &mut current_db)
            .await
            .expect("SET failed");
        assert_eq!(set_resp, Frame::Simple("OK".to_string()));

        let get_wire = encode_resp_command(&[b"GET", k]);
        let get_resp = run_wire_command(&get_wire, &db, &mut current_db)
            .await
            .expect("GET failed");

        assert_eq!(
            get_resp,
            Frame::Bulk(Bytes::copy_from_slice(v)),
            "Failed roundtrip for key: {:?}",
            String::from_utf8_lossy(k)
        );
    }
}
