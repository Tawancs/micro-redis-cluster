use bytes::Bytes;
use crate::cluster::{NodeView, SharedView};
use crate::cmd::command::Command;
use crate::db::Db;
use common::frame::{Frame, ParseError};
use std::io::Cursor;

/// Helper: A node that owns every key, so these tests only exercise the commands.
fn test_view() -> SharedView {
    NodeView::single_node("test")
}

/// Helper: Parses RESP wire bytes into a Frame, converts to Command, and executes it with default is_new_session = true.
async fn execute_wire_command(wire_bytes: &[u8], db: &Db, current_db: &mut usize) -> Result<Frame, String> {
    execute_wire_command_with_session(wire_bytes, db, current_db, true).await
}

/// Helper: Parses RESP wire bytes into a Frame, converts to Command, and executes it with explicit is_new_session flag.
async fn execute_wire_command_with_session(
    wire_bytes: &[u8],
    db: &Db,
    current_db: &mut usize,
    is_new_session: bool,
) -> Result<Frame, String> {
    let mut cursor = Cursor::new(wire_bytes);
    let frame = Frame::parse(&mut cursor)
        .map_err(|e| format!("Frame parse error: {:?}", e))?;
    let command = Command::from_frame(frame)?;
    Ok(command.execute(db, &test_view(), current_db, is_new_session).await)
}

// ==========================================
// PING Command Tests
// ==========================================

#[tokio::test]
async fn test_ping_raw_crlf_does_not_work_in_resp() {
    let mut cursor = Cursor::new(&b"PING\r\n"[..]);
    let parse_result = Frame::parse(&mut cursor);

    assert_eq!(
        parse_result,
        Err(ParseError::Malformed("Unknown RESP type byte".to_string())),
        "Raw PING\\r\\n should fail Frame::parse because 'P' is not a valid RESP prefix byte"
    );
}

#[tokio::test]
async fn test_ping_simple_string_frame_rejected_by_command() {
    let mut cursor = Cursor::new(&b"+PING\r\n"[..]);
    let frame = Frame::parse(&mut cursor).expect("should parse as Frame::Simple");
    let cmd_result = Command::from_frame(frame);

    assert_eq!(
        cmd_result.err(),
        Some("ERR Protocol error: expected array frame".to_string())
    );
}

#[tokio::test]
async fn test_ping_resp_no_args() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$4\r\nPING\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();

    assert_eq!(resp, Frame::Simple("PONG".to_string()));
}

#[tokio::test]
async fn test_ping_resp_with_message() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*2\r\n$4\r\nPING\r\n$11\r\nhello world\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();

    assert_eq!(resp, Frame::Bulk(Bytes::from("hello world")));
}

#[tokio::test]
async fn test_ping_case_insensitive() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$4\r\nping\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Simple("PONG".to_string()));

    let wire2 = b"*1\r\n$4\r\nPiNg\r\n";
    let resp2 = execute_wire_command(wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Simple("PONG".to_string()));
}

// ==========================================
// SET & GET Command Tests
// ==========================================

#[tokio::test]
async fn test_set_and_get() {
    let db = Db::new();
    let mut current_db = 0;

    let set_wire = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n";
    let set_resp = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(set_resp, Frame::Simple("OK".to_string()));

    let get_wire = b"*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n";
    let get_resp = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Bulk(Bytes::from("myvalue")));
}

#[tokio::test]
async fn test_get_nonexistent_key() {
    let db = Db::new();
    let mut current_db = 0;

    let get_wire = b"*2\r\n$3\r\nGET\r\n$12\r\nkey_not_here\r\n";
    let get_resp = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Null);
}

#[tokio::test]
async fn test_set_binary_safety() {
    let db = Db::new();
    let mut current_db = 0;
    let shared_view = test_view();

    let bin_key = Bytes::from_static(&[0x00, 0x01, 0xFF, 0xFE]);
    let bin_val = Bytes::from_static(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00]);

    let frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from("SET")),
        Frame::Bulk(bin_key.clone()),
        Frame::Bulk(bin_val.clone()),
    ]);
    let cmd = Command::from_frame(frame).unwrap();
    let resp = cmd.execute(&db, &shared_view, &mut current_db, true).await;
    assert_eq!(resp, Frame::Simple("OK".to_string()));

    let get_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from("GET")),
        Frame::Bulk(bin_key),
    ]);
    let get_cmd = Command::from_frame(get_frame).unwrap();
    let get_resp = get_cmd.execute(&db, &shared_view, &mut current_db, true).await;
    assert_eq!(get_resp, Frame::Bulk(bin_val));
}

#[tokio::test]
async fn test_set_and_get_missing_args() {
    let db = Db::new();
    let mut current_db = 0;

    let set_wire = b"*2\r\n$3\r\nSET\r\n$3\r\nfoo\r\n";
    let err = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'set' command");

    let get_wire = b"*1\r\n$3\r\nGET\r\n";
    let err2 = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err2, "ERR wrong number of arguments for 'get' command");
}

// ==========================================
// EXISTS Command Tests
// ==========================================

#[tokio::test]
async fn test_exists_command() {
    let db = Db::new();
    let mut current_db = 0;

    let exists_wire1 = b"*2\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n";
    let resp1 = execute_wire_command(exists_wire1, &db, &mut current_db).await.unwrap();
    assert_eq!(resp1, Frame::Integer(0));

    let set1 = b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n";
    execute_wire_command(set1, &db, &mut current_db).await.unwrap();
    let set2 = b"*3\r\n$3\r\nSET\r\n$2\r\nk2\r\n$2\r\nv2\r\n";
    execute_wire_command(set2, &db, &mut current_db).await.unwrap();

    let exists_wire2 = b"*2\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n";
    let resp2 = execute_wire_command(exists_wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Integer(1));

    let exists_multi = b"*4\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\nk3\r\n";
    let resp3 = execute_wire_command(exists_multi, &db, &mut current_db).await.unwrap();
    assert_eq!(resp3, Frame::Integer(2));
}

#[tokio::test]
async fn test_exists_missing_arg() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$6\r\nEXISTS\r\n";
    let err = execute_wire_command(wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'exists' command");
}

// ==========================================
// SELECT Command & Database Isolation Tests
// ==========================================

#[tokio::test]
async fn test_select_and_isolation() {
    let db = Db::new();
    let mut current_db = 0;

    let set_db0 = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$7\r\ndb0_val\r\n";
    execute_wire_command(set_db0, &db, &mut current_db).await.unwrap();

    let select_1 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n";
    let sel_resp = execute_wire_command(select_1, &db, &mut current_db).await.unwrap();
    assert_eq!(sel_resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 1);

    let get_db1 = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
    let get_resp = execute_wire_command(get_db1, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Null);

    let set_db1 = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$7\r\ndb1_val\r\n";
    execute_wire_command(set_db1, &db, &mut current_db).await.unwrap();

    let select_0 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n";
    execute_wire_command(select_0, &db, &mut current_db).await.unwrap();
    assert_eq!(current_db, 0);

    let get_db0 = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
    let get_resp0 = execute_wire_command(get_db0, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp0, Frame::Bulk(Bytes::from("db0_val")));
}

#[tokio::test]
async fn test_select_boundary_and_errors() {
    let db = Db::new();
    let mut current_db = 0;

    let select_15 = b"*2\r\n$6\r\nSELECT\r\n$2\r\n15\r\n";
    let resp = execute_wire_command(select_15, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 15);

    let select_16 = b"*2\r\n$6\r\nSELECT\r\n$2\r\n16\r\n";
    let resp_err = execute_wire_command(select_16, &db, &mut current_db).await.unwrap();
    assert_eq!(resp_err, Frame::Error("ERR DB index is out of range".to_string()));

    let select_invalid = b"*2\r\n$6\r\nSELECT\r\n$3\r\nabc\r\n";
    let err = execute_wire_command(select_invalid, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR invalid DB index");
}

#[tokio::test]
async fn test_select_rejected_when_not_new_session() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n";
    let resp = execute_wire_command_with_session(wire, &db, &mut current_db, false)
        .await
        .unwrap();

    assert_eq!(
        resp,
        Frame::Error("ERR SELECT command is only allowed at the start of a session".to_string()),
        "SELECT should return an Error frame if it is not a new session"
    );
    assert_eq!(current_db, 0);
}

#[tokio::test]
async fn test_select_session_lifecycle() {
    let db = Db::new();
    let mut current_db = 0;
    let mut is_new_session = true;

    let select_3 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n";
    let resp = execute_wire_command_with_session(select_3, &db, &mut current_db, is_new_session)
        .await
        .unwrap();
    assert_eq!(resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 3);

    is_new_session = false;

    let select_5 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n5\r\n";
    let resp_after = execute_wire_command_with_session(select_5, &db, &mut current_db, is_new_session)
        .await
        .unwrap();
    assert_eq!(
        resp_after,
        Frame::Error("ERR SELECT command is only allowed at the start of a session".to_string())
    );
    assert_eq!(current_db, 3);
}

// ==========================================
// Unknown Command Tests
// ==========================================

#[tokio::test]
async fn test_unknown_command() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$7\r\nUNKNOWN\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Error("ERR unknown command 'UNKNOWN'".to_string()));
}

#[tokio::test]
async fn test_set_rejects_extra_arguments() {
    let db = Db::new();
    let mut current_db = 0;

    let set_wire = b"*5\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n$2\r\nEX\r\n$2\r\n10\r\n";
    let err = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'set' command");
}

// ==========================================
// LPUSH & RPUSH Command Tests
// ==========================================

fn get_list_elements(db: &Db, db_index: usize, key: &[u8]) -> Option<Vec<Bytes>> {
    let namespace = db.lock_namespace(db_index);
    match namespace.entries.get(key) {
        Some(crate::db::RedisValue::List(list)) => Some(list.iter().cloned().collect()),
        _ => None,
    }
}

#[tokio::test]
async fn test_lpush_single_and_multiple() {
    let db = Db::new();
    let mut current_db = 0;

    let wire1 = b"*3\r\n$5\r\nLPUSH\r\n$5\r\nlist1\r\n$4\r\nval1\r\n";
    let resp1 = execute_wire_command(wire1, &db, &mut current_db).await.unwrap();
    assert_eq!(resp1, Frame::Integer(1));

    let wire2 = b"*4\r\n$5\r\nLPUSH\r\n$5\r\nlist1\r\n$4\r\nval2\r\n$4\r\nval3\r\n";
    let resp2 = execute_wire_command(wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Integer(3));

    let elements = get_list_elements(&db, 0, b"list1").unwrap();
    assert_eq!(
        elements,
        vec![
            Bytes::from_static(b"val3"),
            Bytes::from_static(b"val2"),
            Bytes::from_static(b"val1"),
        ]
    );
}

#[tokio::test]
async fn test_rpush_single_and_multiple() {
    let db = Db::new();
    let mut current_db = 0;

    let wire1 = b"*3\r\n$5\r\nRPUSH\r\n$5\r\nrlist\r\n$1\r\na\r\n";
    let resp1 = execute_wire_command(wire1, &db, &mut current_db).await.unwrap();
    assert_eq!(resp1, Frame::Integer(1));

    let wire2 = b"*4\r\n$5\r\nRPUSH\r\n$5\r\nrlist\r\n$1\r\nb\r\n$1\r\nc\r\n";
    let resp2 = execute_wire_command(wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Integer(3));

    let elements = get_list_elements(&db, 0, b"rlist").unwrap();
    assert_eq!(
        elements,
        vec![
            Bytes::from_static(b"a"),
            Bytes::from_static(b"b"),
            Bytes::from_static(b"c"),
        ]
    );
}

#[tokio::test]
async fn test_lpush_and_rpush_missing_args() {
    let db = Db::new();
    let mut current_db = 0;

    let wire_no_args = b"*1\r\n$5\r\nLPUSH\r\n";
    let err = execute_wire_command(wire_no_args, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'lpush' command");

    let wire_key_only = b"*2\r\n$5\r\nLPUSH\r\n$3\r\nkey\r\n";
    let err = execute_wire_command(wire_key_only, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'lpush' command");

    let wire_rpush_no_args = b"*1\r\n$5\r\nRPUSH\r\n";
    let err = execute_wire_command(wire_rpush_no_args, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'rpush' command");

    let wire_rpush_key_only = b"*2\r\n$5\r\nRPUSH\r\n$3\r\nkey\r\n";
    let err = execute_wire_command(wire_rpush_key_only, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'rpush' command");
}

#[tokio::test]
async fn test_lpush_and_rpush_wrongtype_error() {
    let db = Db::new();
    let mut current_db = 0;

    let set_wire = b"*3\r\n$3\r\nSET\r\n$6\r\nmy_str\r\n$7\r\nstr_val\r\n";
    let resp = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Simple("OK".to_string()));

    let lpush_wire = b"*3\r\n$5\r\nLPUSH\r\n$6\r\nmy_str\r\n$4\r\nitem\r\n";
    let lpush_resp = execute_wire_command(lpush_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(
        lpush_resp,
        Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string())
    );

    let rpush_wire = b"*3\r\n$5\r\nRPUSH\r\n$6\r\nmy_str\r\n$4\r\nitem\r\n";
    let rpush_resp = execute_wire_command(rpush_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(
        rpush_resp,
        Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string())
    );
}

// ==========================================
// LRANGE & LLEN Command Tests
// ==========================================

/// Helper: Builds a RESP array of bulk strings, e.g. ["LRANGE", "k", "0", "-1"].
fn resp(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n{}\r\n", a.len(), a).as_bytes());
    }
    out
}

/// Helper: Builds the expected array reply from a list of strings.
fn bulk_array(items: &[&str]) -> Frame {
    Frame::Array(items.iter().map(|s| Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))).collect())
}

#[tokio::test]
async fn test_lrange_indices_and_clamping() {
    let db = Db::new();
    let mut current_db = 0;
    execute_wire_command(&resp(&["RPUSH", "mylist", "a", "b", "c", "d", "e"]), &db, &mut current_db).await.unwrap();

    let cases: &[(&str, &str, &[&str])] = &[
        ("0", "-1", &["a", "b", "c", "d", "e"]), // whole list
        ("0", "0", &["a"]),
        ("1", "3", &["b", "c", "d"]),
        ("-2", "-1", &["d", "e"]),               // negative indices
        ("-100", "1", &["a", "b"]),              // start clamped to 0
        ("3", "100", &["d", "e"]),               // stop clamped to last
        ("3", "1", &[]),                         // start > stop
        ("5", "10", &[]),                        // start past the end
        ("0", "-6", &[]),                        // stop before the start of the list
    ];

    for (start, stop, expected) in cases {
        let reply = execute_wire_command(&resp(&["LRANGE", "mylist", start, stop]), &db, &mut current_db).await.unwrap();
        assert_eq!(reply, bulk_array(expected), "LRANGE mylist {} {}", start, stop);
    }
}

#[tokio::test]
async fn test_lrange_and_llen_missing_key() {
    let db = Db::new();
    let mut current_db = 0;

    let reply = execute_wire_command(&resp(&["LRANGE", "nokey", "0", "-1"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, Frame::Array(vec![]));

    let reply = execute_wire_command(&resp(&["LLEN", "nokey"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, Frame::Integer(0));
}

#[tokio::test]
async fn test_llen_counts_elements() {
    let db = Db::new();
    let mut current_db = 0;
    execute_wire_command(&resp(&["LPUSH", "mylist", "a", "b"]), &db, &mut current_db).await.unwrap();
    execute_wire_command(&resp(&["RPUSH", "mylist", "c"]), &db, &mut current_db).await.unwrap();

    let reply = execute_wire_command(&resp(&["LLEN", "mylist"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, Frame::Integer(3));

    // LPUSH a b puts b in front of a
    let reply = execute_wire_command(&resp(&["LRANGE", "mylist", "0", "-1"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, bulk_array(&["b", "a", "c"]));
}

#[tokio::test]
async fn test_lrange_and_llen_wrongtype() {
    let db = Db::new();
    let mut current_db = 0;
    execute_wire_command(&resp(&["SET", "str", "hello"]), &db, &mut current_db).await.unwrap();
    let wrongtype = Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string());

    let reply = execute_wire_command(&resp(&["LRANGE", "str", "0", "-1"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, wrongtype);

    let reply = execute_wire_command(&resp(&["LLEN", "str"]), &db, &mut current_db).await.unwrap();
    assert_eq!(reply, wrongtype);
}

#[tokio::test]
async fn test_lrange_and_llen_bad_arguments() {
    let db = Db::new();
    let mut current_db = 0;

    let err = execute_wire_command(&resp(&["LRANGE", "k", "0"]), &db, &mut current_db).await.err();
    assert_eq!(err, Some("ERR wrong number of arguments for 'lrange' command".to_string()));

    let err = execute_wire_command(&resp(&["LRANGE", "k", "zero", "1"]), &db, &mut current_db).await.err();
    assert_eq!(err, Some("ERR value is not an integer or out of range".to_string()));

    let err = execute_wire_command(&resp(&["LLEN"]), &db, &mut current_db).await.err();
    assert_eq!(err, Some("ERR wrong number of arguments for 'llen' command".to_string()));

    let err = execute_wire_command(&resp(&["LLEN", "a", "b"]), &db, &mut current_db).await.err();
    assert_eq!(err, Some("ERR wrong number of arguments for 'llen' command".to_string()));
}
