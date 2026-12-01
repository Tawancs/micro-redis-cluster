use bytes::Bytes;
use std::vec::IntoIter;
use tokio::time;

use common::frame::Frame;

use crate::cluster::SharedView;
use crate::db::{Db, BlockingAction};
use crate::db::errors::{ERR_TIMEOUT_NEGATIVE, ERR_TIMEOUT_NOT_FLOAT};

use crate::cmd::redis::{ping, get, set, select, exists, lpush, rpush, lrange, llen, blpop, brpop};
use crate::cmd::internal::{
    freeze as mrc_freeze, import as mrc_import, keycount as mrc_keycount, migrate as mrc_migrate,
    ring as mrc_ring, setring as mrc_setring, unfreeze as mrc_unfreeze,
};

pub enum Command {
    Ping(ping::Ping) ,
    Get(get::Get),
    Set(set::Set),
    Exists(exists::Exists),
    Select(select::Select),
    LPush(lpush::LPush),
    RPush(rpush::RPush),
    LRange(lrange::LRange),
    LLen(llen::LLen),
    BlPop(blpop::BlPop),
    BrPop(brpop::BrPop),
    Unknown(String),
    MrcRing(mrc_ring::MrcRing),
    MrcSetRing(mrc_setring::MrcSetRing),
    MrcKeyCount(mrc_keycount::MrcKeyCount),
    MrcFreeze(mrc_freeze::MrcFreeze),
    MrcUnfreeze(mrc_unfreeze::MrcUnfreeze),
    MrcImport(mrc_import::MrcImport),
    MrcMigrate(mrc_migrate::MrcMigrate),
}

impl Command {
   /// Translates a parsed RESP Frame into an executable Command.
    pub fn from_frame(frame: Frame) -> Result<Command, String> {
        let array = match frame {
            Frame::Array(arr) => arr,
            _ => return Err(Command::protocol_error("expected array frame")),
        };

        let mut iter = array.into_iter();

        let cmd_frame = Self::get_cmd_frame(&mut iter)?;
        // Convert the command name to a UTF-8 string to perform case-insensitive routing.
        let cmd_name = Self::extract_string(cmd_frame)?.to_uppercase();

        match cmd_name.as_str() {
            "PING" => Ok(Command::Ping(ping::Ping::parse(&mut iter)?)),
            "GET" => Ok(Command::Get(get::Get::parse(&mut iter)?)),
            "SET" => Ok(Command::Set(set::Set::parse(&mut iter)?)),
            "EXISTS" => Ok(Command::Exists(exists::Exists::parse(&mut iter)?)),
            "SELECT" => Ok(Command::Select(select::Select::parse(&mut iter)?)),
            "LPUSH" => Ok(Command::LPush(lpush::LPush::parse(&mut iter)?)),
            "RPUSH" => Ok(Command::RPush(rpush::RPush::parse(&mut iter)?)),
            "LRANGE" => Ok(Command::LRange(lrange::LRange::parse(&mut iter)?)),
            "LLEN" => Ok(Command::LLen(llen::LLen::parse(&mut iter)?)),
            "BLPOP" => Ok(Command::BlPop(blpop::BlPop::parse(&mut iter)?)),
            "BRPOP" => Ok(Command::BrPop(brpop::BrPop::parse(&mut iter)?)),
            // Internal cluster commands. The MRC. prefix keeps them apart from real Redis commands.
            "MRC.RING" => Ok(Command::MrcRing(mrc_ring::MrcRing::parse(&mut iter)?)),
            "MRC.SETRING" => Ok(Command::MrcSetRing(mrc_setring::MrcSetRing::parse(&mut iter)?)),
            "MRC.KEYCOUNT" => Ok(Command::MrcKeyCount(mrc_keycount::MrcKeyCount::parse(&mut iter)?)),
            "MRC.FREEZE" => Ok(Command::MrcFreeze(mrc_freeze::MrcFreeze::parse(&mut iter)?)),
            "MRC.UNFREEZE" => Ok(Command::MrcUnfreeze(mrc_unfreeze::MrcUnfreeze::parse(&mut iter)?)),
            "MRC.IMPORT" => Ok(Command::MrcImport(mrc_import::MrcImport::parse(&mut iter)?)),
            "MRC.MIGRATE" => Ok(Command::MrcMigrate(mrc_migrate::MrcMigrate::parse(&mut iter)?)),
            _ => Ok(Command::Unknown(cmd_name)),
        }
    }

    /// Execute the command.
        pub async fn execute(self, db: &Db, view: &SharedView, current_db: &mut usize, is_new_session: bool) -> Frame {
        match self {
            Command::Ping(cmd) => cmd.execute().await,
            Command::Get(cmd) => cmd.execute(db, view, *current_db).await,
            Command::Set(cmd) => cmd.execute(db, view, *current_db).await,
            Command::Exists(cmd) => cmd.execute(db, view, *current_db).await,
            Command::Select(cmd) => cmd.execute(db, current_db, is_new_session).await,
            Command::LPush(cmd) => cmd.execute(db, view, *current_db).await,
            Command::RPush(cmd) => cmd.execute(db, view, *current_db).await,
            Command::LRange(cmd) => cmd.execute(db, view, *current_db).await,
            Command::LLen(cmd) => cmd.execute(db, view, *current_db).await,
            Command::BlPop(cmd) => cmd.execute(db, *current_db).await,
            Command::BrPop(cmd) => cmd.execute(db, *current_db).await,
            Command::MrcRing(cmd) => cmd.execute(view),
            Command::MrcSetRing(cmd) => cmd.execute(db, view),
            Command::MrcKeyCount(cmd) => cmd.execute(db),
            Command::MrcFreeze(cmd) => cmd.execute(db, view),
            Command::MrcUnfreeze(cmd) => cmd.execute(view),
            Command::MrcImport(cmd) => cmd.execute(db, view),
            Command::MrcMigrate(cmd) => cmd.execute(db, view).await,
            Command::Unknown(cmd_name) => Frame::Error(format!("ERR unknown command '{}'", cmd_name)),
        }
    }

    /// Helper: Gets the command frame from the iterator.
    fn get_cmd_frame(iter: &mut IntoIter<Frame>) -> Result<Frame, String> {
        match iter.next() {
            Some(frame) => Ok(frame),
            None => Err(Command::protocol_error("expected command name")),
        }
    }

    /// Helper: Extacts a UTF-8 String. Used ONLY for routing command names.
    pub(crate) fn extract_string(frame: Frame) -> Result<String, String> {
        match frame {
            Frame::Bulk(bytes) => {
                String::from_utf8(bytes.to_vec())
                    .map_err(|_| Command::protocol_error("invalid UTF-8"))
            }
            Frame::Simple(s) => Ok(s),
            _ => Err(Command::protocol_error("expected string payload")),
        }
    }

    /// Helper: Extracts raw Bytes. Used for 100% binary-safe keys and values.
    pub(crate) fn extract_bytes(frame: Frame) -> Result<Bytes, String> {
        match frame {
            Frame::Bulk(bytes) => Ok(bytes),
            _ => Err(Command::protocol_error("expected bulk string")),
        }
    }

    pub fn is_exempt_from_session_lock(&self) -> bool {
        match self {
            Command::Ping(_) => true,
            Command::Unknown(name) => matches!(name.as_str(), "COMMAND" | "HELLO" | "CLIENT" | "INFO"),
            _ => false,
        }
    }

    /// Helper: Requires an argument to be present and applies an extraction function.
    pub(crate) fn require_arg<F, T>(
        iter: &mut IntoIter<Frame>,
        cmd: &str,
        extractor: F,
    ) -> Result<T, String> where F: Fn(Frame) -> Result<T, String>,
    {
        match iter.next() {
            Some(frame) => extractor(frame),
            None => Err(Command::wrong_args(cmd)),
        }
    }

    fn protocol_error(msg: &str) -> String {
        format!("ERR Protocol error: {}", msg)
    }

    fn exceed_max_args(cmd: &str, max: usize) -> String {
        format!("ERR max {} arguments allowed for {}", max, cmd.to_uppercase())
    }

    pub(crate) fn wrong_args(cmd: &str) -> String {
        format!("ERR wrong number of arguments for '{}' command", cmd.to_lowercase())
    }

    pub(crate) fn collect_remaining_args(iter: &mut IntoIter<Frame>) -> Result<Vec<Bytes>, String> {
        iter.map(Self::extract_bytes).collect()
    }
    /// Extracts and validates keys and the timeout for BLPOP/BRPOP.
    pub(crate) fn parse_blocking_pop_args(
        mut args: Vec<Bytes>,
        cmd_name: &str,
    ) -> Result<(Vec<Bytes>, f64), String> {
        // Command requires at least 1 key and 1 timeout argument
        if args.len() < 2 {
            return Err(Command::wrong_args(cmd_name));
        }
        
        // Strict limit implementation: 5 keys + 1 timeout = 6 args max
        if args.len() > 6 {
            return Err(Command::exceed_max_args(cmd_name, 5));
        }

        let timeout_bytes = args.pop().unwrap();
        let timeout_str = String::from_utf8_lossy(&timeout_bytes);
        
        let timeout: f64 = timeout_str
            .parse()
            .map_err(|_| ERR_TIMEOUT_NOT_FLOAT.to_string())?;

        if timeout < 0.0 {
            return Err(ERR_TIMEOUT_NEGATIVE.to_string());
        }

        Ok((args, timeout))
    }

    /// Executes the blocking action and formats the RESP reply
    pub(crate) async fn execute_blocking_pop(action: BlockingAction, timeout: f64) -> Frame {
        let result = match action {
            BlockingAction::Immediate(key, val) => Some((key, val)),
            BlockingAction::Wait(rx) => {
                if timeout > 0.0 {
                    let duration = time::Duration::from_secs_f64(timeout);
                    time::timeout(duration, rx).await.ok().and_then(|r| r.ok())
                } else {
                    rx.await.ok()
                }
            }
        };

        match result {
            Some((key, val)) => Frame::Array(vec![
                Frame::Bulk(key),
                Frame::Bulk(val),
            ]),
            None => Frame::NullArray, // Timeout hit without receiving data
        }
    }

}