use std::cmp::min;
use std::collections::vec_deque::Iter;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::time::{Duration, Instant, sleep};

use itertools::Itertools;

use tokio::sync::RwLock;

use crate::app_info::AppInfo;
use crate::entry::Entry;
use crate::entry::EntryType;
use crate::log::info;
use crate::parser::{Op, StreamKeyIdPair};
use crate::stream::{
    RespItem, Stream, StreamEntry, StreamId, entry_to_resp_arr, serialize_resp_item,
};
use crate::tx::{TxState, WatchedKey};
use crate::{MAX_ID_SENTINEL, NON_EXISTENT_BEFORE_WATCH_SENTINER};

pub type EntryArc = Arc<RwLock<HashMap<String, Entry>>>;

pub enum ResponseType {
    Text(String),
    Bytes(Vec<u8>),
}

pub async fn handle_ping() -> String {
    make_pong_message()
}

pub async fn handle_echo(val: &str) -> String {
    make_string_message(val)
}

pub async fn handle_set(k: String, v: EntryType, ttl_ms: Option<u128>, value: EntryArc) -> String {
    let entry = match ttl_ms {
        None => Entry::new(v),
        Some(ttl) => Entry::with_ttl(v, ttl),
    };

    {
        let mut db = value.write().await;
        db.insert(k, entry);
    }
    make_ok_message()
}

pub async fn handle_get(k: String, value: EntryArc) -> String {
    let entry = {
        let guard = value.read().await;

        let Some(entry) = guard.get(&k) else {
            return make_empty_message();
        };

        entry.clone()
    };

    if entry.is_expired() {
        {
            info("value present, but expired - removing");
            let mut guard = value.write().await;
            guard.remove(&k);
        }
        return make_empty_message();
    } else {
        match entry.val {
            EntryType::Str(ref val) => return make_bulk_string(&val),
            EntryType::Int(val) => return make_bulk_string(&format!("{}", val)),
            _ => return make_empty_message(),
        };
    }
}

pub enum ArrOpType {
    Left,
    Right,
}

pub async fn handle_push(
    k: String,
    vs: Vec<String>,
    arr_value: EntryArc,
    op_type: ArrOpType,
) -> String {
    let mut db = arr_value.write().await;

    let arr = db
        .entry(k)
        .or_insert_with(|| Entry::new(EntryType::List(VecDeque::default())));

    if arr.is_expired() {
        arr.val = EntryType::List(VecDeque::new());
        arr.expires_at = None;
    }

    if let EntryType::List(ref mut _arr) = arr.val {
        for v in vs.iter() {
            match op_type {
                ArrOpType::Right => _arr.push_back(v.to_string()),
                ArrOpType::Left => _arr.push_front(v.to_string()),
            }
        }
        return make_int_message(_arr.len() as i64);
    } else {
        return make_wrongtype_message();
    }
}

pub async fn handle_lrange(key: String, start: i32, stop: i32, arr_value: EntryArc) -> String {
    let msg = {
        if start_idx_truly_bigger(start, stop) {
            make_empty_range_message()
        } else {
            let db = arr_value.read().await;

            let entry = match db.get(&key) {
                Some(en) => en,
                None => return make_empty_range_message(),
            };

            let arr = match entry.val {
                EntryType::List(ref arr) => arr,
                _ => return make_wrongtype_message(),
            };

            let u_start: usize = match start < 0 {
                true => {
                    let tmp = arr.len() as i32 + start;
                    match usize::try_from(tmp) {
                        Ok(val) => val,
                        Err(_) => 0,
                    }
                }
                false => start as usize,
            };

            let u_stop: usize = match stop < 0 {
                true => {
                    let tmp = arr.len() as i32 + stop;
                    match usize::try_from(tmp) {
                        Ok(val) => val,
                        Err(_) => 0,
                    }
                }
                false => stop as usize,
            };

            let rg: Iter<String> = {
                if arr.len() <= u_start {
                    arr.range(0..0)
                } else {
                    if u_stop >= arr.len() {
                        arr.range(u_start..)
                    } else {
                        arr.range(u_start..u_stop + 1)
                    }
                }
            };

            make_range_message(rg.collect())
        }
    };
    msg
}

fn start_idx_truly_bigger(start: i32, stop: i32) -> bool {
    start > 0 && stop > 0 && start > stop
}

pub async fn handle_llen(k: String, arr_value: EntryArc) -> String {
    let db = arr_value.read().await;

    let Some(entry) = db.get(&k) else {
        return make_int_message(0);
    };

    match entry.val {
        EntryType::List(ref arr) => return make_int_message(arr.len() as i64),
        _ => return make_wrongtype_message(),
    };
}

pub async fn handle_lpop(k: String, n: Option<u64>, arr_value: EntryArc) -> String {
    let mut db = arr_value.write().await;

    let Some(entry) = db.get_mut(&k) else {
        return make_empty_message();
    };

    let EntryType::List(ref mut arr) = entry.val else {
        return make_wrongtype_message();
    };

    let msg = match n {
        None => match arr.pop_front() {
            None => make_empty_message(),
            Some(elem) => make_string_message(&elem),
        },
        Some(n_elems) => do_lpop(n_elems, arr),
    };

    msg
}

fn do_lpop(n_elems: u64, val: &mut VecDeque<String>) -> String {
    let n_to_remove = min(n_elems, val.len() as u64);
    let mut removed_elems: Vec<String> = vec![];

    for _ in 0..n_to_remove {
        match val.pop_front() {
            None => break,
            Some(x) => removed_elems.push(x),
        }
    }

    make_range_message(removed_elems.iter().collect())
}

pub async fn handle_blpop(k: String, timeout: f64, arr_value: EntryArc) -> String {
    let deadline = Instant::now() + Duration::from_millis((timeout * 1000.0) as u64);

    let has_timeout = timeout > 0.0;

    loop {
        let popped_val = {
            let mut db = arr_value.write().await;

            if let Some(entry) = db.get_mut(&k) {
                if let EntryType::List(ref mut arr) = entry.val {
                    arr.pop_front()
                } else {
                    return make_wrongtype_message();
                }
            } else {
                None
            }
        };

        if let Some(elem) = popped_val {
            return make_range_message(vec![&k, &elem]);
        }

        if has_timeout && Instant::now() > deadline {
            return make_null_array_message();
        }
        sleep(std::time::Duration::from_millis(10)).await;
    }
}

pub async fn handle_type(k: String, arr_value: EntryArc) -> String {
    let db = arr_value.read().await;

    let Some(entry) = db.get(&k) else {
        return make_simple_string_message("none");
    };

    match entry.val {
        EntryType::List(_) => return make_simple_string_message("list"),
        EntryType::Str(_) => return make_simple_string_message("string"),
        EntryType::Stream(_) => return make_simple_string_message("stream"),
        EntryType::Int(_) => return make_simple_string_message("int"),
    }
}

pub async fn handle_xadd(k: String, se: StreamEntry, arr_value: EntryArc) -> String {
    let mut db = arr_value.write().await;

    let entry = db
        .entry(k)
        .or_insert_with(|| Entry::new(EntryType::Stream(Stream::new(None))));

    match entry.val {
        EntryType::Stream(ref mut s) => match s.insert(se) {
            Err(e) => return make_error_message(e),
            Ok(pid) => {
                return make_bulk_string(&format!("{}-{}", pid.milisecond_time, pid.serial_num));
            }
        },
        _ => return make_wrongtype_message(),
    }
}

pub async fn handle_xrange(
    k: String,
    start: StreamId,
    stop: StreamId,
    arr_value: EntryArc,
) -> String {
    let db = arr_value.read().await;

    let Some(entry) = db.get(&k) else {
        return make_error_message("key not found");
    };

    match entry.val {
        EntryType::Stream(ref s) => {
            let r: Vec<RespItem> = s
                .range(start, stop)
                .iter()
                .map(|&x| entry_to_resp_arr(x))
                .collect();
            serialize_resp_item(&RespItem::Array(r))
        }
        _ => make_wrongtype_message(),
    }
}

pub async fn handle_xread(
    kips: Vec<StreamKeyIdPair>,
    block_milis: Option<u64>,
    arr_value: EntryArc,
) -> String {
    if let Some(milis) = block_milis {
        let mut elapsed: u64 = 0;
        let mut res = do_handle_xread_single(&kips, &arr_value).await;

        let effective_kips: Vec<StreamKeyIdPair> = if kips[0].id.milisecond_time == MAX_ID_SENTINEL
        {
            let Some(latest_id) = get_latest_entry_id(kips[0].key.clone(), arr_value.clone()).await
            else {
                return make_null_array_message();
            };
            vec![StreamKeyIdPair {
                key: kips[0].key.clone(),
                id: latest_id,
            }]
        } else {
            kips
        };

        while should_keep_blocking(milis, elapsed) {
            if res != serialize_resp_item(&RespItem::Array(vec![])) {
                return res;
            }
            sleep(std::time::Duration::from_millis(10)).await;
            res = do_handle_xread_single(&effective_kips, &arr_value).await;
            elapsed += 10;
        }
        return make_null_array_message();
    } else {
        return do_handle_xread_single(&kips, &arr_value).await;
    }
}

async fn get_latest_entry_id(key: String, arr_value: EntryArc) -> Option<StreamId> {
    let db = arr_value.read().await;

    let Some(entry) = db.get(&key) else {
        return None;
    };

    let EntryType::Stream(s) = entry.val.clone() else {
        return None;
    };

    Some(s.latest_id)
}

fn should_keep_blocking(milis: u64, elapsed: u64) -> bool {
    milis == 0 || milis > elapsed
}

async fn do_handle_xread_single(kips: &Vec<StreamKeyIdPair>, arr_value: &EntryArc) -> String {
    let db = arr_value.read().await;

    let mut res: Vec<RespItem> = Vec::with_capacity(kips.len());

    for kip in kips {
        let Some(entry) = db.get(&kip.key) else {
            continue;
        };

        match entry.val {
            EntryType::Stream(ref s) => {
                let r: Vec<RespItem> = s
                    .read(&kip.id)
                    .iter()
                    .map(|&x| entry_to_resp_arr(x))
                    .collect();
                if r.is_empty() {
                    continue;
                }

                let stream_result =
                    RespItem::Array(vec![RespItem::Bulk(kip.key.clone()), RespItem::Array(r)]);

                res.push(stream_result);
            }
            _ => return make_wrongtype_message(),
        }
    }
    serialize_resp_item(&RespItem::Array(res))
}

pub async fn handle_incr(key: String, arr_value: &EntryArc) -> String {
    let mut db = arr_value.write().await;

    let entry = match db.get_mut(&key) {
        Some(e) => e,
        None => {
            let new_entry = Entry::new(EntryType::Int(0));
            db.insert(key.clone(), new_entry);
            db.get_mut(&key)
                .expect("entry was just inserted, so this should never run")
        }
    };

    match entry.val {
        EntryType::Int(num) => {
            let new_val = num + 1;
            entry.val = EntryType::Int(new_val);
            format!(":{}\r\n", new_val)
        }
        _ => String::from("-ERR value is not an integer or out of range\r\n"),
    }
}

pub async fn handle_multi() -> String {
    make_ok_message()
}

pub async fn handle_exec(tx: &mut TxState, arr_value: &EntryArc) -> String {
    if !tx.is_alive() {
        return make_error_message("EXEC without MULTI");
    }

    for key in tx.get_watched_keys() {
        let Some(current_last_modtime) = get_last_modtime(&key.key, &arr_value).await else {
            if key.last_mod == NON_EXISTENT_BEFORE_WATCH_SENTINER {
                // key didn't exist before transaction and still doesn't - that's fine
                continue;
            }
            // key was deleted in the middle of transaction - counts as modification!
            tx.discard();
            return make_null_array_message();
        };

        if current_last_modtime != key.last_mod {
            // key was modified in the middle of transaction
            tx.discard();
            return make_null_array_message();
        }
    }

    // no key was modified - proceed with executing operations
    tx.exec_all(arr_value).await
}

pub async fn handle_watch(keys: Vec<String>, tx: &mut TxState, arr_value: &EntryArc) -> String {
    if tx.is_alive() {
        return make_error_message("WATCH inside MULTI is not allowed");
    }

    for key in keys {
        let watched_key = if let Some(last_modtime) = get_last_modtime(&key, &arr_value).await {
            WatchedKey {
                key: key,
                last_mod: last_modtime,
            }
        } else {
            WatchedKey {
                key,
                last_mod: NON_EXISTENT_BEFORE_WATCH_SENTINER,
            }
        };

        tx.watch(watched_key);
    }

    make_ok_message()
}

async fn get_last_modtime(key: &str, arr_value: &EntryArc) -> Option<u128> {
    let db = arr_value.read().await;

    let Some(entry) = db.get(key) else {
        return None;
    };

    Some(entry.last_modified)
}

pub async fn handle_err() -> String {
    make_empty_message()
}

fn make_error_message(val: &str) -> String {
    format!("-ERR {}\r\n", val)
}

pub fn make_pong_message() -> String {
    String::from("+PONG\r\n")
}

fn make_string_message(val: &str) -> String {
    format!("${}\r\n{}\r\n", val.len(), val)
}

fn make_simple_string_message(val: &str) -> String {
    format!("+{}\r\n", val)
}

fn make_ok_message() -> String {
    String::from("+OK\r\n")
}

fn make_empty_message() -> String {
    String::from("$-1\r\n")
}

pub fn make_bulk_string(val: &str) -> String {
    format!("${}\r\n{}\r\n", val.len(), val)
}

fn make_int_message(val: i64) -> String {
    format!(":{}\r\n", val)
}

fn make_empty_range_message() -> String {
    format!("*{}\r\n", 0)
}

fn make_range_message(rg: Vec<&String>) -> String {
    let l = rg.len();

    let mut msg = format!("*{}\r\n", l);

    for elem in rg {
        msg = msg + &format!("${}\r\n{}\r\n", elem.len(), elem);
    }

    msg
}

fn make_null_array_message() -> String {
    format!("*{}\r\n", -1)
}

fn make_wrongtype_message() -> String {
    String::from("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
}

pub fn make_array_message(arr: Vec<String>) -> String {
    let mapped = arr.iter().map(|elem| make_bulk_string(elem)).join("");
    format!("*{}\r\n{}", arr.len(), mapped)
}

pub async fn handle_op(
    op: Op,
    data_cl: &EntryArc,
    tx: &mut TxState,
    app_info: &Arc<AppInfo>,
) -> ResponseType {
    match op {
        Op::Multi => {
            info("MULTI");
            tx.begin();
            ResponseType::Text(handle_multi().await)
        }
        Op::Exec => {
            info("EXEC");
            let res = handle_exec(tx, data_cl).await;
            tx.end();
            ResponseType::Text(res)
        }
        Op::Discard => {
            info("DISCARD");
            if !tx.is_alive() {
                return ResponseType::Text(make_error_message("DISCARD without MULTI"));
            }
            tx.discard();
            ResponseType::Text(String::from("+OK\r\n"))
        }
        Op::Watch(keys) => {
            info(&format!("WATCH {:?}", keys));
            ResponseType::Text(handle_watch(keys, tx, data_cl).await)
        }
        Op::Unwatch => {
            info("UNWATCH");
            tx.unwatch();
            ResponseType::Text(make_ok_message())
        }
        Op::Info(area) => {
            let Some(arr) = area else {
                return ResponseType::Text(make_bulk_string("not implemented yet"));
            };
            if arr == String::from("replication") {
                let msg = if app_info.master {
                    make_bulk_string(&format!(
                        "role:master\nmaster_replid:{}\nmaster_repl_offset:0\n",
                        app_info.master_replid
                    ))
                } else {
                    make_bulk_string(&format!(
                        "role:slave\nmaster_host:{}\nmaster_port:{}\n",
                        app_info.master_host, app_info.master_port,
                    ))
                };
                return ResponseType::Text(msg);
            };

            ResponseType::Text(make_bulk_string("not implemented yet"))
        }
        Op::Replconf => ResponseType::Text(make_ok_message()),
        Op::Psync => {
            let rdb = empty_rdb();
            let header = format!(
                "+FULLRESYNC {} 0\r\n${}\r\n",
                "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
                rdb.len(),
            );

            let mut out = Vec::with_capacity(header.len() + rdb.len());
            out.extend_from_slice(header.as_bytes());
            out.extend_from_slice(&rdb);
            ResponseType::Bytes(out)
        }
        other => {
            if tx.is_alive() {
                tx.enqueue(other);
                ResponseType::Text(String::from("+QUEUED\r\n"))
            } else {
                ResponseType::Text(exec_op(other, data_cl).await)
            }
        }
    }
}

pub async fn exec_op(op: Op, data_cl: &EntryArc) -> String {
    match op {
        Op::Ping => {
            info("PING");
            handle_ping().await
        }
        Op::Echo(val) => {
            info(&format!("ECHO {}", val));
            handle_echo(&val).await
        }
        Op::Set(k, v, ttl_ms) => {
            info(&format!("SET {} {:?}", k, v));
            handle_set(k, v, ttl_ms, data_cl.clone()).await
        }
        Op::Get(k) => {
            info(&format!("GET {}", k));
            handle_get(k, data_cl.clone()).await
        }
        Op::RPush(k, vs) => {
            info(&format!("RPUSH {}", k));
            handle_push(k, vs, data_cl.clone(), ArrOpType::Right).await
        }
        Op::LPush(k, vs) => {
            info(&format!("LPUSH {}", k));
            handle_push(k, vs, data_cl.clone(), ArrOpType::Left).await
        }
        Op::LRange(key, start, stop) => {
            info(&format!("LRANGE {} {} {}", key, start, stop));
            handle_lrange(key, start, stop, data_cl.clone()).await
        }
        Op::Llen(k) => {
            info(&format!("LLEN {}", k));
            handle_llen(k, data_cl.clone()).await
        }
        Op::Lpop(k, n) => {
            info(&format!("LPOP {}", k));
            handle_lpop(k, n, data_cl.clone()).await
        }
        Op::Blpop(k, timeout) => {
            info(&format!("BLPOP {} {}", k, timeout));
            handle_blpop(k, timeout, data_cl.clone()).await
        }
        Op::Type(k) => {
            info(&format!("TYPE {}", k));
            handle_type(k, data_cl.clone()).await
        }
        Op::XAdd(k, se) => {
            info(&format!("XADD {} {:?}", k, se));
            handle_xadd(k, se, data_cl.clone()).await
        }
        Op::Xrange(k, start, stop) => {
            info(&format!(
                "XRANGE {} {} {}",
                k,
                start.to_string(),
                stop.to_string()
            ));
            handle_xrange(k, start, stop, data_cl.clone()).await
        }
        Op::Xread(kip, block_milis) => {
            info(&format!("XREAD {:?}", kip));
            handle_xread(kip, block_milis, data_cl.clone()).await
        }
        Op::Incr(key) => {
            info(&format!("INCR {}", key));
            handle_incr(key, &data_cl).await
        }
        _ => handle_ping().await,
    }
}

pub fn make_simple_array_message(results: Vec<String>) -> String {
    let mut out = format!("*{}\r\n", results.len());
    for item in results {
        out.push_str(&item);
    }
    out
}

fn empty_rdb() -> Vec<u8> {
    hex::decode(
        "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2").expect("Decoding failed")
}
