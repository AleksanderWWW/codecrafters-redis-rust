use std::{collections::HashMap, slice::Iter};

use crate::entry::EntryType;
use crate::errors::{ParsingError, ParsingErrorKind};
use crate::log::info;
use crate::stream::{StreamEntry, StreamId};

use crate::{AUTO_SENTINEL, MAX_ID_SENTINEL};

#[derive(Debug)]
pub enum Op {
    Ping,
    Echo(String),
    Get(String),
    Set(String, EntryType, Option<u128>),
    RPush(String, Vec<String>),
    LPush(String, Vec<String>),
    LRange(String, i32, i32),
    Llen(String),
    Lpop(String, Option<u64>),
    Blpop(String, f64),
    Type(String),
    XAdd(String, StreamEntry),
    Xrange(String, StreamId, StreamId),
    Xread(Vec<StreamKeyIdPair>, Option<u64>),
    Incr(String),
    Multi,
    Exec,
    Discard,
    Watch(Vec<String>),
    Unwatch,
    Info(Option<String>),
    Replconf,
    Psync,
}

#[derive(Debug)]
pub struct StreamKeyIdPair {
    pub key: String,
    pub id: StreamId,
}

const MAX_ARGS: usize = 10_000;

pub fn parse(req: &[u8]) -> Result<Op, ParsingError> {
    let mut ri = req.iter();

    // first byte
    match ri.next() {
        Some(val) => {
            if *val != b'*' {
                return Err(ParsingError::new(
                    ParsingErrorKind::MalformedMessageError,
                    format!("message must start with '*', got '{}'", *val),
                ));
            }
        }
        None => {
            return Err(ParsingError::new(
                ParsingErrorKind::MalformedMessageError,
                String::from("message too short"),
            ));
        }
    };

    let num_args = get_num_bytes(&mut ri);
    if num_args == 0 {
        return Err(ParsingError::new(
            ParsingErrorKind::MalformedMessageError,
            String::from("message too short"),
        ));
    }

    if num_args > MAX_ARGS {
        return Err(ParsingError::new(
            ParsingErrorKind::ArgumentError,
            String::from("too many arguments"),
        ));
    }

    let mut args: Vec<String> = Vec::with_capacity(num_args);
    for _ in 0..num_args {
        args.push(parse_bulk_string(&mut ri)?)
    }

    info(&format!("{:?}", args));

    match args[0].to_ascii_lowercase().as_str() {
        "ping" => Ok(Op::Ping),
        "echo" => {
            if args.len() < 2 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let msg = args[1].clone();
                Ok(Op::Echo(msg))
            }
        }
        "get" => {
            if args.len() < 2 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                Ok(Op::Get(key))
            }
        }
        "set" => {
            if args.len() < 3 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let (key, val) = (args[1].clone(), args[2].clone());
                let mut ttl: Option<u128> = None;
                if args.len() == 5 && args[3].to_ascii_lowercase() == "px" {
                    ttl = match args[4].trim().parse::<u128>() {
                        Err(_) => None,
                        Ok(val) => Some(val),
                    };
                }

                let entry = match val.trim().parse::<i64>() {
                    Ok(new_val) => EntryType::Int(new_val),
                    Err(_) => EntryType::Str(val),
                };

                Ok(Op::Set(key, entry, ttl))
            }
        }
        "rpush" => {
            if args.len() < 3 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                let mut res: Vec<String> = vec![];

                for elem in args[2..].iter() {
                    res.push(elem.to_string());
                }
                Ok(Op::RPush(key, res))
            }
        }
        "lpush" => {
            if args.len() < 3 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                let mut res: Vec<String> = vec![];

                for elem in args[2..].iter() {
                    res.push(elem.to_string());
                }
                Ok(Op::LPush(key, res))
            }
        }
        "lrange" => {
            if args.len() < 4 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();

                let start = match args[2].trim().parse::<i32>() {
                    Err(err) => {
                        return Err(ParsingError::new(
                            ParsingErrorKind::ArgumentError,
                            format!("failed to convert argument to i32: {:?}", err),
                        ));
                    }
                    Ok(val) => Some(val),
                };

                let stop = match args[3].trim().parse::<i32>() {
                    Err(err) => {
                        return Err(ParsingError::new(
                            ParsingErrorKind::ArgumentError,
                            format!("failed to convert argument to i32: {:?}", err),
                        ));
                    }
                    Ok(val) => Some(val),
                };

                Ok(Op::LRange(key, start.unwrap(), stop.unwrap()))
            }
        }
        "llen" => {
            if args.len() < 2 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                Ok(Op::Llen(key))
            }
        }
        "lpop" => {
            if args.len() < 2 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                if args.len() == 3 {
                    let n = match args[2].trim().parse::<u64>() {
                        Err(err) => {
                            return Err(ParsingError::new(
                                ParsingErrorKind::ArgumentError,
                                format!("failed to convert argument to i32: {:?}", err),
                            ));
                        }
                        Ok(val) => val,
                    };
                    Ok(Op::Lpop(key, Some(n)))
                } else {
                    Ok(Op::Lpop(key, None))
                }
            }
        }
        "blpop" => {
            if args.len() < 3 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                let timeout = match args[2].trim().parse::<f64>() {
                    Err(err) => {
                        return Err(ParsingError::new(
                            ParsingErrorKind::ArgumentError,
                            format!("failed to convert argument to i32: {:?}", err),
                        ));
                    }
                    Ok(val) => val,
                };

                Ok(Op::Blpop(key, timeout))
            }
        }
        "type" => {
            if args.len() < 2 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                Ok(Op::Type(key))
            }
        }
        "xadd" => {
            if args.len() < 3 {
                Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ))
            } else {
                let key = args[1].clone();
                let id = args[2].clone();
                let mut data: HashMap<String, String> = HashMap::new();
                let mut curr_key = "";
                for i in args.iter().skip(3) {
                    if curr_key == "" {
                        curr_key = &i;
                        data.insert(curr_key.to_string(), String::from(""));
                    } else {
                        data.insert(curr_key.to_string(), String::from(i));
                        curr_key = "";
                    }
                }

                if id == "*" {
                    return Ok(Op::XAdd(
                        key,
                        StreamEntry {
                            entry_id: StreamId {
                                milisecond_time: AUTO_SENTINEL,
                                serial_num: AUTO_SENTINEL,
                            },
                            data,
                        },
                    ));
                }

                let parts: Vec<&str> = id.split("-").collect();

                let mili_time = match parts[0].trim().parse::<u64>() {
                    Ok(val) => val,
                    Err(_) => {
                        return Err(ParsingError::new(
                            ParsingErrorKind::ArgumentError,
                            String::from("could not parse milisecond time from ID"),
                        ));
                    }
                };

                let seq: u64;
                if parts[1].trim() == "*" {
                    seq = AUTO_SENTINEL;
                } else {
                    seq = match parts[1].trim().parse::<u64>() {
                        Ok(val) => val,
                        Err(err) => {
                            return Err(ParsingError::new(
                                ParsingErrorKind::ArgumentError,
                                format!("failed to convert argument to i32: {:?}", err),
                            ));
                        }
                    };
                }

                Ok(Op::XAdd(
                    key,
                    StreamEntry {
                        entry_id: StreamId {
                            milisecond_time: mili_time,
                            serial_num: seq,
                        },
                        data,
                    },
                ))
            }
        }
        "xrange" => {
            if args.len() < 4 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ));
            }
            let key = args[1].clone();
            let start_id = args[2].clone();
            let stop_id = args[3].clone();

            let start = parse_xrange_start(start_id)?;
            let stop = parse_xrange_stop(stop_id)?;

            Ok(Op::Xrange(key, start, stop))
        }
        "xread" => {
            if args.len() < 4 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ));
            }
            let is_blocking_call = args[1].to_ascii_lowercase() == "block";

            let offset = if is_blocking_call { 4 } else { 2 };

            let num_pairs: usize = (args.len() - offset) / 2;
            let mut res: Vec<StreamKeyIdPair> = Vec::with_capacity(num_pairs);

            for i in 0..num_pairs {
                res.push(StreamKeyIdPair {
                    key: args[offset + i].clone(),
                    id: parse_xrange_start(args[offset + i + num_pairs].clone())?,
                });
            }

            if is_blocking_call {
                match args[2].clone().trim().parse::<u64>() {
                    Ok(milis) => return Ok(Op::Xread(res, Some(milis))),
                    Err(err) => {
                        return Err(ParsingError::new(
                            ParsingErrorKind::ArgumentError,
                            format!("failed to convert argument to u64: {:?}", err),
                        ));
                    }
                }
            }

            Ok(Op::Xread(res, None))
        }
        "incr" => {
            if args.len() < 2 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("not enough arguments"),
                ));
            }

            let key = args[1].clone();
            Ok(Op::Incr(key))
        }
        "multi" => {
            if args.len() != 1 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("MULTI command should not have arguments"),
                ));
            };

            Ok(Op::Multi)
        }
        "exec" => {
            if args.len() != 1 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("EXEC command should not have arguments"),
                ));
            };

            Ok(Op::Exec)
        }
        "discard" => {
            if args.len() != 1 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("DISCARD command should not have arguments"),
                ));
            };

            Ok(Op::Discard)
        }
        "watch" => {
            if args.len() < 2 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    format!(
                        "WATCH requires at least one argument, but {} were given",
                        args.len() - 1
                    ),
                ));
            }
            let mut keys: Vec<String> = vec![];
            for (idx, key) in args.iter().enumerate() {
                if idx == 0 {
                    continue;
                }

                keys.push(key.clone());
            }
            Ok(Op::Watch(keys))
        }
        "unwatch" => {
            if args.len() != 1 {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    format!("UNWATCH accepts no arguments"),
                ));
            }

            Ok(Op::Unwatch)
        }
        "info" => {
            if args.len() > 1 {
                Ok(Op::Info(Some(args[1].clone())))
            } else {
                Ok(Op::Info(None))
            }
        }
        "replconf" => Ok(Op::Replconf),
        "psync" => Ok(Op::Psync),
        _ => {
            return Err(ParsingError::new(
                ParsingErrorKind::MalformedMessageError,
                String::from("unrecoginsed command"),
            ));
        }
    }
}

fn parse_xrange_start(start_id: String) -> Result<StreamId, ParsingError> {
    if start_id == "-" {
        return Ok(StreamId {
            milisecond_time: 0,
            serial_num: 1,
        });
    }

    if start_id == "$" {
        return Ok(StreamId {
            milisecond_time: MAX_ID_SENTINEL,
            serial_num: MAX_ID_SENTINEL,
        });
    }

    let parts: Vec<&str> = start_id.split("-").collect();
    let start: StreamId = {
        let mili_time = match parts[0].trim().parse::<u64>() {
            Ok(val) => val,
            Err(_) => {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("could not parse milisecond time from ID"),
                ));
            }
        };
        if parts.len() == 1 {
            StreamId {
                milisecond_time: mili_time,
                serial_num: 0,
            }
        } else {
            let seq = match parts[1].trim().parse::<u64>() {
                Ok(val) => val,
                Err(_) => {
                    return Err(ParsingError::new(
                        ParsingErrorKind::ArgumentError,
                        String::from("could not parse sequence number from ID"),
                    ));
                }
            };
            StreamId {
                milisecond_time: mili_time,
                serial_num: seq,
            }
        }
    };
    Ok(start)
}

fn parse_xrange_stop(stop_id: String) -> Result<StreamId, ParsingError> {
    if stop_id == "+" {
        return Ok(StreamId {
            milisecond_time: AUTO_SENTINEL,
            serial_num: AUTO_SENTINEL,
        });
    }
    let parts: Vec<&str> = stop_id.split("-").collect();
    let stop: StreamId = {
        let mili_time = match parts[0].trim().parse::<u64>() {
            Ok(val) => val,
            Err(_) => {
                return Err(ParsingError::new(
                    ParsingErrorKind::ArgumentError,
                    String::from("could not parse milisecond time from ID"),
                ));
            }
        };
        if parts.len() == 1 {
            StreamId {
                milisecond_time: mili_time,
                serial_num: AUTO_SENTINEL,
            }
        } else {
            let seq = match parts[1].trim().parse::<u64>() {
                Ok(val) => val,
                Err(_) => {
                    return Err(ParsingError::new(
                        ParsingErrorKind::ArgumentError,
                        String::from("could not parse milisecond time from ID"),
                    ));
                }
            };
            StreamId {
                milisecond_time: mili_time,
                serial_num: seq,
            }
        }
    };
    Ok(stop)
}

fn get_num_bytes(ri: &mut Iter<'_, u8>) -> usize {
    let mut num_bytes: usize = 0;
    loop {
        match ri.next() {
            None => return 0,
            Some(&val) => {
                if val == b'\r' {
                    continue;
                }
                if val == b'\n' {
                    break;
                }

                if val.is_ascii_digit() {
                    num_bytes = num_bytes * 10 + (val - b'0') as usize;
                }
            }
        }
    }

    num_bytes
}

fn parse_bulk_string(ri: &mut Iter<'_, u8>) -> Result<String, ParsingError> {
    match ri.next() {
        Some(&b'$') => {}
        _ => {
            return Err(ParsingError::new(
                ParsingErrorKind::MalformedMessageError,
                format!("failed to parse bulk string - expected '$' not found"),
            ));
        }
    }

    let num_bytes = get_num_bytes(ri);
    if num_bytes == 0 {
        return Err(ParsingError::new(
            ParsingErrorKind::MalformedMessageError,
            format!("failed to parse bulk string- message too short"),
        ));
    };

    let mut s: Vec<u8> = Vec::with_capacity(num_bytes);
    for _ in 0..num_bytes {
        match ri.next() {
            None => {
                return Err(ParsingError::new(
                    ParsingErrorKind::MalformedMessageError,
                    format!("failed to parse bulk string- message too short"),
                ));
            }
            Some(&val) => s.push(val),
        }
    }

    // consume the last \r\n
    match (ri.next(), ri.next()) {
        (Some(&b'\r'), Some(&b'\n')) => {}
        _ => {
            return Err(ParsingError::new(
                ParsingErrorKind::MalformedMessageError,
                format!("invalid message: missing trailing CRLF"),
            ));
        }
    }

    String::from_utf8(s).map_err(|err| {
        ParsingError::new(
            ParsingErrorKind::MalformedMessageError,
            format!("failed to parse bulk string: {}", err),
        )
    })
}
