use std::{
    collections::{HashMap, VecDeque, vec_deque},
    io::{Read, Write},
    net::TcpStream,
    process,
    sync::Arc,
    time::Instant,
};

use std::sync::Mutex;

use crate::{
    Entry, RedisValue,
    resp::{format_bulk_string, format_simple_string, null_bulk_string, parse_input, resp_integer},
};

pub fn handle_connection(mut stream: TcpStream, map: Arc<Mutex<HashMap<String, Entry>>>) {
    let mut buf = [0; 512];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let input = String::from_utf8_lossy(&buf[..n]);
                let parts: Vec<&str> = parse_input(&input);
                println!("Received: {:?}", parts);
                if parts[2] == "ECHO" {
                    let response = format_bulk_string(parts[4]);

                    stream.write_all(response.as_bytes()).unwrap();
                } else if parts[2] == "PING" {
                    let response = format_simple_string("PONG");
                    stream.write_all(response.as_bytes()).unwrap();
                } else if parts[2].to_uppercase() == "SET" {
                    let key = parts[4].to_string();
                    let value = RedisValue::String(parts[6].to_string());
                    let mut map_lock = map.lock().unwrap();
                    let mut expires_at = None;
                    if parts.len() >= 11 {
                        let opt = parts[8].to_uppercase();
                        if opt == "EX" {
                            let seconds: u64 = parts[10].parse().unwrap();
                            expires_at =
                                Some(Instant::now() + std::time::Duration::from_secs(seconds));
                        } else if opt == "PX" {
                            let milliseconds: u64 = parts[10].parse().unwrap();
                            expires_at = Some(
                                Instant::now() + std::time::Duration::from_millis(milliseconds),
                            );
                        }
                    }
                    map_lock.insert(key, Entry { value, expires_at });
                    stream
                        .write_all(format_simple_string("OK").as_bytes())
                        .unwrap();
                } else if parts[2].to_uppercase() == "GET" {
                    let key = parts[4].to_string();
                    let mut map_lock = map.lock().unwrap();
                    // let val = map_lock.get(&key).unwrap();
                    let response = match map_lock.get(&key) {
                        Some(entry) => {
                            if let Some(deadline) = entry.expires_at {
                                //this when expiry is set
                                if Instant::now() > deadline {
                                    map_lock.remove(&key);
                                    null_bulk_string()
                                } else {
                                    match &entry.value {
                                        RedisValue::String(s) => format_bulk_string(s),
                                        _ => null_bulk_string(),
                                    }
                                }
                            } else {
                                //this for no expiry set condition
                                match &entry.value {
                                        RedisValue::String(s) => format_bulk_string(s),
                                        _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                                    }
                            }
                        }
                        None => null_bulk_string(),
                    };
                    // let response = format_bulk_string(val);
                    stream.write_all(response.as_bytes()).unwrap();
                } else if parts[2].to_uppercase() == "RPUSH" {
                    let mut map_lock = map.lock().unwrap();
                    let key = parts[4].to_string();

                    let entry = map_lock.entry(key).or_insert({
                        Entry {
                            value: RedisValue::List(VecDeque::new()),
                            expires_at: None,
                        }
                    });
                    match &mut entry.value {
                        RedisValue::List(list) => {
                            for i in (6..parts.len()).step_by(2) {
                                if !parts[i].is_empty() {
                                    list.push_back(parts[i].to_string());
                                }
                            }
                            let response = resp_integer(list.len() as i64);
                            stream.write_all(response.as_bytes()).unwrap();
                        }
                        _ => {
                            stream.write_all("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".as_bytes()).unwrap();
                            continue;
                        }
                    };
                } else if parts[2].to_uppercase() == "LPUSH" {
                    let mut map_lock = map.lock().unwrap();
                    let key = parts[4].to_string();

                    let entry = map_lock.entry(key).or_insert({
                        Entry {
                            value: RedisValue::List(VecDeque::new()),
                            expires_at: None,
                        }
                    });
                    match &mut entry.value {
                        RedisValue::List(list) => {
                            for i in (6..parts.len()).step_by(2) {
                                if !parts[i].is_empty() {
                                    list.push_front(parts[i].to_string());
                                }
                            }
                            let response = resp_integer(list.len() as i64);
                            stream.write_all(response.as_bytes()).unwrap();
                        }
                        _ => {
                            stream.write_all("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".as_bytes()).unwrap();
                            continue;
                        }
                    };
                } else if parts[2].to_uppercase() == "LRANGE" {
                    let map_lock = map.lock().unwrap();
                    let key = parts[4].to_string();
                    let start_raw = parts[6].parse::<isize>().unwrap_or(0);
                    let end_raw = parts[8].parse::<isize>().unwrap_or(0);
                    let response: String = match map_lock.get(&key) {
                        Some(entry) => {
                            match &entry.value {
                                RedisValue::List(list) => {
                                    let len = list.len() as isize;
                                    let mut start = if start_raw < 0 { len + start_raw } else { start_raw };
                                    let mut stop = if end_raw <0 {len+end_raw} else {end_raw};
                                    if start < 0 { start = 0; }
                                    if start >= len || start > stop {
                                        "*0\r\n".to_string()
                                    } else {
                                        let stop =
                                            if stop >= len { len - 1 } else { stop };
                                         let count = (stop - start + 1) as usize;
                                        let range_items: Vec<&String> = list.iter()
                                                                                    .skip(start as usize)
                                                                                    .take(count)
                                                                                    .collect();
                                        let mut res =
                                            format!("*{}\r\n", range_items.len());
                                        for item in range_items {
                                            res.push_str(&format_bulk_string(item));
                                        }
                                        res // No semicolon: this is the return value of the 'List' arm
                                    }
                                },
                                _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                            }
                        }
                        None => "*0\r\n".to_string(),
                    };
                    stream.write_all(response.as_bytes()).unwrap();
                } else if parts[2].to_uppercase() == "LLEN" {
                    let map_lock = map.lock().unwrap();
                    let key = parts[4];
                    let response: String = match map_lock.get(key) {
                        Some(entry) => match &entry.value {
                            RedisValue::List(x) => {
                                let l = x.len() as i64;
                                resp_integer(l)
                            }
                            _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                        },
                        None => resp_integer(0),
                    };
                    stream.write_all(response.as_bytes()).unwrap();
                } else if parts[2].to_uppercase() == "LPOP" {
                    let mut map_lock = map.lock().unwrap();
                    let key = parts[4];
                    let has_count = parts.len() >= 7;
                    let count = if has_count {
                        parts[6].parse::<usize>().unwrap_or(1)
                    } else {
                        1
                    };
                    let response: String = match map_lock.get_mut(key) {
                        Some(entry) => match &mut entry.value {
                            RedisValue::List(list) =>  {
                                let mut popped= Vec::new();
                                for _ in 0..count{
                                    if let Some(val)=list.pop_front(){
                                        popped.push(val);

                                    }
                                    else{
                                        break;
                                    }

                                }
                                if popped.is_empty() {
                                    null_bulk_string()
                                } else if popped.len() == 1 {
                                    format_bulk_string(&popped[0])
                                } else {
                                    let mut res = format!("*{}\r\n", popped.len());
                                    for item in popped {
                                        res.push_str(&format_bulk_string(&item));
                                    }
                                    res
                                }
                            },
                            _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                        },
                        None => null_bulk_string(),
                    };
                    stream.write_all(response.as_bytes()).unwrap();
                }
            }
            Err(e) => {
                println!("Error: {}", e);
                process::exit(1);
            }
        }
    }
}
