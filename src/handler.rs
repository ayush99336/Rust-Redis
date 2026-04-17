use std::{
    collections::{HashMap, VecDeque},
    io::{Read, Write},
    net::TcpStream,
    process,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    Db, Entry, RedisValue,
    resp::{
        format_bulk_string, format_simple_string, null_array, null_bulk_string, parse_input,
        resp_integer,
    },
};

pub fn handle_connection(mut stream: TcpStream, db: Arc<Db>) {
    let mut buf = [0; 512];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let input = String::from_utf8_lossy(&buf[..n]);
                let parts: Vec<&str> = parse_input(&input);
                if parts.len() < 3 {
                    continue;
                }
                println!("Received: {:?}", parts);

                let command = parts[2].to_uppercase();
                match command.as_str() {
                    "ECHO" => {
                        let response = format_bulk_string(parts[4]);
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "PING" => {
                        let response = format_simple_string("PONG");
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "SET" => {
                        let key = parts[4].to_string();
                        let value = RedisValue::String(parts[6].to_string());
                        let mut map_lock = db.map.lock().unwrap();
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
                    }
                    "GET" => {
                        let key = parts[4].to_string();
                        let mut map_lock = db.map.lock().unwrap();
                        let response = match map_lock.get(&key) {
                            Some(entry) => {
                                if let Some(deadline) = entry.expires_at {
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
                                    match &entry.value {
                                        RedisValue::String(s) => format_bulk_string(s),
                                        _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                                    }
                                }
                            }
                            None => null_bulk_string(),
                        };
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "RPUSH" => {
                        let mut map_lock = db.map.lock().unwrap();
                        let key = parts[4].to_string();
                        let entry = map_lock.entry(key).or_insert(Entry {
                            value: RedisValue::List(VecDeque::new()),
                            expires_at: None,
                        });
                        match &mut entry.value {
                            RedisValue::List(list) => {
                                for i in (6..parts.len()).step_by(2) {
                                    if !parts[i].is_empty() {
                                        list.push_back(parts[i].to_string());
                                    }
                                }
                                let len = list.len();
                                db.condvar.notify_all();
                                let response = resp_integer(len as i64);
                                stream.write_all(response.as_bytes()).unwrap();
                            }
                            _ => {
                                stream.write_all(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n").unwrap();
                            }
                        }
                    }
                    "LPUSH" => {
                        let mut map_lock = db.map.lock().unwrap();
                        let key = parts[4].to_string();
                        let entry = map_lock.entry(key).or_insert(Entry {
                            value: RedisValue::List(VecDeque::new()),
                            expires_at: None,
                        });
                        match &mut entry.value {
                            RedisValue::List(list) => {
                                for i in (6..parts.len()).step_by(2) {
                                    if !parts[i].is_empty() {
                                        list.push_front(parts[i].to_string());
                                    }
                                }
                                let len = list.len();
                                db.condvar.notify_all();
                                let response = resp_integer(len as i64);
                                stream.write_all(response.as_bytes()).unwrap();
                            }
                            _ => {
                                stream.write_all(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n").unwrap();
                            }
                        }
                    }
                    "LPOP" => {
                        let mut map_lock = db.map.lock().unwrap();
                        let key = parts[4];
                        let has_count = parts.len() >= 7;
                        let count = if has_count {
                            parts[6].parse::<usize>().unwrap_or(1)
                        } else {
                            1
                        };
                        let response = match map_lock.get_mut(key) {
                            Some(entry) => match &mut entry.value {
                                RedisValue::List(list) => {
                                    let mut popped = Vec::new();
                                    for _ in 0..count {
                                        if let Some(val) = list.pop_front() {
                                            popped.push(val);
                                        } else {
                                            break;
                                        }
                                    }
                                    if popped.is_empty() {
                                        null_bulk_string()
                                    } else if !has_count {
                                        format_bulk_string(&popped[0])
                                    } else {
                                        let mut res = format!("*{}\r\n", popped.len());
                                        for item in popped {
                                            res.push_str(&format_bulk_string(&item));
                                        }
                                        res
                                    }
                                }
                                _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                            },
                            None => null_bulk_string(),
                        };
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "LRANGE" => {
                        let map_lock = db.map.lock().unwrap();
                        let key = parts[4].to_string();
                        let start_raw = parts[6].parse::<isize>().unwrap_or(0);
                        let end_raw = parts[8].parse::<isize>().unwrap_or(0);
                        let response = match map_lock.get(&key) {
                            Some(entry) => match &entry.value {
                                RedisValue::List(list) => {
                                    let len = list.len() as isize;
                                    let mut start = if start_raw < 0 { len + start_raw } else { start_raw };
                                    let mut stop = if end_raw < 0 { len + end_raw } else { end_raw };
                                    if start < 0 { start = 0; }
                                    if start >= len || start > stop {
                                        "*0\r\n".to_string()
                                    } else {
                                        if stop >= len { stop = len - 1; }
                                        let count = (stop - start + 1) as usize;
                                        let range_items: Vec<&String> = list.iter().skip(start as usize).take(count).collect();
                                        let mut res = format!("*{}\r\n", range_items.len());
                                        for item in range_items {
                                            res.push_str(&format_bulk_string(item));
                                        }
                                        res
                                    }
                                }
                                _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                            },
                            None => "*0\r\n".to_string(),
                        };
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "LLEN" => {
                        let map_lock = db.map.lock().unwrap();
                        let key = parts[4];
                        let response = match map_lock.get(key) {
                            Some(entry) => match &entry.value {
                                RedisValue::List(x) => resp_integer(x.len() as i64),
                                _ => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string(),
                            },
                            None => resp_integer(0),
                        };
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    "BLPOP" => {
                        let key = parts[4].to_string();
                        let mut map_lock = db.map.lock().unwrap();
                        let timeout_val = if parts.len() >= 7 {
                            parts[6].parse::<f64>().unwrap_or(0.0)
                        } else {
                            0.0
                        };

                        let deadline = if timeout_val > 0.0 {
                            Some(Instant::now() + Duration::from_secs_f64(timeout_val))
                        } else {
                            None
                        };
                        let result = loop {
                            let entry = map_lock.entry(key.clone()).or_insert(Entry {
                                value: RedisValue::List(VecDeque::new()),
                                expires_at: None,
                            });

                            if let RedisValue::List(list) = &mut entry.value {
                                if let Some(val) = list.pop_front() {
                                    break Some((key.clone(), val)); // Found an item
                                }
                            }

                            // 2. Handle the waiting logic
                            if let Some(d) = deadline {
                                let now = Instant::now();
                                if now >= d {
                                    break None; // Time is already up
                                }
                                let remaining = d - now;

                                // wait_timeout returns (Lock, WaitTimeoutResult)
                                let (new_lock, timeout_result) =
                                    db.condvar.wait_timeout(map_lock, remaining).unwrap();
                                map_lock = new_lock;

                                if timeout_result.timed_out() {
                                    break None; // Woke up because time ran out
                                }
                            } else {
                                // Timeout was 0, block indefinitely as before
                                map_lock = db.condvar.wait(map_lock).unwrap();
                            }
                        };

                        // 3. Send the response based on the result
                        match result {
                            Some((name, val)) => {
                                let mut res = "*2\r\n".to_string();
                                res.push_str(&format_bulk_string(&name));
                                res.push_str(&format_bulk_string(&val));
                                stream.write_all(res.as_bytes()).unwrap();
                            }
                            None => {
                                stream.write_all(null_array().as_bytes()).unwrap();
                            }
                        }
                    }
                    _ => {
                        let response = "-ERR unknown command\r\n";
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                }
            }
            Err(e) => {
                println!("Error: {}", e);
                break;
            }
        }
    }
}
