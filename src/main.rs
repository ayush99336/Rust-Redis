#![allow(unused_imports)]
use std::collections::hash_map;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use std::{
    collections::HashMap,
    io::{Read, Write},
    iter::Product,
    net::TcpListener,
    process, thread,
};

use bytes::Buf;
use tokio::stream;
enum RedisValue {
    String(String),
    List(Vec<String>),
    Set(Vec<String>),
    Hash(HashMap<String, String>),
}
struct Entry {
    value: RedisValue,
    expires_at: Option<Instant>,
}

use crate::resp::{
    format_bulk_string, format_simple_string, null_bulk_string, parse_input, resp_integer,
};
mod resp;
fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");
    let map = Arc::new(Mutex::new(HashMap::<String, Entry>::new()));

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let map = Arc::clone(&map);
                thread::spawn(move || {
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
                                            expires_at = Some(
                                                Instant::now()
                                                    + std::time::Duration::from_secs(seconds),
                                            );
                                        } else if opt == "PX" {
                                            let milliseconds: u64 = parts[10].parse().unwrap();
                                            expires_at = Some(
                                                Instant::now()
                                                    + std::time::Duration::from_millis(
                                                        milliseconds,
                                                    ),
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
                                                        RedisValue::String(s) => {
                                                            format_bulk_string(s)
                                                        }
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
                                            value: RedisValue::List(vec![]),
                                            expires_at: None,
                                        }
                                    });
                                    match &mut entry.value {
                                        RedisValue::List(list) => {
                                            for i in (6..parts.len()).step_by(2) {
                                                if !parts[i].is_empty() {
                                                    list.push(parts[i].to_string());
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
                                    // let size = match &entry.value {
                                    //     RedisValue::List(x) => x.len(),
                                    //     _ => 0,
                                    // };
                                } else if parts[2].to_uppercase() == "LRANGE" {
                                    let map_lock = map.lock().unwrap();
                                    let key = parts[4].to_string();
                                    let start_raw = parts[6].parse::<isize>().unwrap();
                                    let end_raw = parts[8].parse::<isize>().unwrap();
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
                                                        let range_items = &list[start as usize ..=stop as usize];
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
                                }
                            }
                            Err(e) => {
                                println!("Error: {}", e);
                                process::exit(1);
                            }
                        }
                    }
                });
            }
            Err(e) => {
                println!("Error: {}", e);
            }
        }
    }
}
