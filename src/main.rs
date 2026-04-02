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
struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

use crate::resp::{format_bulk_string, format_simple_string, null_bulk_string, parse_input};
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

                                    stream.write(response.as_bytes()).unwrap();
                                } else if parts[2] == "PING" {
                                    let response = format_simple_string("PONG");
                                    stream.write(response.as_bytes()).unwrap();
                                } else if parts[2].to_uppercase() == "SET" {
                                    let key = parts[4].to_string();
                                    let value = parts[6].to_string();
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
                                                if Instant::now() > deadline {
                                                    map_lock.remove(&key);
                                                    null_bulk_string()
                                                } else {
                                                    format_bulk_string(&entry.value)
                                                }
                                            } else {
                                                format_bulk_string(&entry.value)
                                            }
                                        }
                                        None => null_bulk_string(),
                                    };
                                    // let response = format_bulk_string(val);
                                    // stream.write(response.as_bytes()).unwrap();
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
