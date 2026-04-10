#![allow(unused_imports)]
use std::collections::{VecDeque, hash_map};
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
mod handler;

use bytes::Buf;
use tokio::stream;
enum RedisValue {
    String(String),
    List(VecDeque<String>),
    Set(Vec<String>),
    Hash(HashMap<String, String>),
}
struct Entry {
    value: RedisValue,
    expires_at: Option<Instant>,
}

use crate::handler::handle_connection;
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
                    handle_connection(stream, map);
                });
            }
            Err(e) => {
                println!("Error: {}", e);
            }
        }
    }
}
