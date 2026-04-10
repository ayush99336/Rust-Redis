#![allow(unused_imports)]
use std::collections::{HashMap, VecDeque};
use std::net::TcpListener;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;
use std::{
    io::{Read, Write},
    thread,
};

mod handler;
mod resp;

use crate::handler::handle_connection;

#[derive(Debug)]
pub enum RedisValue {
    String(String),
    List(VecDeque<String>),
    Set(Vec<String>),
    Hash(HashMap<String, String>),
}

pub struct Entry {
    pub value: RedisValue,
    pub expires_at: Option<Instant>,
}

/// The shared state for our Redis server.
/// It contains the database map and a Condvar to handle blocking operations like BLPOP.
pub struct Db {
    pub map: Mutex<HashMap<String, Entry>>,
    pub condvar: Condvar,
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Initialize the shared database state
    let db = Arc::new(Db {
        map: Mutex::new(HashMap::new()),
        condvar: Condvar::new(),
    });

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    println!("Server listening on 127.0.0.1:6379");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let db_clone = Arc::clone(&db);
                thread::spawn(move || {
                    handle_connection(stream, db_clone);
                });
            }
            Err(e) => {
                println!("error accepting connection: {}", e);
            }
        }
    }
}
