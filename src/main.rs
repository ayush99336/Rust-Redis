#![allow(unused_imports)]
use std::{
    io::{Read, Write},
    iter::Product,
    net::TcpListener,
    process, thread,
};

use bytes::Buf;
use tokio::stream;

use crate::resp::{format_bulk_string, format_simple_string, parse_input};
mod resp;
fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                thread::spawn(move || {
                    let mut buf = [0; 512];
                    loop {
                        match stream.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                let input = String::from_utf8_lossy(&buf[..n]);
                                let parts: Vec<&str> = parse_input(&input);
                                if parts[2] == "ECHO" {
                                    let response = format_bulk_string(parts[4]);

                                    stream.write(response.as_bytes()).unwrap();
                                } else if parts[2] == "PING" {
                                    let response = format_simple_string("PONG");
                                    stream.write(response.as_bytes()).unwrap();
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
