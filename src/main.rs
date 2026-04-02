#![allow(unused_imports)]
use std::{
    io::{Read, Write},
    iter::Product,
    net::TcpListener,
    process, thread,
};

use bytes::Buf;
use tokio::stream;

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
                                let parts: Vec<&str> = input.split("\r\n").collect();
                                if parts[2] == "ECHO" {
                                    let response =
                                        format!("${}\r\n{}\r\n", parts[4].len(), parts[4]);
                                    stream.write(response.as_bytes()).unwrap();
                                } else if parts[2] == "PING" {
                                    let response = "+PONG\r\n";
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
