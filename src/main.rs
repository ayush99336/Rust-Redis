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
                                println!("Read {n} bytes");
                                let stringus = str::from_utf8(&buf[0..n]);
                                println!("Read string: {stringus:?}");
                                stream.write_all(&buf[0..n]).unwrap();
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
