#![allow(unused_imports)]
use std::{
    io::{Read, Write},
    net::TcpListener,
    thread,
};

use bytes::Buf;

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        thread::spawn(move || {
            match stream {
                Ok(mut stream) => loop {
                    let mut buf = [0; 512];
                    // println!("{:?}", buf);
                    let bytes_read = stream.read(&mut buf).unwrap();
                    // println!("Bytes read {bytes_read}");
                    // println!("{:?}", buf);
                    // println!("Read Value: )
                    stream.write(b"+PONG\r\n");
                },
                Err(e) => {
                    println!("error: {}", e);
                }
            }
        });
    }
}
