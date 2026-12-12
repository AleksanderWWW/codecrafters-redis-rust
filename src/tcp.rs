use std::io::prelude::*;
use std::net::TcpStream;

use crate::log::info;

// use crate::handlers::make_pong_message;

pub fn ping_master(host: String, port: String) -> std::io::Result<()> {
    let url = format!("{}:{}", host, port);
    info(&url);
    let mut stream = TcpStream::connect(url)?;
    // let buf = &mut [0; 128];

    let ping_msg = "*1\r\n$4\r\nPING\r\n".as_bytes();

    stream.write(ping_msg)?;
    // let bytes_read = stream.read(&mut [0; 128])?;

    Ok(())    
} // the stream is closed here