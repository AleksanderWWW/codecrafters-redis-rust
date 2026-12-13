use std::io::prelude::*;
use std::net::TcpStream;
use std::sync::Arc;

use crate::app_info::AppInfo;
use crate::log::info;

// use crate::handlers::make_pong_message;

pub fn ping_master(app_info: &Arc<AppInfo>) -> std::io::Result<()> {
    let url = format!("{}:{}", app_info.master_host, app_info.master_port);
    info(&url);
    let mut stream = TcpStream::connect(url)?;
    let buf = &mut [0; 128];

    stream.write("*1\r\n$4\r\nPING\r\n".as_bytes())?;
    stream.read(buf)?;

    stream.write(
        &format!(
            "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n{}\r\n",
            app_info.port
        )
        .as_bytes(),
    )?;
    stream.read(buf)?;

    stream.write("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n".as_bytes())?;
    stream.read(buf)?;

    stream.write("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n".as_bytes())?;
    stream.read(buf)?;

    Ok(())
} // the stream is closed here
