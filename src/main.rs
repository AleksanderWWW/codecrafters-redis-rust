use std::collections::HashMap;
use std::sync::Arc;

use codecrafters_redis::parser::parse;
use codecrafters_redis::tcp::ping_master;
use codecrafters_redis::tx::TxState;
use tokio::sync::RwLock;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use codecrafters_redis::app_info::AppInfo;
use codecrafters_redis::entry::Entry;
use codecrafters_redis::handlers::{ResponseType, handle_err, handle_op};
use codecrafters_redis::log::{error, info};
use uuid::Uuid;

type Data = HashMap<String, Entry>;

const HOST: &str = "127.0.0.1";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut port = String::from("6379");
    let mut master = true;
    let mut master_host = String::from("127.0.0.1");
    let mut master_port = String::from("6379");

    let id = Uuid::new_v4();

    let mut args = std::env::args();
    loop {
        let Some(arg) = args.next() else { break };
        if arg == "--replicaof" {
            master = false;
            let master_loc = args.next().expect("too few arguments");
            let mut parts = master_loc.split(" ");
            master_host = parts
                .next()
                .expect("invalid --replicaof argument")
                .to_string();
            master_port = parts
                .next()
                .expect("invalid --replicaof argument")
                .to_string();
        }

        if arg == "--port" {
            port = args.next().expect("too few arguments");
        }
    }

    let app_info_arc = Arc::new(AppInfo {
        port,
        master,
        master_replid: id,
        master_host,
        master_port,
    });

    if !master {
        ping_master(&app_info_arc).expect("failed to ping master")
    }

    let addr = format!("{}:{}", HOST, app_info_arc.port);
    let listener = TcpListener::bind(addr).await?;

    info(&format!("listening on port {}", app_info_arc.port));

    let data = Arc::new(RwLock::new(Data::new()));

    loop {
        let (mut stream, _) = listener.accept().await?;

        let data_cl = data.clone();

        let app_info_cl = app_info_arc.clone();

        tokio::spawn(async move {
            let mut buf = [0; 512]; // TODO: tokyo mut buf

            let mut tx = TxState::new();

            loop {
                let bytes_read = match stream.read(&mut buf).await {
                    Ok(0) => {
                        break;
                    }
                    Ok(n) => n,
                    Err(err) => {
                        error(&format!("{}", err));
                        break;
                    }
                };

                let response = match parse(&buf[..bytes_read]) {
                    Ok(op) => handle_op(op, &data_cl, &mut tx, &app_info_cl).await,
                    Err(err) => {
                        error(&err.msg());
                        ResponseType::Text(handle_err().await)
                    }
                };

                let byte_resp = resp_to_bytes(&response);

                if let Err(_) = stream.write_all(byte_resp).await {
                    break;
                }
            }
        });
    }
}

fn resp_to_bytes<'a>(response: &'a ResponseType) -> &'a [u8] {
    match response {
        ResponseType::Text(msg) => msg.as_bytes(),
        ResponseType::Bytes(msg) => msg.as_slice(),
    }
}
