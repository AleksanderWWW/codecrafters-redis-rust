use std::collections::HashMap;
use std::sync::Arc;

use codecrafters_redis::parser::parse;
use codecrafters_redis::tx::TxState;
use tokio::sync::RwLock;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use codecrafters_redis::entry::Entry;
use codecrafters_redis::handlers::{
    handle_err, handle_op
};
use codecrafters_redis::app_info::AppInfo;
use codecrafters_redis::log::{error, info};
use uuid::Uuid;

type Data = HashMap<String, Entry>;

const HOST: &str = "127.0.0.1";


#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut port = String::from("6379");
    let mut master = true;

    let id = Uuid::new_v4();

    let mut args = std::env::args();
    loop {
        let Some(arg) = args.next() else {
            break
        };
        if arg == "--replicaof" {
            master = false
        }
        if arg == "--port" {
            port = args.next().expect("too few arguments");
        }
    }

    let addr = format!("{}:{}", HOST, port);
    let listener = TcpListener::bind(addr).await?;

    info(&format!("listening on port {}", port));

    let data = Arc::new(RwLock::new(Data::new()));

    loop {
        let (mut stream, _) = listener.accept().await?;

        let data_cl = data.clone();

        tokio::spawn(async move {
            let mut buf = [0; 512]; // TODO: tokyo mut buf

            let mut tx = TxState::new();

            let app_info = AppInfo {
                master,
                master_replid: id
            };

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
                    Ok(op) => handle_op(op, data_cl.clone(), &mut tx, &app_info).await,
                    Err(err) => {
                        error(&err.msg());
                        handle_err().await
                    }
                };

                if let Err(_) = stream.write_all(response.as_bytes()).await {
                    break;
                }
            }
        });
    }
}
