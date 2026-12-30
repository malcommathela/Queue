//! Runnable producer (fire-and-forget TCP wire protocol):
//!   cargo run --example producer -- 127.0.0.1:7878 hello world
//! Args: [addr] [key] [value] [count]
use chronos_mq::frame::encode_frame;
use std::env;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();
    let addr = args.get(1).map(String::as_str).unwrap_or("127.0.0.1:7878");
    let key = args.get(2).map(String::as_str).unwrap_or("demo");
    let value = args.get(3).map(String::as_str).unwrap_or("hello");
    let count: u32 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(1);
    let mut stream = TcpStream::connect(addr).await?;
    for i in 0..count {
        let v = if count > 1 {
            format!("{value}-{i}")
        } else {
            value.to_string()
        };
        stream
            .write_all(&encode_frame(key.as_bytes(), v.as_bytes()).unwrap())
            .await?;
    }
    stream.flush().await?;
    println!("sent {count} frame(s) key={key} to {addr}");
    Ok(())
}
