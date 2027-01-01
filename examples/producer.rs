//! Runnable producer (protocol v2: durable ack per record):
//!   cargo run --example producer -- 127.0.0.1:7878 hello world 5
//! Args: [addr] [key] [value] [count]
//!
//! Sends `count` records from producer 1 with sequences 0..count and waits
//! for each ProduceAck. An ack means the record and its dedup mapping are
//! synced to disk (see docs/DURABILITY.md) — resending the same
//! (producer, seq) after a restart prints a "duplicate" ack with the
//! original global sequence instead of storing twice.
use qune::netproto::{encode_produce, read_v2_frame, ACK_COMMITTED, ACK_DUPLICATE, OP_PRODUCE_ACK};
use std::env;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();
    let addr = args.get(1).map(String::as_str).unwrap_or("127.0.0.1:7878");
    let key = args.get(2).map(String::as_str).unwrap_or("demo");
    let value = args.get(3).map(String::as_str).unwrap_or("hello");
    let count: u64 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(1);
    let producer_id: u16 = std::env::var("QUNE_PRODUCER_ID")
        .or_else(|_| std::env::var("CHRONOS_PRODUCER_ID"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let start_seq: u64 = std::env::var("QUNE_PRODUCER_SEQ_START")
        .or_else(|_| std::env::var("CHRONOS_PRODUCER_SEQ_START"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let stream = TcpStream::connect(addr).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    for i in 0..count {
        let seq = start_seq + i;
        let v = if count > 1 {
            format!("{value}-{i}")
        } else {
            value.to_string()
        };
        write_half
            .write_all(&encode_produce(
                producer_id,
                seq,
                key.as_bytes(),
                v.as_bytes(),
            ))
            .await?;
        let frame = read_v2_frame(&mut reader)
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "broker closed")
            })?;
        assert_eq!(frame.opcode, OP_PRODUCE_ACK);
        let global = u64::from_be_bytes(frame.body[10..18].try_into().unwrap());
        match frame.body[18] {
            ACK_COMMITTED => println!("seq {seq}: committed as global {global} value={v}"),
            ACK_DUPLICATE => {
                println!("seq {seq}: duplicate (already committed as global {global})")
            }
            other => println!("seq {seq}: rejected status={other}"),
        }
    }
    println!(
        "sent {count} record(s) key={key} producer={producer_id} from seq {start_seq} to {addr}"
    );
    Ok(())
}
