use std::{
    env,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    thread,
    time::Duration,
};

fn request(addr: SocketAddr, method: &str, path: &str) -> std::io::Result<(u16, String)> {
    let timeout = Duration::from_secs(6);
    let mut socket = TcpStream::connect_timeout(&addr, timeout)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    write!(
        socket,
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Length: 0\r\n\r\n"
    )?;
    let mut response = String::new();
    socket.take(65_536).read_to_string(&mut response)?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| std::io::Error::other("Malformed HTTP response"))?;
    let status = headers
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::other("Missing HTTP status"))?;
    Ok((status, body.trim().to_owned()))
}

fn main() {
    let addr = env::var("ORDERS_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:18102".to_owned())
        .parse()
        .expect("ORDERS_ADDR must be a socket address");
    loop {
        match request(addr, "GET", "/work/next") {
            Ok((200, id))
                if id.len() == 36 && id.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') =>
            {
                match request(addr, "PUT", &format!("/work/{id}")) {
                    Ok((200, _)) => println!("Processed {id}"),
                    Ok((status, _)) => {
                        eprintln!("Orders returned {status}; will retry pending work")
                    }
                    Err(err) => eprintln!("Fulfillment failed: {err}"),
                }
            }
            Ok((204, _)) => {}
            Ok((status, _)) => eprintln!("Unexpected queue response {status}"),
            Err(err) => eprintln!("Queue unavailable: {err}"),
        }
        thread::sleep(Duration::from_millis(250));
    }
}
