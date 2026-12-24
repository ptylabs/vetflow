//! The proxy of a `process` task that may only connect to some hosts. It
//! understands `CONNECT`, which is how a client reaches a TLS server through a
//! proxy, and opens connections to the hosts on the list and to no other.
//!
//! Limit: a plain `http://` request does not work, as clients send those to a
//! proxy in another way.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

use crate::Logger;

/// The longest request it reads, headers included.
const MAX_REQUEST: usize = 8 * 1024;
/// How long a client has to send its request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// A running proxy. Dropping it closes every connection through it.
pub(crate) struct Proxy {
    pub address: SocketAddr,
    _serving: JoinSet<()>,
}

impl Proxy {
    /// `hosts` are written as `name:port`. What it refuses goes to `logger`.
    pub async fn start(hosts: &[String], logger: Logger) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let hosts = hosts.to_vec();
        let mut serving = JoinSet::new();
        serving.spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                if let Ok((client, _)) = listener.accept().await {
                    clients.spawn(serve(client, hosts.clone(), logger.clone()));
                }
                // Forgets those that ended.
                while clients.try_join_next().is_some() {}
            }
        });
        Ok(Self {
            address,
            _serving: serving,
        })
    }
}

/// Why `host` cannot be on the list, if it cannot.
pub(crate) fn unfit(host: &str) -> Option<String> {
    let fits = host
        .rsplit_once(':')
        .is_some_and(|(name, port)| !name.is_empty() && port.parse::<u16>().is_ok());
    (!fits).then(|| format!("`{host}` is not a host with its port, such as example.com:443"))
}

async fn serve(mut client: TcpStream, hosts: Vec<String>, logger: Logger) {
    let answer = match connect(&mut client, &hosts, &logger).await {
        Ok(mut server) => {
            let open = b"HTTP/1.1 200 Connection established\r\n\r\n";
            if client.write_all(open).await.is_ok() {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            }
            return;
        }
        Err(answer) => answer,
    };
    let answer = format!("HTTP/1.1 {answer}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = client.write_all(answer.as_bytes()).await;
}

/// Opens the connection that the client asks for, or gives the status that
/// answers it.
async fn connect(
    client: &mut TcpStream,
    hosts: &[String],
    logger: &Logger,
) -> Result<TcpStream, &'static str> {
    let request = tokio::time::timeout(REQUEST_TIMEOUT, read_request(client))
        .await
        .map_err(|_| "408 Request Timeout")?
        .ok_or("400 Bad Request")?;
    let mut words = request.split_ascii_whitespace();
    let (Some("CONNECT"), Some(target)) = (words.next(), words.next()) else {
        logger.log("the proxy only opens https connections, and refused another request");
        return Err("405 Method Not Allowed");
    };
    let Some(host) = hosts.iter().find(|host| host.eq_ignore_ascii_case(target)) else {
        logger.log(format!(
            "refused a connection to {target}, which the task does not allow"
        ));
        return Err("403 Forbidden");
    };
    TcpStream::connect(host).await.map_err(|err| {
        logger.log(format!("cannot connect to {host}: {err}"));
        "502 Bad Gateway"
    })
}

/// The request up to the empty line that ends it. The client waits for the
/// answer before it sends anything else.
async fn read_request(client: &mut TcpStream) -> Option<String> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut part = [0; 1024];
        let read = client.read(&mut part).await.ok()?;
        request.extend_from_slice(&part[..read]);
        if read == 0 || request.len() > MAX_REQUEST {
            return None;
        }
    }
    String::from_utf8(request).ok()
}
