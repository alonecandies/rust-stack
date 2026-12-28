use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

/// More clients than this have to wait until another one leaves.
const MAX_CONNECTIONS: usize = 100;
/// A client that sends nothing for this long, or does not take its echo, is disconnected.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// A simple echo TCP socket server: sends everything back until the client closes the connection.
pub async fn start_socket_server(listener: TcpListener) {
    echo_server(listener, MAX_CONNECTIONS, IDLE_TIMEOUT).await
}

async fn echo_server(listener: TcpListener, max_connections: usize, idle_timeout: Duration) {
    let slots = Arc::new(Semaphore::new(max_connections));
    loop {
        let slot = slots.clone().acquire_owned().await.expect("the semaphore is never closed");
        match listener.accept().await {
            Ok((mut socket, peer)) => {
                tracing::info!("Accepted connection from {}", peer);
                tokio::spawn(async move {
                    let _slot = slot; // free again when this task ends
                    let mut buf = [0u8; 1024];
                    while let Ok(Ok(true)) = timeout(idle_timeout, echo(&mut socket, &mut buf)).await {}
                });
            }
            Err(e) => {
                tracing::error!("Socket accept error: {}", e);
                sleep(Duration::from_millis(100)).await; // without file descriptors the next try fails just as fast
            }
        }
    }
}

/// Sends back what comes next. `false` when the client has closed the connection.
async fn echo(socket: &mut TcpStream, buf: &mut [u8]) -> io::Result<bool> {
    let n = socket.read(buf).await?;
    socket.write_all(&buf[..n]).await?;
    Ok(n > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    const LONG: Duration = Duration::from_secs(60);

    async fn start(max_connections: usize, idle_timeout: Duration) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(echo_server(listener, max_connections, idle_timeout));
        address
    }

    /// Sends `text` and reads back as many bytes, at most for `limit`.
    async fn ask(client: &mut TcpStream, text: &str, limit: Duration) -> Result<String, String> {
        client.write_all(text.as_bytes()).await.map_err(|e| e.to_string())?;
        let mut answer = vec![0; text.len()];
        let read = timeout(limit, client.read_exact(&mut answer)).await;
        read.map_err(|_| "no answer")?.map_err(|e| e.to_string())?;
        Ok(String::from_utf8(answer).unwrap())
    }

    #[tokio::test]
    async fn echoes_everything_until_the_client_closes() {
        let server = start(10, LONG).await;
        let mut client = TcpStream::connect(server).await.unwrap();
        for text in ["one", "two", &"three".repeat(1000)] {
            assert_eq!(ask(&mut client, text, LONG).await, Ok(text.to_string()));
        }
    }

    #[tokio::test]
    async fn closes_a_silent_connection() {
        let server = start(10, Duration::from_millis(200)).await;
        let mut client = TcpStream::connect(server).await.unwrap();
        let end = timeout(Duration::from_secs(5), client.read(&mut [0])).await;
        assert_eq!(end.expect("still open").unwrap(), 0);
    }

    #[tokio::test]
    async fn clients_over_the_limit_wait_until_another_one_leaves() {
        let server = start(1, LONG).await;
        let mut first = TcpStream::connect(server).await.unwrap();
        assert_eq!(ask(&mut first, "one", LONG).await, Ok("one".to_string()));
        let mut second = TcpStream::connect(server).await.unwrap();
        let too_early = ask(&mut second, "two", Duration::from_millis(500)).await;
        assert_eq!(too_early, Err("no answer".to_string()));
        drop(first);
        let mut answer = [0; 3];
        timeout(LONG, second.read_exact(&mut answer)).await.expect("no answer").unwrap();
        assert_eq!(&answer, b"two");
    }
}
