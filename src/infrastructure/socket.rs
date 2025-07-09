use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Starts a simple echo TCP socket server on the given address.
pub async fn start_socket_server(addr: &str) {
    let listener = TcpListener::bind(addr).await.expect("Failed to bind TCP socket");
    tracing::info!("Socket server listening on {}", addr);
    loop {
        match listener.accept().await {
            Ok((mut socket, peer)) => {
                tracing::info!("Accepted connection from {}", peer);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    match socket.read(&mut buf).await {
                        Ok(n) if n > 0 => {
                            let _ = socket.write_all(&buf[0..n]).await;
                        }
                        _ => {}
                    }
                });
            }
            Err(e) => tracing::error!("Socket accept error: {}", e),
        }
    }
}
