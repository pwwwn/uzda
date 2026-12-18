use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub async fn mock_model(sse: &'static str) -> (String, tokio::task::JoinHandle<serde_json::Value>) {
    let (endpoint, raw) = mock_model_raw(sse).await;
    let parsed = tokio::spawn(async move { serde_json::from_slice(&raw.await.unwrap()).unwrap() });
    (endpoint, parsed)
}

pub async fn mock_model_raw(sse: &'static str) -> (String, tokio::task::JoinHandle<Vec<u8>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut data = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            data.extend_from_slice(&buf[..n]);
            if let Some(end) = find(&data, b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
                let clen = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if data.len() >= end + 4 + clen {
                    break;
                }
            }
        }
        let body = find(&data, b"\r\n\r\n").map_or_else(Vec::new, |end| data[end + 4..].to_vec());
        let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";
        let _ = sock.write_all(head.as_bytes()).await;
        if !sse.is_empty() {
            let chunk = format!("{:x}\r\n{}\r\n", sse.len(), sse);
            let _ = sock.write_all(chunk.as_bytes()).await;
        }
        let _ = sock.write_all(b"0\r\n\r\n").await;
        let _ = sock.flush().await;
        body
    });
    (format!("http://{addr}/v1/chat/completions"), handle)
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}
