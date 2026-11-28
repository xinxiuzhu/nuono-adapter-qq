use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

#[derive(Clone, Debug)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub headers: String,
    pub body: Vec<u8>,
}

impl Request {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request contains JSON")
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    }
}

pub struct Response {
    status: u16,
    body: Vec<u8>,
    delay: std::time::Duration,
    headers: Vec<(String, String)>,
}

impl Response {
    pub fn json(status: u16, value: Value) -> Self {
        Self {
            status,
            body: value.to_string().into_bytes(),
            delay: std::time::Duration::ZERO,
            headers: Vec::new(),
        }
    }

    pub fn delayed(mut self, delay: std::time::Duration) -> Self {
        self.delay = delay;
        self
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

pub struct Server {
    pub base: String,
    pub requests: Arc<Mutex<Vec<Request>>>,
    worker: JoinHandle<()>,
}

impl Server {
    pub async fn new(handler: impl Fn(&str, &Request) -> Response + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock HTTP");
        let base = format!("http://{}", listener.local_addr().expect("mock address"));
        let handler_base = base.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let worker = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.expect("accept mock HTTP");
                let mut bytes = Vec::new();
                let mut buffer = [0; 16384];
                let request = loop {
                    let count = socket.read(&mut buffer).await.expect("read mock HTTP");
                    if count == 0 {
                        break None;
                    }
                    bytes.extend_from_slice(&buffer[..count]);
                    let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&bytes[..end]).into_owned();
                    let length = headers
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                        .map(|(_, value)| value.trim().parse::<usize>().expect("content length"))
                        .unwrap_or(0);
                    if bytes.len() < end + 4 + length {
                        continue;
                    }
                    let mut first = headers
                        .lines()
                        .next()
                        .expect("request line")
                        .split_whitespace();
                    break Some(Request {
                        method: first.next().expect("method").into(),
                        path: first.next().expect("path").into(),
                        headers,
                        body: bytes[end + 4..end + 4 + length].to_vec(),
                    });
                };
                let Some(request) = request else {
                    continue;
                };
                let response = handler(&handler_base, &request);
                captured.lock().expect("request log lock").push(request);
                tokio::time::sleep(response.delay).await;
                let mut head = format!(
                    "HTTP/1.1 {} Mock\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n",
                    response.status,
                    response.body.len()
                );
                for (name, value) in response.headers {
                    head.push_str(&format!("{name}: {value}\r\n"));
                }
                head.push_str("\r\n");
                // 客户端取消请求时可能会在模拟服务端写回响应前提前断开连接。
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(&response.body).await;
            }
        });
        Self {
            base,
            requests,
            worker,
        }
    }

    pub fn client(&self) -> nuono_qq_sdk::QqClient {
        nuono_qq_sdk::QqClient::new(
            nuono_qq_sdk::QqClientConfig::new("app", "secret")
                .with_base_url(&self.base)
                .with_token_url(format!("{}/token", self.base)),
        )
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub fn token_or_uploaded(_base: &str, request: &Request) -> Response {
    if request.path == "/token" {
        Response::json(200, json!({"access_token":"access", "expires_in":7200}))
    } else {
        Response::json(
            200,
            json!({"file_info":"uploaded", "file_uuid":"uuid", "ttl":300}),
        )
    }
}
