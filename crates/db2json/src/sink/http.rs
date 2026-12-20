use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, StatusCode, Url, redirect};
use tokio::sync::watch;
use tokio::time::Instant;

use super::{EventSink, SinkError};
use crate::config::Secret;
use crate::event::{Change, to_ndjson};

const FIRST_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);

/// Tells the sink to stop. Empty until shutdown is requested, then the time by
/// which any delivery in progress must finish.
pub type Shutdown = watch::Receiver<Option<Instant>>;

pub struct HttpConfig {
    pub url: Url,
    pub timeout: Duration,
    /// Value of the `Authorization` header.
    pub authorization: Option<Secret>,
    /// Attempts before giving up. Zero means keep trying.
    pub max_attempts: u32,
}

/// POSTs each batch as one `application/x-ndjson` body. Any 2xx response
/// acknowledges the batch.
pub struct HttpSink {
    client: Client,
    url: Url,
    /// The URL without anything that could be a credential, for messages.
    display_url: Url,
    authorization: Option<HeaderValue>,
    max_attempts: u32,
    shutdown: Shutdown,
}

impl HttpSink {
    pub fn new(config: HttpConfig, shutdown: Shutdown) -> anyhow::Result<Self> {
        let authorization = config
            .authorization
            .map(|value| {
                let mut header = HeaderValue::from_str(&value.0)
                    .map_err(|_| anyhow!("the authorization value is not a valid header"))?;
                header.set_sensitive(true);
                anyhow::Ok(header)
            })
            .transpose()?;
        let client = Client::builder()
            .timeout(config.timeout)
            // Following a redirect can turn the POST into a GET without a body,
            // whose 200 would look like an acknowledgement.
            .redirect(redirect::Policy::none())
            .user_agent(concat!("db2json/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("building the HTTP client")?;
        let mut display_url = config.url.clone();
        display_url.set_query(None);
        // These fail only for URLs that cannot have credentials.
        let _ = display_url.set_username("");
        let _ = display_url.set_password(None);
        Ok(Self {
            client,
            display_url,
            url: config.url,
            authorization,
            max_attempts: config.max_attempts,
            shutdown,
        })
    }

    async fn post(&self, body: Vec<u8>) -> Result<(), Attempt> {
        let mut request = self
            .client
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/x-ndjson")
            .body(body);
        if let Some(value) = &self.authorization {
            request = request.header(AUTHORIZATION, value.clone());
        }
        let url = &self.display_url;
        let status = match request.send().await {
            Ok(response) => response.status(),
            Err(e) => {
                let error = anyhow::Error::new(e.without_url());
                return Err(Attempt::Transient(
                    error.context(format!("posting to {url}")),
                ));
            }
        };
        let error = anyhow!("{url} answered {status}");
        match status {
            s if s.is_success() => Ok(()),
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => {
                Err(Attempt::Transient(error))
            }
            s if s.is_redirection() => Err(Attempt::Rejected(
                error.context("redirects are not followed; set SINK_HTTP_URL to the final address"),
            )),
            s if s.is_server_error() => Err(Attempt::Transient(error)),
            // The same request would be refused again.
            _ => Err(Attempt::Rejected(error)),
        }
    }
}

/// Completes when shutdown has been requested and its deadline has passed.
pub(super) async fn deadline(mut shutdown: Shutdown) {
    let requested = shutdown
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|d| *d);
    match requested {
        Some(at) => tokio::time::sleep_until(at).await,
        // The sender is gone, so shutdown can no longer be requested.
        None => std::future::pending().await,
    }
}

enum Attempt {
    Transient(anyhow::Error),
    Rejected(anyhow::Error),
}

#[async_trait]
impl EventSink for HttpSink {
    async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
        let body = to_ndjson(changes.iter().map(|c| &c.event)).context("serializing events")?;
        let mut delay = FIRST_RETRY;
        let mut attempt = 1;
        loop {
            let result = tokio::select! {
                biased;
                () = deadline(self.shutdown.clone()) => return Err(SinkError::Interrupted),
                result = self.post(body.clone()) => result,
            };
            let error = match result {
                Ok(()) => return Ok(()),
                Err(Attempt::Rejected(e)) => return Err(e.into()),
                Err(Attempt::Transient(e)) => e,
            };
            if attempt == self.max_attempts {
                return Err(error
                    .context(format!("gave up after {attempt} attempts"))
                    .into());
            }
            tracing::warn!(
                attempt,
                ?delay,
                error = format!("{error:#}"),
                "delivery failed"
            );
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                _ = self.shutdown.wait_for(Option::is_some) => return Err(SinkError::Interrupted),
            }
            delay = (delay * 2).min(MAX_RETRY);
            attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// Serves each status in turn, then counts how many requests arrived.
    async fn serve(statuses: &'static [u16]) -> (Url, tokio::task::JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/events", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let server = tokio::spawn(async move {
            for status in statuses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                let reply = format!(
                    "HTTP/1.1 {status} X\r\nlocation: /moved\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            statuses.len()
        });
        (url, server)
    }

    fn sink(url: Url, max_attempts: u32, shutdown: Shutdown) -> HttpSink {
        let timeout = Duration::from_secs(5);
        let config = HttpConfig {
            url,
            timeout,
            authorization: None,
            max_attempts,
        };
        HttpSink::new(config, shutdown).unwrap()
    }

    #[tokio::test]
    async fn retries_until_accepted() {
        let (url, server) = serve(&[503, 429, 200]).await;
        let (_tx, rx) = watch::channel(None);
        sink(url, 0, rx).send_batch(&[]).await.unwrap();
        assert_eq!(server.await.unwrap(), 3);
    }

    #[tokio::test]
    async fn does_not_retry_a_rejection() {
        for status in [&[400], &[401], &[404]] {
            let (url, server) = serve(status).await;
            let (_tx, rx) = watch::channel(None);
            assert!(matches!(
                sink(url, 0, rx).send_batch(&[]).await,
                Err(SinkError::Failed(_))
            ));
            assert_eq!(server.await.unwrap(), 1, "{status:?}");
        }
    }

    #[tokio::test]
    async fn server_errors_and_request_timeouts_are_retried() {
        let (url, server) = serve(&[500, 408, 502, 200]).await;
        let (_tx, rx) = watch::channel(None);
        sink(url, 0, rx).send_batch(&[]).await.unwrap();
        assert_eq!(server.await.unwrap(), 4);
    }

    #[tokio::test]
    async fn an_unreachable_receiver_is_retried_then_given_up() {
        // Bind and release a port, so that nothing listens on it.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        drop(listener);
        let (_tx, rx) = watch::channel(None);
        let Err(SinkError::Failed(error)) = sink(url, 2, rx).send_batch(&[]).await else {
            panic!("not a failure")
        };
        assert!(
            format!("{error:#}").contains("gave up after 2 attempts"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn shutdown_interrupts_retries() {
        let (url, _server) = serve(&[503]).await;
        let (tx, rx) = watch::channel(None);
        tx.send(Some(Instant::now() + Duration::from_secs(5)))
            .unwrap();
        assert!(matches!(
            sink(url, 0, rx).send_batch(&[]).await,
            Err(SinkError::Interrupted)
        ));
    }

    #[tokio::test]
    async fn a_redirect_is_not_an_acknowledgement() {
        let (url, _server) = serve(&[301, 200]).await;
        let (_tx, rx) = watch::channel(None);
        let result = sink(url, 0, rx).send_batch(&[]).await;
        assert!(matches!(result, Err(SinkError::Failed(_))), "{result:?}");
    }

    #[tokio::test]
    async fn shutdown_does_not_wait_for_a_hung_receiver() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let (tx, rx) = watch::channel(None);
        tx.send(Some(Instant::now() + Duration::from_millis(50)))
            .unwrap();
        // Nobody ever answers, and the request's own timeout is 5 seconds.
        let mut sink = sink(url, 0, rx);
        let result = tokio::time::timeout(Duration::from_secs(2), sink.send_batch(&[])).await;
        assert!(
            matches!(result, Ok(Err(SinkError::Interrupted))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn credentials_in_the_url_stay_out_of_errors() {
        let (mut url, _server) = serve(&[400]).await;
        url.set_username("user").unwrap();
        url.set_password(Some("hunter2")).unwrap();
        url.set_query(Some("token=hunter2"));
        let (_tx, rx) = watch::channel(None);
        let Err(SinkError::Failed(error)) = sink(url, 0, rx).send_batch(&[]).await else {
            panic!("accepted")
        };
        assert!(!format!("{error:#}").contains("hunter2"), "{error:#}");
    }
}
