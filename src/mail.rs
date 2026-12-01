//! mailflow's read-only API: GET only, with a token of scope `read`.
use crate::zoho::{ZohoError, http_client, network, truncate, unix_now};
use reqwest::StatusCode;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub struct MailItem {
    pub id: String,
    /// `from_name`, or `from_email` when the name is empty
    pub sender: String,
    pub subject: String,
    /// `date`, epoch s
    pub date: Option<i64>,
}

/// How many unread mails one list call returns (the newest first).
pub const LIST_LIMIT: usize = 20;

pub struct MailClient {
    http: reqwest::Client,
    url: String,
    token: String,
}

impl MailClient {
    pub fn new(url: &str, token: String) -> Self {
        MailClient {
            http: http_client(),
            url: url.trim_end_matches('/').to_string(),
            token,
        }
    }

    async fn get(&self, path: &str, query: &[(&str, &str)]) -> Result<Value, ZohoError> {
        if self.token.is_empty() {
            return Err(ZohoError::Auth(
                "no mailflow token (check token_file)".into(),
            ));
        }
        let resp = self
            .http
            .get(format!("{}{path}", self.url))
            .query(query)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(network)?;
        let status = resp.status();
        let text = resp.text().await.map_err(network)?;
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(ZohoError::Auth(format!(
                "mailflow refused the token (HTTP {})",
                status.as_u16()
            ))),
            StatusCode::TOO_MANY_REQUESTS => Err(ZohoError::RateLimited {
                until: unix_now() + 300,
            }),
            s if !s.is_success() => Err(ZohoError::Api(format!(
                "mailflow: HTTP {}: {}",
                s.as_u16(),
                truncate(&text)
            ))),
            _ => serde_json::from_str(&text).map_err(|_| {
                ZohoError::Api(format!(
                    "mailflow: unexpected response: {}",
                    truncate(&text)
                ))
            }),
        }
    }

    /// `GET /api/mail/unread-counts`
    pub async fn raw_counts(&self) -> Result<Value, ZohoError> {
        self.get("/api/mail/unread-counts", &[]).await
    }

    /// `GET /api/mail/messages`: the newest 20 unread in All Inboxes (no `accountId`)
    pub async fn raw_list(&self) -> Result<Value, ZohoError> {
        let limit = LIST_LIMIT.to_string();
        self.get(
            "/api/mail/messages",
            &[
                ("folder", "INBOX"),
                ("unreadOnly", "true"),
                ("limit", &limit),
            ],
        )
        .await
    }

    pub async fn unread_total(&self) -> Result<u32, ZohoError> {
        let v = self.raw_counts().await?;
        v.get("total")
            .and_then(Value::as_u64)
            .map(|n| n as u32)
            .ok_or_else(|| ZohoError::Api("mailflow unread-counts: no total".into()))
    }

    pub async fn unread_list(&self) -> Result<Vec<MailItem>, ZohoError> {
        let v = self.raw_list().await?;
        let Some(messages) = v.get("messages").or(Some(&v)).and_then(Value::as_array) else {
            return Err(ZohoError::Api("mailflow messages: no message list".into()));
        };
        let text = |m: &Value, k: &str| {
            m.get(k)
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string()
        };
        Ok(messages
            .iter()
            .filter_map(|m| {
                let id = match m.get("id")? {
                    Value::String(s) if !s.is_empty() => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => return None,
                };
                let name = text(m, "from_name");
                Some(MailItem {
                    id,
                    sender: if name.is_empty() {
                        text(m, "from_email")
                    } else {
                        name
                    },
                    subject: text(m, "subject"),
                    date: chrono::DateTime::parse_from_rfc3339(&text(m, "date"))
                        .ok()
                        .map(|d| d.timestamp()),
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const COUNTS: &str = include_str!("../tests/fixtures/mail_counts.json");
    const LIST: &str = include_str!("../tests/fixtures/mail_list.json");
    const TOKEN: &str = "mfat_test0123456789abcdefghijklmnopqrstuvwxyzABCDEFG";

    fn body(s: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(s, "application/json")
    }

    async fn server() -> MockServer {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/mail/unread-counts"))
            .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
            .respond_with(body(COUNTS))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/mail/messages"))
            .and(query_param("folder", "INBOX"))
            .and(query_param("unreadOnly", "true"))
            .and(query_param("limit", "20"))
            .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
            .respond_with(body(LIST))
            .mount(&s)
            .await;
        s
    }

    fn client(s: &MockServer) -> MailClient {
        // a trailing slash in the config must not double up
        MailClient::new(&format!("{}/", s.uri()), TOKEN.into())
    }

    #[tokio::test]
    async fn unread_total_parses_fixture() {
        let s = server().await;
        assert_eq!(client(&s).unread_total().await.unwrap(), 5);
    }

    #[tokio::test]
    async fn unread_list_maps_sender() {
        let s = server().await;
        let items = client(&s).unread_list().await.unwrap();
        let got: Vec<_> = items
            .iter()
            .map(|m| (m.id.as_str(), m.sender.as_str(), m.subject.as_str()))
            .collect();
        assert_eq!(
            got,
            vec![
                (
                    "00000000-0000-4000-8000-000000000001",
                    "Jane Doe",
                    "Re: Release planning"
                ),
                (
                    "00000000-0000-4000-8000-000000000002",
                    "billing@example.com",
                    "Invoice 2026-11"
                ),
                ("00000000-0000-4000-8000-000000000003", "Max Mustermann", ""),
            ]
        );
    }

    #[tokio::test]
    async fn mail_401_is_auth() {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&s)
            .await;
        assert!(matches!(
            client(&s).unread_total().await,
            Err(ZohoError::Auth(_))
        ));
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&s)
            .await;
        assert!(matches!(
            client(&s).unread_list().await,
            Err(ZohoError::Auth(_))
        ));
    }

    #[tokio::test]
    async fn mail_429_is_rate_limited() {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&s)
            .await;
        let before = chrono::Utc::now().timestamp();
        let Err(ZohoError::RateLimited { until }) = client(&s).unread_total().await else {
            panic!("expected RateLimited")
        };
        assert!(
            (before + 300..=chrono::Utc::now().timestamp() + 300).contains(&until),
            "{until}"
        );
    }

    #[tokio::test]
    async fn unexpected_shape_is_an_api_error() {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(body(r#"{"unread":5}"#))
            .mount(&s)
            .await;
        assert!(matches!(
            client(&s).unread_total().await,
            Err(ZohoError::Api(_))
        ));
        assert!(matches!(
            client(&s).unread_list().await,
            Err(ZohoError::Api(_))
        ));
    }

    #[tokio::test]
    async fn missing_token_sends_nothing() {
        let s = server().await;
        let c = MailClient::new(&s.uri(), String::new());
        assert!(matches!(c.unread_total().await, Err(ZohoError::Auth(_))));
        assert!(s.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn mail_client_only_gets() {
        let s = server().await;
        let c = client(&s);
        c.unread_total().await.unwrap();
        c.unread_list().await.unwrap();
        c.raw_counts().await.unwrap();
        c.raw_list().await.unwrap();
        let reqs = s.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 4);
        assert!(
            reqs.iter().all(|r| r.method.as_str() == "GET"),
            "{:?}",
            reqs.iter()
                .map(|r| r.method.to_string())
                .collect::<Vec<_>>()
        );
    }
}
