use core::fmt::Display;
use std::{future::Future, pin::Pin, sync::Arc};

use anyhow::{Context, Result, bail};
use openidconnect::{
    AccessToken, HttpRequest, HttpResponse, OAuth2TokenResponse, ResourceOwnerPassword, Scope,
    reqwest::Error,
};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};

use crate::{Room, settings::Settings};

pub struct HttpClient {
    settings: Arc<Settings>,
    client: reqwest::Client,
    oidc: openidconnect::core::CoreClient,
    access_token: RwLock<AccessToken>,

    controller_domain: String,
    controller_insecure: bool,
}

impl HttpClient {
    pub async fn discover(settings: &Arc<Settings>) -> Result<Self> {
        let client = reqwest::Client::new();

        log::debug!("Trying to fetch OIDC Discovery...");

        let metadata = openidconnect::core::CoreProviderMetadata::discover_async(
            settings.auth.issuer.clone(),
            async_http_client(client.clone()),
        )
        .await
        .context("Failed to discover issuer metadata")?;

        let oidc = openidconnect::core::CoreClient::from_provider_metadata(
            metadata.clone(),
            settings.auth.client_id.clone(),
            Some(settings.auth.client_secret.clone()),
            // None,
        );

        log::debug!("Creating exchange credentials request");

        let response = oidc
            .exchange_password(
                &settings.auth.username,
                &ResourceOwnerPassword::new(settings.auth.password.clone()),
            )
            .add_scope(Scope::new(String::from("openid")))
            .request_async(async_http_client(client.clone()))
            .await
            .context("Failed to fetch access token using direct access grant")?;

        let this = Self {
            settings: settings.clone(),
            client,
            oidc,
            access_token: RwLock::new(response.access_token().clone()),
            controller_domain: settings.controller.domain.clone(),
            controller_insecure: settings.controller.insecure,
        };

        log::debug!("Attempting to log in...");

        this.login(response.access_token().secret())
            .await
            .context("Failed to login to controller")?;

        log::debug!("Logged in.");

        Ok(this)
    }

    async fn login(&self, access_token: &str) -> Result<()> {
        let url = self.make_controller_url("v1/auth/login");

        self.client
            .post(url)
            .json(&serde_json::json!({ "id_token": access_token }))
            .send()
            .await
            .context("Failed to login")?;

        Ok(())
    }

    async fn refresh_access_tokens(&self, invalid_token: AccessToken) -> Result<AccessToken> {
        let mut token = self.access_token.write().await;

        if token.secret() != invalid_token.secret() {
            return Ok(token.clone());
        }

        let response = self
            .oidc
            .exchange_password(
                &self.settings.auth.username,
                &ResourceOwnerPassword::new(self.settings.auth.password.clone()),
            )
            .add_scope(Scope::new(String::from("openid")))
            .request_async(async_http_client(self.client.clone()))
            .await
            .context("Failed to fetch access token using direct access grant while refreshing access token")?;

        *token = response.access_token().clone();

        self.login(token.secret())
            .await
            .context("Failed to login after refreshing access token")?;

        Ok(response.access_token().clone())
    }

    /// Internal function to send a request by passing a closure which constructs the request to send
    ///
    /// Will try the request with the clients current token once and if the token has expired it will
    /// refresh the token and try the request again once
    async fn send_authorized(
        &self,
        build_req: impl Fn(&Client) -> RequestBuilder,
    ) -> Result<Response> {
        let token = self.access_token.read().await.clone();

        let response = build_req(&self.client)
            .bearer_auth(token.secret())
            .send()
            .await?;

        if response.status() == StatusCode::UNAUTHORIZED {
            let token = self.refresh_access_tokens(token).await?;

            let response = build_req(&self.client)
                .bearer_auth(token.secret())
                .send()
                .await?;

            Ok(response)
        } else {
            Ok(response)
        }
    }

    /// Get a list ids of rooms that are accessible
    pub async fn get_rooms(&self, max: usize) -> Result<Vec<String>> {
        const PER_PAGE: i64 = 25;

        let url = self.make_controller_url("v1/rooms");

        let mut ret = Vec::new();

        // Check 100 pages at most
        for page in 1..=100 {
            let response = self
                .send_authorized(|client| {
                    client.get(&url).query(&PaginationQuery {
                        per_page: PER_PAGE,
                        page,
                    })
                })
                .await?;

            if response.status().is_success() {
                let rooms = response.json::<Vec<RoomResource>>().await?;

                let rooms_len = rooms.len();

                ret.extend(rooms.into_iter().map(|room| room.id));

                // Getting fewer results than requested, must be last page
                if ret.len() >= max || (rooms_len as i64) < PER_PAGE {
                    break;
                }
            } else {
                bail!(
                    "Unexpected status when trying to fetch all rooms, {}\n{:?}",
                    response.status(),
                    response.json::<serde_json::Value>().await,
                );
            }
        }

        Ok(ret)
    }

    // Create a room and return it's id
    pub async fn create_room(&self) -> Result<Arc<Mutex<Room>>> {
        let url = self.make_controller_url("v1/rooms");

        let response = self
            .send_authorized(|client| client.post(&url).json(&serde_json::json!({})))
            .await?;

        if response.status().is_success() {
            let room = response.json::<RoomResource>().await?;

            Ok(Arc::new(Mutex::new(Room {
                name: room.id,
                ..Default::default()
            })))
        } else {
            bail!(
                "Unexpected status when trying to create room, {}",
                response.status()
            );
        }
    }

    /// Request a signaling ticket with the given DTMF digits `id` and `pin`
    ///
    /// The ticket is then used to establish a websocket connection
    pub async fn start(&self, room: Arc<Mutex<Room>>) -> Result<String> {
        let url = self.make_controller_url(format!("v1/rooms/{}/start", room.lock().await.name));

        let response = self
            .send_authorized(|client| client.post(&url).json(&serde_json::json!({})))
            .await?;

        if response.status().is_success() {
            let response = response.json::<StartResponse>().await?;

            Ok(response.ticket)
        } else {
            bail!("Unexpected status {}", response.status());
        }
    }

    fn make_controller_url(&self, path: impl Display) -> String {
        if self.controller_insecure {
            format!("http://{}/{path}", self.controller_domain)
        } else {
            format!("https://{}/{path}", self.controller_domain)
        }
    }
}

/// Error returned by the `start` function when the given digits were incorrect
#[derive(Debug, thiserror::Error)]
#[error("given credentials were invalid")]
pub struct InvalidCredentials;

#[derive(Deserialize)]
struct StartResponse {
    ticket: String,
}

#[derive(Deserialize)]
struct RoomResource {
    id: String,
}

#[derive(Serialize)]
struct PaginationQuery {
    per_page: i64,
    page: i64,
}

#[allow(clippy::type_complexity)]
fn async_http_client(
    client: reqwest::Client,
) -> impl Fn(
    HttpRequest,
) -> Pin<Box<dyn Future<Output = Result<HttpResponse, Error<reqwest::Error>>> + Send>> {
    move |request| Box::pin(async_http_client_inner(client.clone(), request))
}

async fn async_http_client_inner(
    client: reqwest::Client,
    request: HttpRequest,
) -> Result<HttpResponse, Error<reqwest::Error>> {
    let mut request_builder = client
        .request(request.method, request.url.as_str())
        .body(request.body);
    for (name, value) in &request.headers {
        request_builder = request_builder.header(name.as_str(), value.as_bytes());
    }
    let request = request_builder.build().map_err(Error::Reqwest)?;

    let response = client.execute(request).await.map_err(Error::Reqwest)?;

    let status_code = response.status();
    let headers = response.headers().to_owned();
    let chunks = response.bytes().await.map_err(Error::Reqwest)?;
    Ok(HttpResponse {
        status_code,
        headers,
        body: chunks.to_vec(),
    })
}
