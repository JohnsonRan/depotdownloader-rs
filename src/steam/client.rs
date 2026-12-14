//! Logged-on Steam session: connection management with automatic reconnects and the
//! requests DepotDownloader needs (PICS, depot keys, manifest request codes, CDN servers).

use std::collections::HashMap;
use std::future::Future;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, mpsc};

use super::auth::{self, AuthOptions};
use super::connection::{CmConnection, DEFAULT_JOB_TIMEOUT, PROTOCOL_VERSION, Packet};
use super::directory;
use super::emsg;
use super::eresult::EResult;
use super::kv::KeyValue;
use crate::error::{Error, Result};
use crate::proto::*;
use crate::store::AccountSettingsStore;
use crate::ui;

const STEAMID_ANON: u64 = (1 << 56) | (10 << 52);
const STEAMID_INDIVIDUAL_DESKTOP: u64 = (1 << 56) | (1 << 52) | (1 << 32);
const ACCOUNT_TYPE_ANON_USER: u64 = 10;
const PICS_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub enum Credentials {
    Anonymous,
    User {
        account: String,
        refresh_token: String,
    },
}

pub struct LoginOptions {
    pub username: Option<String>,
    pub password: Option<String>,
    pub remember_password: bool,
    pub use_qr: bool,
    pub no_mobile: bool,
    pub login_id: u32,
    pub cell_id: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct License {
    pub package_id: u32,
    pub access_token: u64,
}

#[derive(Default)]
pub struct ProductInfo {
    pub apps: HashMap<u32, Option<KeyValue>>,
    pub packages: HashMap<u32, Option<KeyValue>>,
}

#[derive(Clone, Debug)]
pub struct CdnServerInfo {
    pub kind: String,
    pub host: String,
    pub vhost: String,
    pub https: bool,
    pub cell_id: i32,
    pub load: i32,
    pub weighted_load: f32,
    pub num_entries: i32,
    pub use_as_proxy: bool,
    pub proxy_request_path_template: String,
    pub allowed_app_ids: Vec<u32>,
}

pub struct SteamClient {
    http: reqwest::Client,
    conn: RwLock<Arc<CmConnection>>,
    reconnect_lock: tokio::sync::Mutex<()>,
    creds: Mutex<Credentials>,
    remember_password: bool,
    login_id: u32,
    cell_id: AtomicU32,
    licenses: Mutex<Option<Vec<License>>>,
    licenses_notify: Notify,
    cm_servers: Mutex<Vec<String>>,
    cm_index: AtomicUsize,
    shutting_down: AtomicBool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenRejection {
    Retain,
    Remove,
}

fn classify_token_rejection(result: EResult) -> Option<TokenRejection> {
    match result {
        EResult::ACCESS_DENIED => Some(TokenRejection::Retain),
        EResult::INVALID_PASSWORD
        | EResult::INVALID_SIGNATURE
        | EResult::EXPIRED
        | EResult::REVOKED => Some(TokenRejection::Remove),
        _ => None,
    }
}

fn should_save_login_token(remember_password: bool, use_qr: bool) -> bool {
    remember_password || use_qr
}

impl SteamClient {
    /// Connect, authenticate (prompting on the console when needed) and log on.
    pub async fn login(
        http: reqwest::Client,
        opts: LoginOptions,
        accounts: &mut AccountSettingsStore,
    ) -> Result<Arc<SteamClient>> {
        ui::status_print(format_args!("Connecting to Steam3..."));
        let servers = directory::websocket_servers(&http, opts.cell_id).await;
        let (mut conn, mut events, mut index) = connect_any(&servers, 0).await?;
        ui::status_println(format_args!(" Done!"));

        let auth_opts = AuthOptions {
            persistent: opts.remember_password,
            no_mobile: opts.no_mobile,
        };

        let mut creds_from_store = false;
        let mut password = opts.password.clone();
        let mut creds = if opts.use_qr {
            None
        } else if let Some(user) = &opts.username {
            match accounts
                .login_token(user)
                .filter(|_| opts.remember_password)
            {
                Some(tok) => {
                    creds_from_store = true;
                    Some(Credentials::User {
                        account: user.clone(),
                        refresh_token: tok.to_string(),
                    })
                }
                None => None,
            }
        } else {
            Some(Credentials::Anonymous)
        };

        let mut attempts = 0;
        loop {
            attempts += 1;
            if attempts > 10 {
                return Err(Error::other("Could not connect to Steam after 10 tries"));
            }
            if conn.is_closed() {
                tokio::time::sleep(Duration::from_secs(attempts.min(5) as u64)).await;
                let (c, e, i) = connect_any(&servers, index + 1).await?;
                conn = c;
                events = e;
                index = i;
            }

            let current = match creds.clone() {
                Some(c) => c,
                None => {
                    let result = if opts.use_qr {
                        ui::status_println(format_args!("Logging in with QR code..."));
                        auth::login_with_qr(&conn, auth_opts).await
                    } else {
                        let user = opts.username.clone().unwrap();
                        let pass = match password.take() {
                            Some(p) => p,
                            None => prompt_password(&user).await?,
                        };
                        ui::status_println(format_args!("Logging '{user}' into Steam3..."));
                        let guard = accounts.guard_data(&user).map(str::to_string);
                        auth::login_with_credentials(&conn, &user, &pass, guard, auth_opts).await
                    };
                    let result = match result {
                        Ok(r) => r,
                        Err(Error::Disconnected) | Err(Error::Timeout(_)) => {
                            conn.close();
                            continue;
                        }
                        Err(e) => {
                            return Err(Error::other(format!(
                                "Failed to authenticate with Steam: {e}"
                            )));
                        }
                    };
                    if opts.use_qr {
                        ui::status_println(format_args!(
                            "Success! Next time you can login with -username {} -remember-password instead of -qr.",
                            result.account_name
                        ));
                    }
                    accounts.set_guard_data(&result.account_name, result.new_guard_data.clone());
                    if should_save_login_token(opts.remember_password, opts.use_qr) {
                        accounts
                            .set_login_token(&result.account_name, result.refresh_token.clone());
                    }
                    accounts.save();
                    creds_from_store = false;
                    let c = Credentials::User {
                        account: result.account_name,
                        refresh_token: result.refresh_token,
                    };
                    creds = Some(c.clone());
                    c
                }
            };

            match &current {
                Credentials::Anonymous => {
                    ui::status_print(format_args!("Logging anonymously into Steam3..."))
                }
                Credentials::User { account, .. } => {
                    ui::status_print(format_args!("Logging '{account}' into Steam3..."))
                }
            }

            let resp = match logon(&conn, &mut events, &current, opts.login_id, opts.cell_id).await
            {
                Ok(r) => r,
                Err(Error::Disconnected) | Err(Error::Timeout(_)) => {
                    ui::status_println(format_args!(" connection lost, retrying"));
                    conn.close();
                    continue;
                }
                Err(e) => return Err(e),
            };
            let (packet, body) = resp;
            let result = EResult(body.eresult());

            if result == EResult::TRY_ANOTHER_CM {
                ui::status_println(format_args!(
                    " Retrying Steam3 connection (TryAnotherCM)..."
                ));
                conn.close();
                continue;
            }

            if creds_from_store && let Some(action) = classify_token_rejection(result) {
                ui::status_println(format_args!(""));
                match action {
                    TokenRejection::Remove => {
                        ui::status_println(format_args!(
                            "Stored login token was rejected ({result}); falling back to password login."
                        ));
                        if let Some(user) = &opts.username {
                            accounts.remove_login_token(user);
                            accounts.save();
                        }
                    }
                    TokenRejection::Retain => {
                        ui::status_println(format_args!(
                            "Stored login token was rejected ({result}); retaining saved token and falling back to password login."
                        ));
                    }
                }
                creds = None;
                creds_from_store = false;
                conn.close();
                continue;
            }

            if !result.is_ok() {
                ui::status_println(format_args!(""));
                return Err(Error::steam(result, "Unable to login to Steam3"));
            }
            ui::status_println(format_args!(" Done!"));

            let cell_id = if opts.cell_id == 0 {
                ui::status_println(format_args!(
                    "Using Steam3 suggested CellID: {}",
                    body.cell_id()
                ));
                body.cell_id()
            } else {
                opts.cell_id
            };

            let client = Arc::new(SteamClient {
                http,
                conn: RwLock::new(conn.clone()),
                reconnect_lock: tokio::sync::Mutex::new(()),
                creds: Mutex::new(current.clone()),
                remember_password: opts.remember_password,
                login_id: opts.login_id,
                cell_id: AtomicU32::new(cell_id),
                licenses: Mutex::new(None),
                licenses_notify: Notify::new(),
                cm_servers: Mutex::new(servers),
                cm_index: AtomicUsize::new(index),
                shutting_down: AtomicBool::new(false),
            });
            client.after_logon(&conn, &packet, &body, events);

            if !client.is_anonymous() {
                client.wait_for_licenses(Duration::from_secs(20)).await;
            }
            return Ok(client);
        }
    }

    fn after_logon(
        self: &Arc<Self>,
        conn: &Arc<CmConnection>,
        packet: &Packet,
        body: &CMsgClientLogonResponse,
        events: mpsc::UnboundedReceiver<Packet>,
    ) {
        let steamid = packet
            .header
            .steamid
            .filter(|&s| s != 0)
            .unwrap_or(body.client_supplied_steamid());
        conn.set_session(steamid, packet.header.client_sessionid());
        let hb = body
            .heartbeat_seconds()
            .max(body.legacy_out_of_game_heartbeat_seconds())
            .max(9);
        conn.spawn_heartbeat(Duration::from_secs(hb as u64));
        let weak = Arc::downgrade(self);
        tokio::spawn(event_pump(weak, events));
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    pub fn cell_id(&self) -> u32 {
        self.cell_id.load(Ordering::Relaxed)
    }

    pub fn is_anonymous(&self) -> bool {
        matches!(*self.creds.lock(), Credentials::Anonymous)
    }

    pub fn steamid(&self) -> u64 {
        self.conn.read().steamid()
    }

    pub fn is_anon_account(&self) -> bool {
        (self.steamid() >> 52) & 0xF == ACCOUNT_TYPE_ANON_USER
    }

    pub fn licenses(&self) -> Option<Vec<License>> {
        self.licenses.lock().clone()
    }

    async fn wait_for_licenses(&self, timeout: Duration) {
        let notified = self.licenses_notify.notified();
        if self.licenses.lock().is_some() {
            return;
        }
        let _ = tokio::time::timeout(timeout, notified).await;
    }

    /// Close the connection without sending `LogOff`, because an explicit `LogOff`
    /// can revoke refresh tokens saved for `-remember-password`.
    pub async fn disconnect(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.conn.read().close();
    }

    /// Current connection, reconnecting and logging on again if it dropped.
    async fn connection(self: &Arc<Self>) -> Result<Arc<CmConnection>> {
        let conn = self.conn.read().clone();
        if !conn.is_closed() {
            return Ok(conn);
        }
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::Disconnected);
        }
        let _guard = self.reconnect_lock.lock().await;
        let conn = self.conn.read().clone();
        if !conn.is_closed() {
            return Ok(conn);
        }

        ui::status_println(format_args!("Lost connection to Steam. Reconnecting"));
        let servers = self.cm_servers.lock().clone();
        let creds = self.creds.lock().clone();
        for attempt in 1..=10u64 {
            let start = self.cm_index.load(Ordering::Relaxed) + 1;
            let (conn, mut events, idx) = match connect_any(&servers, start).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::debug!("reconnect attempt {attempt} failed: {e}");
                    tokio::time::sleep(Duration::from_secs(attempt)).await;
                    continue;
                }
            };
            self.cm_index.store(idx, Ordering::Relaxed);
            match logon(&conn, &mut events, &creds, self.login_id, self.cell_id()).await {
                Ok((packet, body)) if EResult(body.eresult()).is_ok() => {
                    *self.conn.write() = conn.clone();
                    self.after_logon(&conn, &packet, &body, events);
                    tracing::debug!("reconnected to {}", conn.endpoint);
                    return Ok(conn);
                }
                Ok((_, body)) => {
                    let r = EResult(body.eresult());
                    if r != EResult::TRY_ANOTHER_CM && r != EResult::SERVICE_UNAVAILABLE {
                        return Err(Error::steam(r, "Unable to log on again after reconnecting"));
                    }
                }
                Err(e) => tracing::debug!("re-logon failed: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(attempt)).await;
        }
        Err(Error::other("Could not reconnect to Steam after 10 tries"))
    }

    /// Run `f` against the live connection, reconnecting and retrying on connection loss.
    async fn with_conn<T, F, Fut>(self: &Arc<Self>, f: F) -> Result<T>
    where
        F: Fn(Arc<CmConnection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let mut last = Error::Disconnected;
        for _ in 0..3 {
            let conn = self.connection().await?;
            match f(conn.clone()).await {
                Err(Error::Disconnected) => last = Error::Disconnected,
                Err(Error::Timeout(m)) => {
                    // A CM that stops answering is treated as dead.
                    conn.close();
                    last = Error::Timeout(m);
                }
                other => return other,
            }
        }
        Err(last)
    }

    async fn service<Req, Resp>(
        self: &Arc<Self>,
        method: &'static str,
        req: Req,
    ) -> Result<(EResult, Resp)>
    where
        Req: prost::Message + Clone + 'static,
        Resp: prost::Message + Default + 'static,
    {
        self.with_conn(|conn| {
            let req = req.clone();
            async move { conn.service(method, &req, true, DEFAULT_JOB_TIMEOUT).await }
        })
        .await
    }

    async fn job<Req, Resp>(self: &Arc<Self>, emsg: u32, req: Req, resp_emsg: u32) -> Result<Resp>
    where
        Req: prost::Message + Clone + 'static,
        Resp: prost::Message + Default + 'static,
    {
        self.with_conn(|conn| {
            let req = req.clone();
            async move {
                conn.job::<Resp>(emsg, &req, resp_emsg, DEFAULT_JOB_TIMEOUT)
                    .await
                    .map(|(_, r)| r)
            }
        })
        .await
    }

    // ---- PICS ----

    /// Returns (app tokens, package tokens, denied app ids).
    pub async fn pics_access_tokens(
        self: &Arc<Self>,
        apps: &[u32],
        packages: &[u32],
    ) -> Result<(HashMap<u32, u64>, HashMap<u32, u64>, Vec<u32>)> {
        let resp: CMsgClientPicsAccessTokenResponse = self
            .job(
                emsg::CLIENT_PICS_ACCESS_TOKEN_REQUEST,
                CMsgClientPicsAccessTokenRequest {
                    appids: apps.to_vec(),
                    packageids: packages.to_vec(),
                },
                emsg::CLIENT_PICS_ACCESS_TOKEN_RESPONSE,
            )
            .await?;
        let app_tokens = resp
            .app_access_tokens
            .iter()
            .map(|t| (t.appid(), t.access_token()))
            .collect();
        let pkg_tokens = resp
            .package_access_tokens
            .iter()
            .map(|t| (t.packageid(), t.access_token()))
            .collect();
        Ok((app_tokens, pkg_tokens, resp.app_denied_tokens))
    }

    pub async fn pics_product_info(
        self: &Arc<Self>,
        apps: &[(u32, u64)],
        packages: &[(u32, u64)],
    ) -> Result<ProductInfo> {
        let req = CMsgClientPicsProductInfoRequest {
            apps: apps
                .iter()
                .map(
                    |&(appid, token)| c_msg_client_pics_product_info_request::AppInfo {
                        appid: Some(appid),
                        access_token: Some(token),
                        only_public_obsolete: Some(false),
                    },
                )
                .collect(),
            packages: packages
                .iter()
                .map(
                    |&(id, token)| c_msg_client_pics_product_info_request::PackageInfo {
                        packageid: Some(id),
                        access_token: Some(token),
                    },
                )
                .collect(),
            meta_data_only: Some(false),
            ..Default::default()
        };
        let http = self.http.clone();
        self.with_conn(move |conn| {
            let req = req.clone();
            let http = http.clone();
            async move {
                let mut job = conn.start_job(emsg::CLIENT_PICS_PRODUCT_INFO_REQUEST, &req, None)?;
                let mut out = ProductInfo::default();
                loop {
                    let packet = job.next(PICS_TIMEOUT).await?;
                    let resp: CMsgClientPicsProductInfoResponse = packet.decode_body()?;
                    for app in &resp.apps {
                        let kv = parse_app_buffer(&http, &resp, app).await;
                        out.apps.insert(app.appid(), kv);
                    }
                    for id in &resp.unknown_appids {
                        out.apps.insert(*id, None);
                    }
                    for pkg in &resp.packages {
                        let buf = pkg.buffer.as_deref().unwrap_or_default();
                        let kv = if buf.len() >= 4 {
                            match KeyValue::parse_binary(&buf[4..]) {
                                Ok(kv) => Some(kv),
                                Err(e) => {
                                    tracing::debug!(
                                        "failed to parse package {}: {e}",
                                        pkg.packageid()
                                    );
                                    None
                                }
                            }
                        } else {
                            None
                        };
                        out.packages.insert(pkg.packageid(), kv);
                    }
                    for id in &resp.unknown_packageids {
                        out.packages.insert(*id, None);
                    }
                    if !resp.response_pending() {
                        break;
                    }
                }
                Ok(out)
            }
        })
        .await
    }

    pub async fn request_free_license(self: &Arc<Self>, app_id: u32) -> Result<bool> {
        let resp: CMsgClientRequestFreeLicenseResponse = self
            .job(
                emsg::CLIENT_REQUEST_FREE_LICENSE,
                CMsgClientRequestFreeLicense {
                    appids: vec![app_id],
                },
                emsg::CLIENT_REQUEST_FREE_LICENSE_RESPONSE,
            )
            .await?;
        Ok(resp.granted_appids.contains(&app_id))
    }

    pub async fn depot_decryption_key(
        self: &Arc<Self>,
        depot_id: u32,
        app_id: u32,
    ) -> Result<(EResult, Option<[u8; 32]>)> {
        let resp: CMsgClientGetDepotDecryptionKeyResponse = self
            .job(
                emsg::CLIENT_GET_DEPOT_DECRYPTION_KEY,
                CMsgClientGetDepotDecryptionKey {
                    depot_id: Some(depot_id),
                    app_id: Some(app_id),
                },
                emsg::CLIENT_GET_DEPOT_DECRYPTION_KEY_RESPONSE,
            )
            .await?;
        let result = EResult(resp.eresult());
        let key = resp
            .depot_encryption_key
            .as_deref()
            .and_then(|k| <[u8; 32]>::try_from(k).ok());
        Ok((result, key))
    }

    /// Returns beta branch name -> password hash.
    pub async fn check_app_beta_password(
        self: &Arc<Self>,
        app_id: u32,
        password: &str,
    ) -> Result<(EResult, HashMap<String, Vec<u8>>)> {
        let resp: CMsgClientCheckAppBetaPasswordResponse = self
            .job(
                emsg::CLIENT_CHECK_APP_BETA_PASSWORD,
                CMsgClientCheckAppBetaPassword {
                    app_id: Some(app_id),
                    betapassword: Some(password.to_string()),
                    ..Default::default()
                },
                emsg::CLIENT_CHECK_APP_BETA_PASSWORD_RESPONSE,
            )
            .await?;
        let map = resp
            .betapasswords
            .iter()
            .filter_map(|b| {
                Some((
                    b.betaname().to_string(),
                    hex::decode(b.betapassword()).ok()?,
                ))
            })
            .collect();
        Ok((EResult(resp.eresult()), map))
    }

    pub async fn pics_private_beta(
        self: &Arc<Self>,
        app_id: u32,
        access_token: u64,
        branch: &str,
        password_hash: &[u8],
    ) -> Result<(EResult, Option<KeyValue>)> {
        let resp: CMsgClientPicsPrivateBetaResponse = self
            .job(
                emsg::CLIENT_PICS_PRIVATE_BETA_REQUEST,
                CMsgClientPicsPrivateBetaRequest {
                    appid: Some(app_id),
                    access_token: Some(access_token),
                    beta_name: Some(branch.to_string()),
                    password_hash: Some(bytes::Bytes::copy_from_slice(password_hash)),
                },
                emsg::CLIENT_PICS_PRIVATE_BETA_RESPONSE,
            )
            .await?;
        let kv = resp
            .depot_section
            .as_deref()
            .filter(|b| !b.is_empty())
            .and_then(|b| KeyValue::parse_text(b).ok());
        Ok((EResult(resp.eresult()), kv))
    }

    // ---- Content server directory ----

    pub async fn servers_for_steampipe(self: &Arc<Self>) -> Result<Vec<CdnServerInfo>> {
        let (res, resp): (_, CContentServerDirectoryGetServersForSteamPipeResponse) = self
            .service(
                "ContentServerDirectory.GetServersForSteamPipe#1",
                CContentServerDirectoryGetServersForSteamPipeRequest {
                    cell_id: Some(self.cell_id()),
                    ..Default::default()
                },
            )
            .await?;
        if !res.is_ok() {
            return Err(Error::steam(res, "GetServersForSteamPipe failed"));
        }
        Ok(resp
            .servers
            .into_iter()
            .map(|s| CdnServerInfo {
                kind: s.r#type().to_string(),
                host: s.host().to_string(),
                vhost: s.vhost().to_string(),
                https: s.https_support() == "mandatory",
                cell_id: s.cell_id(),
                load: s.load(),
                weighted_load: s.weighted_load(),
                num_entries: s.num_entries_in_client_list(),
                use_as_proxy: s.use_as_proxy(),
                proxy_request_path_template: s.proxy_request_path_template().to_string(),
                allowed_app_ids: s.allowed_app_ids,
            })
            .collect())
    }

    pub async fn manifest_request_code(
        self: &Arc<Self>,
        depot_id: u32,
        app_id: u32,
        manifest_id: u64,
        branch: &str,
    ) -> Result<(EResult, u64)> {
        let branch = (!branch.eq_ignore_ascii_case("public")).then(|| branch.to_string());
        let (res, resp): (_, CContentServerDirectoryGetManifestRequestCodeResponse) = self
            .service(
                "ContentServerDirectory.GetManifestRequestCode#1",
                CContentServerDirectoryGetManifestRequestCodeRequest {
                    app_id: Some(app_id),
                    depot_id: Some(depot_id),
                    manifest_id: Some(manifest_id),
                    app_branch: branch,
                    branch_password_hash: None,
                },
            )
            .await?;
        if !res.is_ok() {
            tracing::debug!("GetManifestRequestCode returned {res}");
        }
        Ok((res, resp.manifest_request_code()))
    }

    /// Returns (result, token, expiration unix time).
    pub async fn cdn_auth_token(
        self: &Arc<Self>,
        app_id: u32,
        depot_id: u32,
        host: &str,
    ) -> Result<(EResult, String, u32)> {
        let (res, resp): (_, CContentServerDirectoryGetCdnAuthTokenResponse) = self
            .service(
                "ContentServerDirectory.GetCDNAuthToken#1",
                CContentServerDirectoryGetCdnAuthTokenRequest {
                    depot_id: Some(depot_id),
                    host_name: Some(host.to_string()),
                    app_id: Some(app_id),
                },
            )
            .await?;
        Ok((res, resp.token().to_string(), resp.expiration_time()))
    }

    // ---- Workshop / UGC ----

    pub async fn published_file_details(
        self: &Arc<Self>,
        app_id: u32,
        published_file_id: u64,
    ) -> Result<PublishedFileDetails> {
        let (res, resp): (_, CPublishedFileGetDetailsResponse) = self
            .service(
                "PublishedFile.GetDetails#1",
                CPublishedFileGetDetailsRequest {
                    publishedfileids: vec![published_file_id],
                    includechildren: Some(true),
                    appid: Some(app_id),
                    ..Default::default()
                },
            )
            .await?;
        if !res.is_ok() {
            return Err(Error::steam(
                res,
                format!("Failed to retrieve file details for pubfile {published_file_id}"),
            ));
        }
        resp.publishedfiledetails.into_iter().next().ok_or_else(|| {
            Error::other(format!(
                "No details returned for pubfile {published_file_id}"
            ))
        })
    }

    /// Returns `None` when the UGC handle is not a cloud file (it is then a depot manifest).
    pub async fn ugc_details(self: &Arc<Self>, ugc_id: u64) -> Result<Option<CCloudUserFile>> {
        let (res, resp): (_, CCloudGetFileDetailsResponse) = self
            .service(
                "Cloud.GetFileDetails#1",
                CCloudGetFileDetailsRequest {
                    ugcid: Some(ugc_id),
                    appid: None,
                },
            )
            .await?;
        if res == EResult::FILE_NOT_FOUND {
            return Ok(None);
        }
        if !res.is_ok() {
            return Err(Error::steam(
                res,
                format!("Failed to retrieve UGC details for {ugc_id}"),
            ));
        }
        Ok(resp.details)
    }

    pub fn remember_password(&self) -> bool {
        self.remember_password
    }
}

async fn event_pump(
    client: std::sync::Weak<SteamClient>,
    mut events: mpsc::UnboundedReceiver<Packet>,
) {
    while let Some(packet) = events.recv().await {
        let Some(client) = client.upgrade() else {
            return;
        };
        match packet.emsg {
            emsg::CLIENT_LICENSE_LIST => match packet.decode_body::<CMsgClientLicenseList>() {
                Ok(list) => {
                    let result = EResult(list.eresult());
                    if !result.is_ok() {
                        ui::status_println(format_args!("Unable to get license list: {result}"));
                        continue;
                    }
                    let licenses: Vec<License> = list
                        .licenses
                        .iter()
                        .map(|l| License {
                            package_id: l.package_id(),
                            access_token: l.access_token(),
                        })
                        .collect();
                    let first = client.licenses.lock().is_none();
                    if first {
                        ui::status_println(format_args!(
                            "Got {} licenses for account!",
                            licenses.len()
                        ));
                    }
                    *client.licenses.lock() = Some(licenses);
                    client.licenses_notify.notify_waiters();
                }
                Err(e) => tracing::debug!("bad license list: {e}"),
            },
            emsg::CLIENT_LOGGED_OFF => {
                let r = packet
                    .decode_body::<CMsgClientLoggedOff>()
                    .map(|m| EResult(m.eresult()))
                    .unwrap_or(EResult::FAIL);
                if !client.shutting_down.load(Ordering::SeqCst) {
                    tracing::info!("Logged off by Steam: {r}");
                }
                client.conn.read().close();
            }
            other => tracing::trace!("unhandled CM message {other}"),
        }
    }
}

async fn prompt_password(user: &str) -> Result<String> {
    let user = user.to_string();
    tokio::task::spawn_blocking(move || {
        loop {
            let p = ui::read_password(&format!("Enter account password for \"{user}\": "))?;
            if !p.is_empty() {
                return Ok(p);
            }
        }
    })
    .await
    .map_err(|e| Error::other(format!("password prompt failed: {e}")))?
}

/// Try CM servers starting at `start` (wrapping), a few at a time, returning the first that connects.
async fn connect_any(
    servers: &[String],
    start: usize,
) -> Result<(Arc<CmConnection>, mpsc::UnboundedReceiver<Packet>, usize)> {
    if servers.is_empty() {
        return Err(Error::other("no CM servers available"));
    }
    let n = servers.len();
    let mut last_err = Error::Disconnected;
    // Race small batches so one dead server does not stall startup.
    for batch in 0..(n.min(12).div_ceil(3)) {
        let mut set = tokio::task::JoinSet::new();
        for k in 0..3 {
            let idx = (start + batch * 3 + k) % n;
            let ep = servers[idx].clone();
            set.spawn(async move { (idx, CmConnection::connect(&ep).await) });
        }
        while let Some(res) = set.join_next().await {
            match res {
                Ok((idx, Ok((conn, events)))) => {
                    set.abort_all();
                    tracing::debug!("connected to CM {}", conn.endpoint);
                    return Ok((conn, events, idx));
                }
                Ok((_, Err(e))) => last_err = e,
                Err(_) => {}
            }
        }
    }
    Err(last_err)
}

fn machine_id() -> Vec<u8> {
    use sha1::{Digest, Sha1};
    let host = hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut out = Vec::new();
    out.push(0);
    out.extend_from_slice(b"MessageObject\0");
    for key in ["BB3", "FF2", "3B3"] {
        let h = Sha1::digest(format!("DepotDownloader-rs/{host}/{key}").as_bytes());
        out.push(1);
        out.extend_from_slice(key.as_bytes());
        out.push(0);
        out.extend_from_slice(hex::encode(h).as_bytes());
        out.push(0);
    }
    out.push(8);
    out.push(8);
    out
}

async fn logon(
    conn: &Arc<CmConnection>,
    events: &mut mpsc::UnboundedReceiver<Packet>,
    creds: &Credentials,
    login_id: u32,
    cell_id: u32,
) -> Result<(Packet, CMsgClientLogonResponse)> {
    let mut body = CMsgClientLogon {
        protocol_version: Some(PROTOCOL_VERSION),
        client_os_type: Some(auth::os_type() as u32),
        client_language: Some("english".into()),
        cell_id: Some(cell_id),
        machine_id: Some(machine_id().into()),
        ..Default::default()
    };
    let steamid = match creds {
        Credentials::Anonymous => STEAMID_ANON,
        Credentials::User {
            account,
            refresh_token,
        } => {
            body.account_name = Some(account.clone());
            body.access_token = Some(refresh_token.clone());
            body.should_remember_password = Some(false);
            body.obfuscated_private_ip = Some(CMsgIpAddress {
                ip: Some(c_msg_ip_address::Ip::V4(login_id)),
            });
            body.deprecated_obfustucated_private_ip = Some(login_id);
            body.client_package_version = Some(1771);
            body.supports_rate_limit_response = Some(true);
            body.machine_name = hostname::get()
                .ok()
                .map(|h| h.to_string_lossy().into_owned());
            STEAMID_INDIVIDUAL_DESKTOP
        }
    };
    let header = CMsgProtoBufHeader {
        steamid: Some(steamid),
        client_sessionid: Some(0),
        ..Default::default()
    };
    conn.send_with_header(emsg::CLIENT_LOGON, header, &body)?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let packet = match tokio::time::timeout_at(deadline, events.recv()).await {
            Err(_) => return Err(Error::Timeout("waiting for logon response".into())),
            Ok(None) => return Err(Error::Disconnected),
            Ok(Some(p)) => p,
        };
        if packet.emsg == emsg::CLIENT_LOG_ON_RESPONSE {
            let resp: CMsgClientLogonResponse = packet.decode_body()?;
            return Ok((packet, resp));
        }
        if packet.emsg == emsg::CLIENT_LOGGED_OFF {
            let r = packet
                .decode_body::<CMsgClientLoggedOff>()
                .map(|m| m.eresult())
                .unwrap_or(2);
            return Err(Error::steam(EResult(r), "Logged off during logon"));
        }
    }
}

async fn parse_app_buffer(
    http: &reqwest::Client,
    resp: &CMsgClientPicsProductInfoResponse,
    app: &c_msg_client_pics_product_info_response::AppInfo,
) -> Option<KeyValue> {
    let buf = app.buffer.as_deref().unwrap_or_default();
    if !buf.is_empty() {
        return match KeyValue::parse_text(buf) {
            Ok(kv) => Some(kv),
            Err(e) => {
                tracing::debug!("failed to parse appinfo for {}: {e}", app.appid());
                None
            }
        };
    }
    // Large app info may be served over HTTP instead of inline.
    let host = resp.http_host();
    let sha = app.sha.as_deref().unwrap_or_default();
    if host.is_empty() || sha.is_empty() {
        return None;
    }
    let url = format!(
        "http://{host}/appinfo/{}/sha/{}.txt.gz",
        app.appid(),
        hex::encode(sha)
    );
    let data = http
        .get(&url)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .bytes()
        .await
        .ok()?;
    let mut raw = Vec::new();
    flate2::read::GzDecoder::new(&data[..])
        .read_to_end(&mut raw)
        .ok()?;
    KeyValue::parse_text(&raw).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_rejection_retains_access_denied_and_removes_invalid_tokens() {
        assert_eq!(
            classify_token_rejection(EResult::ACCESS_DENIED),
            Some(TokenRejection::Retain)
        );
        for code in [
            EResult::INVALID_PASSWORD,
            EResult::INVALID_SIGNATURE,
            EResult::EXPIRED,
            EResult::REVOKED,
        ] {
            assert_eq!(classify_token_rejection(code), Some(TokenRejection::Remove));
        }
        assert_eq!(classify_token_rejection(EResult::SERVICE_UNAVAILABLE), None);
        assert_eq!(classify_token_rejection(EResult::TRY_ANOTHER_CM), None);
    }

    #[test]
    fn qr_login_saves_token_without_remember_flag() {
        assert!(should_save_login_token(false, true));
        assert!(should_save_login_token(true, false));
        assert!(should_save_login_token(true, true));
        assert!(!should_save_login_token(false, false));
    }
}
