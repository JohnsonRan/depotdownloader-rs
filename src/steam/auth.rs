//! The `Authentication` unified service: password (with Steam Guard) and QR logins that
//! yield a refresh token, which is then used for `ClientLogon`.

use std::time::Duration;

use base64::Engine;

use super::connection::{CmConnection, DEFAULT_JOB_TIMEOUT};
use super::eresult::EResult;
use crate::error::{Error, Result};
use crate::proto::*;
use crate::ui;

const PLATFORM_STEAM_CLIENT: i32 = 1;
const PERSISTENCE_EPHEMERAL: i32 = 0;
const PERSISTENCE_PERSISTENT: i32 = 1;

const GUARD_NONE: i32 = 1;
const GUARD_EMAIL_CODE: i32 = 2;
const GUARD_DEVICE_CODE: i32 = 3;
const GUARD_DEVICE_CONFIRMATION: i32 = 4;
const GUARD_EMAIL_CONFIRMATION: i32 = 5;
const GUARD_MACHINE_TOKEN: i32 = 6;

pub const DEVICE_FRIENDLY_NAME: &str = "DepotDownloader-rs";

pub struct AuthResult {
    pub account_name: String,
    pub refresh_token: String,
    pub new_guard_data: Option<String>,
}

#[derive(Clone, Copy)]
pub struct AuthOptions {
    pub persistent: bool,
    /// Prefer typing a code over approving the login in the Steam mobile app.
    pub no_mobile: bool,
}

pub fn os_type() -> i32 {
    if cfg!(windows) {
        16 // Windows10
    } else if cfg!(target_os = "macos") {
        -102 // MacOSUnknown
    } else {
        -203 // LinuxUnknown
    }
}

fn device_details() -> CAuthenticationDeviceDetails {
    CAuthenticationDeviceDetails {
        device_friendly_name: Some(DEVICE_FRIENDLY_NAME.to_string()),
        platform_type: Some(PLATFORM_STEAM_CLIENT),
        os_type: Some(os_type()),
        ..Default::default()
    }
}

async fn call<Req: prost::Message, Resp: prost::Message + Default>(
    conn: &CmConnection,
    method: &str,
    req: &Req,
) -> Result<(EResult, Resp)> {
    conn.service(method, req, false, DEFAULT_JOB_TIMEOUT).await
}

fn encrypt_password(modulus_hex: &str, exponent_hex: &str, password: &str) -> Result<String> {
    use rsa::{BoxedUint, PublicKey};
    let n =
        hex::decode(modulus_hex).map_err(|e| Error::Protocol(format!("bad RSA modulus: {e}")))?;
    let e =
        hex::decode(exponent_hex).map_err(|e| Error::Protocol(format!("bad RSA exponent: {e}")))?;
    let key = PublicKey::new(
        BoxedUint::from_be_slice_vartime(&n),
        BoxedUint::from_be_slice_vartime(&e),
    )
    .map_err(|e| Error::Protocol(format!("bad RSA key: {e}")))?;
    let enc = key
        .pkcs1v15_encrypt(password.as_bytes())
        .map_err(|e| Error::Protocol(format!("RSA encryption failed: {e}")))?;
    Ok(base64::engine::general_purpose::STANDARD.encode(enc))
}

struct Session {
    client_id: u64,
    request_id: bytes::Bytes,
    interval: Duration,
    steamid: u64,
    confirmations: Vec<CAuthenticationAllowedConfirmation>,
}

/// Username + password login, handling Steam Guard prompts on the console.
pub async fn login_with_credentials(
    conn: &CmConnection,
    username: &str,
    password: &str,
    guard_data: Option<String>,
    opts: AuthOptions,
) -> Result<AuthResult> {
    let (res, key): (_, CAuthenticationGetPasswordRsaPublicKeyResponse) = call(
        conn,
        "Authentication.GetPasswordRSAPublicKey#1",
        &CAuthenticationGetPasswordRsaPublicKeyRequest {
            account_name: Some(username.to_string()),
        },
    )
    .await?;
    if !res.is_ok() {
        return Err(Error::steam(res, "Failed to get password RSA key"));
    }
    let encrypted = encrypt_password(key.publickey_mod(), key.publickey_exp(), password)?;

    let req = CAuthenticationBeginAuthSessionViaCredentialsRequest {
        account_name: Some(username.to_string()),
        encrypted_password: Some(encrypted),
        encryption_timestamp: Some(key.timestamp()),
        persistence: Some(if opts.persistent {
            PERSISTENCE_PERSISTENT
        } else {
            PERSISTENCE_EPHEMERAL
        }),
        website_id: Some("Client".to_string()),
        guard_data,
        device_details: Some(device_details()),
        ..Default::default()
    };
    let (res, resp): (_, CAuthenticationBeginAuthSessionViaCredentialsResponse) = call(
        conn,
        "Authentication.BeginAuthSessionViaCredentials#1",
        &req,
    )
    .await?;
    if !res.is_ok() {
        return Err(Error::steam(res, "Authentication failed"));
    }

    let session = Session {
        client_id: resp.client_id(),
        request_id: resp.request_id.clone().unwrap_or_default(),
        interval: interval(resp.interval()),
        steamid: resp.steamid(),
        confirmations: sort_confirmations(resp.allowed_confirmations),
    };
    wait_for_result(conn, session, opts, None).await
}

/// QR code login; the code is redrawn whenever Steam rotates the challenge URL.
pub async fn login_with_qr(conn: &CmConnection, opts: AuthOptions) -> Result<AuthResult> {
    let req = CAuthenticationBeginAuthSessionViaQrRequest {
        website_id: Some("Client".to_string()),
        device_details: Some(device_details()),
        ..Default::default()
    };
    let (res, resp): (_, CAuthenticationBeginAuthSessionViaQrResponse) =
        call(conn, "Authentication.BeginAuthSessionViaQR#1", &req).await?;
    if !res.is_ok() {
        return Err(Error::steam(res, "Failed to begin QR auth session"));
    }

    ui::display_qr(resp.challenge_url());

    let session = Session {
        client_id: resp.client_id(),
        request_id: resp.request_id.clone().unwrap_or_default(),
        interval: interval(resp.interval()),
        steamid: 0,
        confirmations: sort_confirmations(resp.allowed_confirmations),
    };
    wait_for_result(conn, session, opts, Some(())).await
}

fn interval(secs: f32) -> Duration {
    if secs.is_finite() && secs > 0.0 {
        Duration::from_secs_f32(secs)
    } else {
        Duration::from_secs(5)
    }
}

fn sort_confirmations(
    mut c: Vec<CAuthenticationAllowedConfirmation>,
) -> Vec<CAuthenticationAllowedConfirmation> {
    let rank = |t: i32| match t {
        GUARD_NONE => 0,
        GUARD_DEVICE_CONFIRMATION => 1,
        GUARD_DEVICE_CODE => 2,
        GUARD_EMAIL_CODE => 3,
        GUARD_EMAIL_CONFIRMATION => 4,
        GUARD_MACHINE_TOKEN => 5,
        _ => 6,
    };
    c.sort_by_key(|x| rank(x.confirmation_type.unwrap_or(0)));
    c
}

async fn wait_for_result(
    conn: &CmConnection,
    mut session: Session,
    opts: AuthOptions,
    qr: Option<()>,
) -> Result<AuthResult> {
    let mut preferred = session
        .confirmations
        .first()
        .cloned()
        .ok_or_else(|| Error::other("There are no allowed confirmations"))?;

    if preferred.confirmation_type.unwrap_or(0) == GUARD_DEVICE_CONFIRMATION && qr.is_none() {
        if opts.no_mobile {
            preferred = session.confirmations.get(1).cloned().ok_or_else(|| {
                Error::other("-no-mobile was given, but the Steam mobile app is the only available confirmation method")
            })?;
        } else {
            eprintln!("STEAM GUARD! Use the Steam Mobile App to confirm your sign in...");
        }
    }

    let mut poll_loop = qr.is_some();
    match preferred.confirmation_type.unwrap_or(0) {
        GUARD_NONE => {}
        t @ (GUARD_EMAIL_CODE | GUARD_DEVICE_CODE) if qr.is_none() => {
            let invalid = if t == GUARD_EMAIL_CODE {
                EResult::INVALID_LOGIN_AUTH_CODE
            } else {
                EResult::TWO_FACTOR_CODE_MISMATCH
            };
            let mut previous_wrong = false;
            loop {
                if previous_wrong {
                    eprintln!("The previous 2-factor auth code you have provided is incorrect.");
                }
                let prompt = if t == GUARD_EMAIL_CODE {
                    format!(
                        "STEAM GUARD! Please enter the auth code sent to the email at {}: ",
                        preferred.associated_message()
                    )
                } else {
                    "STEAM GUARD! Please enter your 2-factor auth code from your authenticator app: ".to_string()
                };
                let code = ui::prompt_line(&prompt).await?;
                if code.is_empty() {
                    return Err(Error::other("No code was provided"));
                }
                let (res, _): (
                    _,
                    CAuthenticationUpdateAuthSessionWithSteamGuardCodeResponse,
                ) = call(
                    conn,
                    "Authentication.UpdateAuthSessionWithSteamGuardCode#1",
                    &CAuthenticationUpdateAuthSessionWithSteamGuardCodeRequest {
                        client_id: Some(session.client_id),
                        steamid: Some(session.steamid),
                        code: Some(code),
                        code_type: Some(t),
                    },
                )
                .await?;
                if res == invalid {
                    previous_wrong = true;
                    continue;
                }
                if !res.is_ok() {
                    return Err(Error::steam(res, "Failed to submit Steam Guard code"));
                }
                break;
            }
        }
        GUARD_DEVICE_CONFIRMATION => poll_loop = true,
        other if qr.is_some() => {
            tracing::debug!("QR session reports confirmation type {other}; polling");
        }
        other => {
            return Err(Error::other(format!(
                "Unsupported confirmation type {other}"
            )));
        }
    }

    loop {
        if poll_loop {
            tokio::time::sleep(session.interval).await;
        }
        let (res, resp): (_, CAuthenticationPollAuthSessionStatusResponse) = call(
            conn,
            "Authentication.PollAuthSessionStatus#1",
            &CAuthenticationPollAuthSessionStatusRequest {
                client_id: Some(session.client_id),
                request_id: Some(session.request_id.clone()),
                ..Default::default()
            },
        )
        .await?;
        if !res.is_ok() {
            return Err(Error::steam(res, "Failed to poll authentication status"));
        }
        if resp.new_client_id() != 0 {
            session.client_id = resp.new_client_id();
        }
        if qr.is_some() && !resp.new_challenge_url().is_empty() {
            ui::status_println(format_args!(""));
            ui::status_println(format_args!("The QR code has changed:"));
            ui::display_qr(resp.new_challenge_url());
        }
        if !resp.refresh_token().is_empty() {
            return Ok(AuthResult {
                account_name: resp.account_name().to_string(),
                refresh_token: resp.refresh_token().to_string(),
                new_guard_data: resp.new_guard_data.clone().filter(|g| !g.is_empty()),
            });
        }
        if !poll_loop {
            return Err(Error::steam(EResult::FAIL, "Authentication failed"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypt_password_produces_modulus_sized_ciphertext() {
        let mut modulus = [0u8; 128];
        modulus[0] = 0x9f;
        modulus[127] = 0x01;
        let enc = encrypt_password(&hex::encode(modulus), "010001", "secret-pass").unwrap();
        let raw = base64::engine::general_purpose::STANDARD
            .decode(enc)
            .unwrap();
        assert_eq!(raw.len(), 128);
    }
}
