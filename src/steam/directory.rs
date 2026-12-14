//! CM server discovery through the Steam Web API.

use serde::Deserialize;

use crate::error::{Error, Result};

#[derive(Deserialize)]
struct Envelope {
    response: ListResponse,
}

#[derive(Deserialize)]
struct ListResponse {
    #[serde(default)]
    serverlist: Vec<CmServer>,
    #[serde(default)]
    success: bool,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize, Clone, Debug)]
pub struct CmServer {
    pub endpoint: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub dc: String,
    #[serde(default)]
    pub wtd_load: f64,
}

/// Fallback endpoints used if the directory API is unreachable.
const FALLBACK: &[&str] = &[
    "cmp1-fra1.steamserver.net:443",
    "cmp2-fra1.steamserver.net:443",
    "cmp1-ams1.steamserver.net:443",
    "cmp1-iad1.steamserver.net:443",
    "cmp1-sea1.steamserver.net:443",
];

/// Return WebSocket CM endpoints (`host:port`) in Steam's order of preference.
pub async fn websocket_servers(http: &reqwest::Client, cell_id: u32) -> Vec<String> {
    match fetch(http, cell_id).await {
        Ok(list) if !list.is_empty() => list,
        Ok(_) => FALLBACK.iter().map(|s| s.to_string()).collect(),
        Err(e) => {
            tracing::warn!("Failed to fetch CM server list ({e}); using built-in fallback list");
            FALLBACK.iter().map(|s| s.to_string()).collect()
        }
    }
}

async fn fetch(http: &reqwest::Client, cell_id: u32) -> Result<Vec<String>> {
    let url = format!(
        "https://api.steampowered.com/ISteamDirectory/GetCMListForConnect/v1/?cellid={cell_id}&cmtype=websockets&realm=steamglobal&maxcount=40"
    );
    let resp = http.get(url).send().await?.error_for_status()?;
    let env: Envelope = resp.json().await?;
    if !env.response.success {
        return Err(Error::Protocol(format!(
            "GetCMListForConnect failed: {}",
            env.response.message
        )));
    }
    Ok(env
        .response
        .serverlist
        .into_iter()
        .filter(|s| s.kind == "websockets")
        .map(|s| s.endpoint)
        .collect())
}
