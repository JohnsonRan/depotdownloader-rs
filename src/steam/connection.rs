//! A single WebSocket connection to a Steam CM server: framing, `CMsgMulti` unpacking,
//! job routing and heartbeats. Higher level logic lives in [`super::client`].

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use prost::Message;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use super::emsg;
use super::eresult::EResult;
use crate::error::{Error, Result};
use crate::proto::{CMsgClientHeartBeat, CMsgClientHello, CMsgMulti, CMsgProtoBufHeader};

pub const PROTOCOL_VERSION: u32 = 65581;
const NO_JOB: u64 = u64::MAX;
pub const DEFAULT_JOB_TIMEOUT: Duration = Duration::from_secs(30);

/// A decoded message received from the CM.
#[derive(Debug, Clone)]
pub struct Packet {
    pub emsg: u32,
    pub header: CMsgProtoBufHeader,
    pub body: Bytes,
}

impl Packet {
    pub fn decode_body<M: Message + Default>(&self) -> Result<M> {
        Ok(M::decode(self.body.clone())?)
    }

    pub fn eresult(&self) -> EResult {
        EResult(self.header.eresult())
    }
}

struct Shared {
    steamid: AtomicU64,
    session_id: AtomicI32,
    next_job: AtomicU64,
    jobs: Mutex<HashMap<u64, mpsc::UnboundedSender<Packet>>>,
    events: Mutex<Option<mpsc::UnboundedSender<Packet>>>,
    closed: AtomicBool,
    closed_tx: watch::Sender<bool>,
}

impl Shared {
    fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.jobs.lock().clear();
            self.events.lock().take();
            let _ = self.closed_tx.send(true);
        }
    }
}

pub struct CmConnection {
    pub endpoint: String,
    out_tx: mpsc::UnboundedSender<Vec<u8>>,
    shared: Arc<Shared>,
    closed_rx: watch::Receiver<bool>,
}

impl CmConnection {
    /// Connect to `wss://{endpoint}/cmsocket/` and send ClientHello. Unsolicited messages
    /// (logon responses, license lists, ...) are delivered on the returned receiver.
    pub async fn connect(
        endpoint: &str,
    ) -> Result<(Arc<CmConnection>, mpsc::UnboundedReceiver<Packet>)> {
        let url = format!("wss://{endpoint}/cmsocket/");
        let (ws, _) = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_tungstenite::connect_async(url.as_str()),
        )
        .await
        .map_err(|_| Error::Timeout(format!("connecting to CM {endpoint}")))?
        .map_err(|e| Error::Protocol(format!("WebSocket connect to {endpoint} failed: {e}")))?;

        let (mut sink, mut stream) = ws.split();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (closed_tx, closed_rx) = watch::channel(false);

        let shared = Arc::new(Shared {
            steamid: AtomicU64::new(0),
            session_id: AtomicI32::new(0),
            next_job: AtomicU64::new(1),
            jobs: Mutex::new(HashMap::new()),
            events: Mutex::new(Some(events_tx)),
            closed: AtomicBool::new(false),
            closed_tx,
        });

        // Writer task.
        {
            let shared = shared.clone();
            let mut closed = closed_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        msg = out_rx.recv() => match msg {
                            Some(data) => {
                                if sink.send(WsMessage::Binary(data.into())).await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        },
                        _ = closed.changed() => break,
                    }
                }
                let _ = sink.close().await;
                shared.close();
            });
        }

        // Reader task.
        {
            let shared = shared.clone();
            let endpoint = endpoint.to_string();
            tokio::spawn(async move {
                while let Some(msg) = stream.next().await {
                    match msg {
                        Ok(WsMessage::Binary(data)) => {
                            if let Err(e) = dispatch(&shared, data) {
                                tracing::debug!(
                                    "dropping malformed CM message from {endpoint}: {e}"
                                );
                            }
                        }
                        Ok(WsMessage::Close(frame)) => {
                            tracing::debug!("CM {endpoint} closed the connection: {frame:?}");
                            break;
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::debug!("CM {endpoint} read error: {e}");
                            break;
                        }
                    }
                }
                shared.close();
            });
        }

        let conn = Arc::new(CmConnection {
            endpoint: endpoint.to_string(),
            out_tx,
            shared,
            closed_rx,
        });

        conn.send(
            emsg::CLIENT_HELLO,
            &CMsgClientHello {
                protocol_version: Some(PROTOCOL_VERSION),
            },
        )?;

        Ok((conn, events_rx))
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::SeqCst)
    }

    /// Resolves once the connection has closed.
    pub async fn closed(&self) {
        let mut rx = self.closed_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub fn close(&self) {
        self.shared.close();
    }

    pub fn set_session(&self, steamid: u64, session_id: i32) {
        self.shared.steamid.store(steamid, Ordering::SeqCst);
        self.shared.session_id.store(session_id, Ordering::SeqCst);
    }

    pub fn steamid(&self) -> u64 {
        self.shared.steamid.load(Ordering::SeqCst)
    }

    fn base_header(&self) -> CMsgProtoBufHeader {
        CMsgProtoBufHeader {
            steamid: Some(self.shared.steamid.load(Ordering::SeqCst)),
            client_sessionid: Some(self.shared.session_id.load(Ordering::SeqCst)),
            ..Default::default()
        }
    }

    fn send_raw(&self, emsg: u32, header: &CMsgProtoBufHeader, body: &impl Message) -> Result<()> {
        if self.is_closed() {
            return Err(Error::Disconnected);
        }
        let hlen = header.encoded_len();
        let mut buf = Vec::with_capacity(8 + hlen + body.encoded_len());
        buf.extend_from_slice(&(emsg | emsg::PROTO_MASK).to_le_bytes());
        buf.extend_from_slice(&(hlen as u32).to_le_bytes());
        header.encode(&mut buf).expect("vec has capacity");
        body.encode(&mut buf).expect("vec has capacity");
        self.out_tx.send(buf).map_err(|_| Error::Disconnected)
    }

    /// Send a message without expecting a reply.
    pub fn send(&self, emsg: u32, body: &impl Message) -> Result<()> {
        self.send_raw(emsg, &self.base_header(), body)
    }

    /// Send with an explicit header (used by logon, which sets the steamid itself).
    pub fn send_with_header(
        &self,
        emsg: u32,
        header: CMsgProtoBufHeader,
        body: &impl Message,
    ) -> Result<()> {
        self.send_raw(emsg, &header, body)
    }

    fn register_job(&self) -> (u64, JobGuard) {
        let id = self.shared.next_job.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.shared.jobs.lock().insert(id, tx);
        (
            id,
            JobGuard {
                id,
                shared: self.shared.clone(),
                rx,
            },
        )
    }

    /// Start a job and return a guard yielding every response routed to it.
    pub fn start_job(
        &self,
        emsg: u32,
        body: &impl Message,
        target_job_name: Option<&str>,
    ) -> Result<JobGuard> {
        let (id, guard) = self.register_job();
        let mut header = self.base_header();
        header.jobid_source = Some(id);
        header.target_job_name = target_job_name.map(str::to_string);
        self.send_raw(emsg, &header, body)?;
        Ok(guard)
    }

    /// Send a job and wait for the first response with `resp_emsg`.
    pub async fn job<Resp: Message + Default>(
        &self,
        emsg: u32,
        body: &impl Message,
        resp_emsg: u32,
        timeout: Duration,
    ) -> Result<(Packet, Resp)> {
        let mut guard = self.start_job(emsg, body, None)?;
        let packet = guard.next(timeout).await?;
        if packet.emsg != resp_emsg {
            return Err(Error::Protocol(format!(
                "expected EMsg {resp_emsg} in reply to {emsg}, got {}",
                packet.emsg
            )));
        }
        let resp = packet.decode_body::<Resp>()?;
        Ok((packet, resp))
    }

    /// Call a unified service method such as `ContentServerDirectory.GetManifestRequestCode#1`.
    pub async fn service<Req: Message, Resp: Message + Default>(
        &self,
        method: &str,
        req: &Req,
        authed: bool,
        timeout: Duration,
    ) -> Result<(EResult, Resp)> {
        let emsg = if authed {
            emsg::SERVICE_METHOD_CALL_FROM_CLIENT
        } else {
            emsg::SERVICE_METHOD_CALL_FROM_CLIENT_NON_AUTHED
        };
        let mut guard = self.start_job(emsg, req, Some(method))?;
        let packet = guard.next(timeout).await?;
        let result = packet.eresult();
        let resp = if packet.body.is_empty() {
            Resp::default()
        } else {
            packet.decode_body::<Resp>()?
        };
        Ok((result, resp))
    }

    /// Keep the session alive. Runs until the connection closes.
    pub fn spawn_heartbeat(self: &Arc<Self>, interval: Duration) {
        let conn = Arc::downgrade(self);
        let interval = interval.max(Duration::from_secs(5));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(conn) = conn.upgrade() else { break };
                if conn
                    .send(
                        emsg::CLIENT_HEART_BEAT,
                        &CMsgClientHeartBeat {
                            send_reply: Some(false),
                        },
                    )
                    .is_err()
                {
                    break;
                }
            }
        });
    }
}

impl Drop for CmConnection {
    fn drop(&mut self) {
        self.shared.close();
    }
}

/// Receives the responses for one job; unregisters the job when dropped.
pub struct JobGuard {
    id: u64,
    shared: Arc<Shared>,
    rx: mpsc::UnboundedReceiver<Packet>,
}

impl JobGuard {
    pub async fn next(&mut self, timeout: Duration) -> Result<Packet> {
        match tokio::time::timeout(timeout, self.rx.recv()).await {
            Err(_) => Err(Error::Timeout(format!("job {} got no response", self.id))),
            Ok(None) => Err(Error::Disconnected),
            Ok(Some(p)) if p.emsg == emsg::DEST_JOB_FAILED => Err(Error::Protocol(
                "CM reported the job's destination failed".into(),
            )),
            Ok(Some(p)) => Ok(p),
        }
    }
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        self.shared.jobs.lock().remove(&self.id);
    }
}

fn dispatch(shared: &Shared, data: Bytes) -> Result<()> {
    let packet = decode_packet(data)?;
    if packet.emsg == emsg::MULTI {
        let multi = CMsgMulti::decode(packet.body)?;
        let mut payload: Bytes = multi.message_body.unwrap_or_default();
        if multi.size_unzipped.unwrap_or(0) > 0 {
            let mut out = Vec::with_capacity(multi.size_unzipped.unwrap_or(0) as usize);
            flate2::read::GzDecoder::new(&payload[..]).read_to_end(&mut out)?;
            payload = Bytes::from(out);
        }
        while payload.remaining() >= 4 {
            let len = payload.get_u32_le() as usize;
            if len > payload.remaining() {
                return Err(Error::Corrupt("truncated message inside CMsgMulti".into()));
            }
            let sub = payload.split_to(len);
            dispatch(shared, sub)?;
        }
        return Ok(());
    }

    let target = packet.header.jobid_target.unwrap_or(NO_JOB);
    if target != NO_JOB
        && let Some(tx) = shared.jobs.lock().get(&target)
    {
        let _ = tx.send(packet);
        return Ok(());
    }
    if let Some(tx) = shared.events.lock().as_ref() {
        let _ = tx.send(packet);
    }
    Ok(())
}

fn decode_packet(mut data: Bytes) -> Result<Packet> {
    if data.len() < 4 {
        return Err(Error::Corrupt("CM message too short".into()));
    }
    let raw = (&data[..4]).get_u32_le();
    let emsg = raw & !emsg::PROTO_MASK;
    if raw & emsg::PROTO_MASK != 0 {
        if data.len() < 8 {
            return Err(Error::Corrupt("CM message too short".into()));
        }
        let hlen = (&data[4..8]).get_u32_le() as usize;
        if data.len() < 8 + hlen {
            return Err(Error::Corrupt("CM header truncated".into()));
        }
        data.advance(8);
        let header = CMsgProtoBufHeader::decode(data.split_to(hlen))?;
        Ok(Packet {
            emsg,
            header,
            body: data,
        })
    } else {
        // Legacy (non-protobuf) messages: ExtendedClientMsgHdr is 36 bytes, MsgHdr is 20.
        let (target, source, hdr_len) = if data.len() >= 36 && data[4] == 36 {
            (
                (&data[7..15]).get_u64_le(),
                (&data[15..23]).get_u64_le(),
                36,
            )
        } else if data.len() >= 20 {
            (
                (&data[4..12]).get_u64_le(),
                (&data[12..20]).get_u64_le(),
                20,
            )
        } else {
            return Err(Error::Corrupt("legacy CM message too short".into()));
        };
        data.advance(hdr_len);
        Ok(Packet {
            emsg,
            header: CMsgProtoBufHeader {
                jobid_target: Some(target),
                jobid_source: Some(source),
                ..Default::default()
            },
            body: data,
        })
    }
}
