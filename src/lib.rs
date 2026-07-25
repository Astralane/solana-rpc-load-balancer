//! Slot-aware RPC load balancer over a set of Solana RPC nodes.
//! Adapted from jito-relayer code.
//!
//! It subscribes to slot updates on every configured node and always hands back
//! the client for the node with the highest observed slot. Two flavors:
//!
//! - [`RpcLoadBalancer`] (this module): **blocking** client, stopped via an
//!   `Arc<AtomicBool>` exit flag.
//! - [`nonblocking::RpcLoadBalancer`]: **async** (nonblocking) client, stopped
//!   via a [`tokio_util::sync::CancellationToken`].
//!
//! Both share the same slot-subscription machinery (std threads + blocking
//! pubsub) and only differ in the kind of RPC client they vend and how they are
//! told to stop.

pub mod nonblocking;

use {
    crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError},
    serde::{Deserialize, Serialize},
    solana_client::{pubsub_client::PubsubClient, rpc_client::RpcClient},
    solana_clock::Slot,
    solana_commitment_config::{CommitmentConfig, CommitmentLevel},
    std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicBool, AtomicU64, Ordering},
            Arc,
        },
        thread::{sleep, Builder, JoinHandle},
        time::{Duration, Instant},
    },
    tracing::{error, info, warn},
    url::Url,
};

pub(crate) type AtomicSlot = AtomicU64;

/// Tuple of server (ws url) and its current slot.
pub(crate) type ServerSlotInfo = Arc<(Url, AtomicSlot)>;

pub(crate) const SLOT_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const DISCONNECT_WEBSOCKET_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(90);
pub const SLOT_QUEUE_CAPACITY: usize = 100;

/// Pool of RPC nodes for the load balancer. `http_urls` and `ws_urls` are
/// positionally paired (`http_urls[i]` ↔ `ws_urls[i]`); index 0 is the primary.
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct RpcCluster {
    pub http_urls: Vec<String>,
    pub ws_urls: Vec<String>,
}

impl RpcCluster {
    /// Parse and validate the cluster into `(http, ws)` URL pairs.
    pub(crate) fn parse_servers(&self) -> Vec<(Url, Url)> {
        assert!(
            !self.http_urls.is_empty() && self.http_urls.len() == self.ws_urls.len(),
            "rpc cluster must have non-empty, equal-length http_urls and ws_urls"
        );
        self.http_urls
            .iter()
            .zip(self.ws_urls.iter())
            .map(|(http, ws)| {
                (
                    Url::parse(http).expect("invalid rpc http url"),
                    Url::parse(ws).expect("invalid rpc ws url"),
                )
            })
            .collect()
    }
}

/// Build the per-server slot tracker (all starting at slot 0).
pub(crate) fn build_server_to_slot(servers: &[(Url, Url)]) -> Arc<Vec<ServerSlotInfo>> {
    Arc::new(Vec::from_iter(
        servers
            .iter()
            .map(|(_, ws)| Arc::new((ws.clone(), AtomicSlot::new(0)))),
    ))
}

/// Returns the ws URL of the server with the highest observed slot.
pub(crate) fn highest_slot_ws(server_to_slot: &[ServerSlotInfo]) -> &Url {
    let highest = server_to_slot
        .iter()
        .max_by(|lhs, rhs| {
            lhs.1
                .load(Ordering::Relaxed)
                .cmp(&rhs.1.load(Ordering::Relaxed))
        })
        .expect("server_to_slot must be non-empty");
    &highest.0
}

/// Spawn one thread per server that subscribes to slot updates and records the
/// latest slot. Threads exit when `should_stop()` returns `true`.
pub(crate) fn spawn_slot_subscriptions<F>(
    servers: &[(Url, Url)],
    slot_sender: Sender<Slot>,
    server_to_slot: Arc<Vec<ServerSlotInfo>>,
    should_stop: F,
) -> Vec<JoinHandle<()>>
where
    F: Fn() -> bool + Clone + Send + 'static,
{
    info!("start_subscription_threads for servers: {servers:?}");
    let highest_slot = Arc::new(AtomicU64::default());

    servers
        .iter()
        .enumerate()
        .map(|(i, (_, websocket_url))| {
            let ws_url_no_token = websocket_url
                .as_str()
                .split('/')
                .nth(2)
                .unwrap_or_default()
                .to_string();
            let should_stop = should_stop.clone();
            let websocket_url = websocket_url.clone();
            let server_to_slot = server_to_slot[i].clone();
            let slot_sender = slot_sender.clone();
            let highest_slot = highest_slot.clone();

            Builder::new()
                .name(format!("load_balancer_subscription_thread-{ws_url_no_token}"))
                .spawn(move || {
                    // keep subscribing after the receiver goes away: slots still feed rpc_client()
                    let mut forward_slots = true;

                    while !should_stop() {
                        info!("running slot_subscribe() with url: {websocket_url}");
                        let mut last_slot_update = Instant::now();

                        match PubsubClient::slot_subscribe(websocket_url.as_str()) {
                            Ok((_subscription, receiver)) => {
                                while !should_stop() {
                                    match receiver.recv_timeout(Duration::from_millis(100)) {
                                        Ok(slot) => {
                                            last_slot_update = Instant::now();

                                            server_to_slot.1.store(slot.slot, Ordering::Relaxed);

                                            let old_slot =
                                                highest_slot.fetch_max(slot.slot, Ordering::Relaxed);
                                            if slot.slot > old_slot && forward_slots {
                                                match slot_sender.try_send(slot.slot) {
                                                    Ok(()) => {}
                                                    Err(TrySendError::Full(slot)) => {
                                                        warn!("slot queue full, dropping slot: {slot}");
                                                    }
                                                    Err(TrySendError::Disconnected(_)) => {
                                                        warn!("slot receiver dropped, no longer forwarding slots. url: {ws_url_no_token}");
                                                        forward_slots = false;
                                                    }
                                                }
                                            }
                                        }
                                        Err(RecvTimeoutError::Timeout) => {
                                            // RPC servers occasionally stop sending slot updates and never recover.
                                            // If enough time has passed, attempt to recover by forcing a new connection
                                            if last_slot_update.elapsed() >= DISCONNECT_WEBSOCKET_TIMEOUT
                                            {
                                                break;
                                            }
                                        }
                                        Err(RecvTimeoutError::Disconnected) => {
                                            warn!(
                                                "slot subscribe disconnected. url: {ws_url_no_token}"
                                            );
                                            break;
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                error!(
                                    "slot subscription error client: {ws_url_no_token}, error: {e:?}"
                                );
                            }
                        }
                        // sleep before the next refresh
                        sleep(SLOT_REFRESH_INTERVAL);
                    }
                })
                .unwrap()
        })
        .collect()
}

/// Slot-aware load balancer vending a **blocking** [`RpcClient`].
///
/// Stop its subscription threads by setting the `exit` flag passed to [`new`].
pub struct RpcLoadBalancer {
    server_to_slot: Arc<Vec<ServerSlotInfo>>,
    /// keyed by ws url so the freshest ws subscription maps to its rpc client.
    server_to_rpc_client: HashMap<Url, Arc<RpcClient>>,
    subscription_threads: Vec<JoinHandle<()>>,
}

impl RpcLoadBalancer {
    pub fn new(cluster: &RpcCluster, exit: &Arc<AtomicBool>) -> (RpcLoadBalancer, Receiver<Slot>) {
        let servers = cluster.parse_servers();
        let server_to_slot = build_server_to_slot(&servers);

        let server_to_rpc_client = HashMap::from_iter(servers.iter().map(|(rpc_url, ws)| {
            // warm up the connection
            let rpc_client = Arc::new(RpcClient::new_with_timeout_and_commitment(
                rpc_url.to_string(),
                RPC_TIMEOUT,
                CommitmentConfig {
                    commitment: CommitmentLevel::Processed,
                },
            ));
            if let Err(e) = rpc_client.get_slot() {
                error!("error warming up rpc: {rpc_url}. error: {e}");
            }
            (ws.clone(), rpc_client)
        }));

        // sender tracked as health_manager-channel_stats.slot_sender_len
        let (slot_sender, slot_receiver) = crossbeam_channel::bounded(SLOT_QUEUE_CAPACITY);
        let exit = exit.clone();
        let subscription_threads = spawn_slot_subscriptions(
            &servers,
            slot_sender,
            server_to_slot.clone(),
            move || exit.load(Ordering::Relaxed),
        );
        (
            RpcLoadBalancer {
                server_to_slot,
                server_to_rpc_client,
                subscription_threads,
            },
            slot_receiver,
        )
    }

    /// Returns the client for the server with the highest slot.
    pub fn rpc_client(&self) -> Arc<RpcClient> {
        let ws = highest_slot_ws(&self.server_to_slot);
        self.server_to_rpc_client.get(ws).unwrap().to_owned()
    }

    pub fn join(self) -> std::thread::Result<()> {
        for s in self.subscription_threads {
            s.join()?;
        }
        Ok(())
    }
}
