//! Async (nonblocking) variant of the RPC load balancer.
//!
//! Identical slot-ranking behavior to the blocking [`crate::RpcLoadBalancer`],
//! but vends a [`solana_client::nonblocking::rpc_client::RpcClient`] and is
//! stopped via a [`CancellationToken`] instead of an `Arc<AtomicBool>`.

use crate::{
    build_server_to_slot, highest_slot_ws, spawn_slot_subscriptions, RpcCluster, ServerSlotInfo,
    RPC_TIMEOUT, SLOT_QUEUE_CAPACITY,
};
use crossbeam_channel::Receiver;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_clock::Slot;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use std::collections::HashMap;
use std::sync::Arc;
use std::thread::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Slot-aware load balancer vending an async (nonblocking) [`RpcClient`].
///
/// Stop its subscription threads by cancelling the [`CancellationToken`] passed
/// to [`new`].
pub struct RpcLoadBalancer {
    server_to_slot: Arc<Vec<ServerSlotInfo>>,
    /// keyed by ws url so the freshest ws subscription maps to its rpc client.
    server_to_rpc_client: HashMap<Url, Arc<RpcClient>>,
    subscription_threads: Vec<JoinHandle<()>>,
}

impl RpcLoadBalancer {
    pub fn new(cluster: &RpcCluster, cancel: CancellationToken) -> (RpcLoadBalancer, Receiver<Slot>) {
        let servers = cluster.parse_servers();
        let server_to_slot = build_server_to_slot(&servers);

        let server_to_rpc_client = HashMap::from_iter(servers.iter().map(|(rpc_url, ws)| {
            let rpc_client = Arc::new(RpcClient::new_with_timeout_and_commitment(
                rpc_url.to_string(),
                RPC_TIMEOUT,
                CommitmentConfig {
                    commitment: CommitmentLevel::Processed,
                },
            ));
            (ws.clone(), rpc_client)
        }));

        let (slot_sender, slot_receiver) = crossbeam_channel::bounded(SLOT_QUEUE_CAPACITY);
        let subscription_threads = spawn_slot_subscriptions(
            &servers,
            slot_sender,
            server_to_slot.clone(),
            move || cancel.is_cancelled(),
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

    /// Returns the (nonblocking) client for the server with the highest slot.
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
