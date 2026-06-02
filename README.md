# solana-rpc-load-balancer

A slot-aware load balancer over a set of Solana RPC nodes. It subscribes to slot
updates on every configured node and always hands back the RPC client for the
node with the highest observed slot — giving you freshest-node selection and
redundancy across endpoints.

Adapted from [jito-relayer](https://github.com/jito-foundation/jito-relayer).

## Two flavors

Both share the same slot-subscription machinery and differ only in the kind of
RPC client they vend and how you stop them:

- `RpcLoadBalancer` — vends a **blocking** `solana_client::rpc_client::RpcClient`;
  stopped via an `Arc<AtomicBool>` exit flag.
- `nonblocking::RpcLoadBalancer` — vends an **async**
  `solana_client::nonblocking::rpc_client::RpcClient`; stopped via a
  `tokio_util::sync::CancellationToken`.

## Usage

```rust
use std::sync::{Arc, atomic::AtomicBool};
use rpc_load_balancer::{RpcCluster, RpcLoadBalancer};

let cluster = RpcCluster {
    http_urls: vec!["http://node-a:8899".into(), "http://node-b:8899".into()],
    ws_urls:   vec!["ws://node-a:8900".into(),   "ws://node-b:8900".into()],
};

// Blocking
let exit = Arc::new(AtomicBool::new(false));
let (lb, _slot_rx) = RpcLoadBalancer::new(&cluster, &exit);
let client = lb.rpc_client(); // freshest node, blocking client
// ... exit.store(true, Ordering::Relaxed) to stop.
```

```rust
use rpc_load_balancer::{RpcCluster, nonblocking::RpcLoadBalancer};
use tokio_util::sync::CancellationToken;

let cancel = CancellationToken::new();
let (lb, _slot_rx) = RpcLoadBalancer::new(&cluster, cancel.clone());
let client = lb.rpc_client(); // freshest node, nonblocking client
let _slot = client.get_slot().await?;
// ... cancel.cancel() to stop.
```

`http_urls` and `ws_urls` are positionally paired (`http_urls[i]` ↔ `ws_urls[i]`).

## License

Apache-2.0
