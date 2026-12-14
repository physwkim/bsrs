//! Opt-in 0MQ PUB stream of the requests the RBAC gate admitted, so an
//! external auditor sees input that reached the daemon without passing
//! through it (e.g. `bsrs qs … repl`).
//!
//! Each message is two frames, after the reference console stream
//! (output_streaming.py `[topic, payload_json]`): the topic `QS_Request`
//! and a JSON object
//!
//! ```json
//! {"run_id": "6f1d…", "seq": 42, "time": 1765637531.204, "method": "lua_eval",
//!  "params": {"source": "mv(m1, 5)"},
//!  "api_key_id": "sha256:ba7816bf8f01cfea", "user_group": "staff",
//!  "outcome": {"success": true, "msg": ""}}
//! ```
//!
//! `params` never carries a credential ([`CREDENTIAL_PARAMS`]); the caller's
//! key appears only as `api_key_id`, a truncated SHA-256 fingerprint
//! (`null` when the request had no key). PUB is lossy by nature: a
//! subscriber that joins late or falls behind the high-water mark misses
//! messages, and the daemon never waits for one. `seq` counts from 1 per
//! `run_id` (one per server) and a dropped message still takes its number,
//! so a subscriber sees every loss as a gap. With a CURVE key configured
//! the socket is a CURVE server like the control socket.

use std::sync::Mutex as StdMutex;

use omq::{Message, Options, SocketType};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::core::error::{BsrsError, Result};
use crate::qs::methods::QsRequest;
use crate::zmq_socket::LingeringSocket;

/// Topic frame of every request message.
pub const REQUEST_TOPIC: &str = "QS_Request";

/// Request params that are credentials and are dropped before publishing.
/// `lock_key` is one too: the daemon keeps only its hash (`hash_key`).
const CREDENTIAL_PARAMS: [&str; 2] = ["api_key", "lock_key"];

/// The PUB socket admitted requests are published on.
pub(crate) struct RequestPublisher {
    stream: StdMutex<Stream>,
    run_id: String,
    endpoint: String,
}

/// The socket and the number of the next message, under one lock so the
/// order of numbers is the order on the wire.
struct Stream {
    socket: LingeringSocket,
    next_seq: u64,
}

impl RequestPublisher {
    /// Bind the PUB socket, as a CURVE server when `curve_private_key_z85`
    /// is given.
    pub(crate) fn bind(address: &str, curve_private_key_z85: Option<&str>) -> Result<Self> {
        let options = match curve_private_key_z85 {
            Some(key) => crate::qs::curve::curve_server_options(key)?,
            None => Options::default(),
        };
        let socket = LingeringSocket::new(SocketType::Pub, options);
        let endpoint = socket
            .bind(address)
            .map_err(|e| BsrsError::Backend(format!("zmq request PUB bind {address}: {e}")))?
            .to_string();
        Ok(Self {
            stream: StdMutex::new(Stream {
                socket,
                next_seq: 1,
            }),
            run_id: uuid::Uuid::new_v4().to_string(),
            endpoint,
        })
    }

    /// The resolved bind endpoint (concrete port for a wildcard bind).
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Publish `req`, admitted as `group`, with its response. Never blocks
    /// the REP thread: a message the socket cannot take now is dropped and
    /// logged, and no failure reaches the caller's response.
    pub(crate) fn publish(&self, req: &QsRequest, group: &str, resp: &Value) {
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or_default();
        let mut stream = self.stream.lock().unwrap();
        let seq = stream.next_seq;
        stream.next_seq += 1;
        let record = request_record(req, group, resp, &self.run_id, seq, time);
        let payload = serde_json::to_vec(&record).unwrap_or_default();
        let msg = Message::multipart([REQUEST_TOPIC.as_bytes().to_vec(), payload]);
        if let Err(e) = stream.socket.try_send(msg) {
            tracing::warn!(target: "bsrs-qs", "request PUB dropped seq {seq} ({}): {e:?}", req.method);
        }
    }
}

fn request_record(
    req: &QsRequest,
    group: &str,
    resp: &Value,
    run_id: &str,
    seq: u64,
    time: f64,
) -> Value {
    let mut params = req.params.clone();
    if let Some(obj) = params.as_object_mut() {
        for k in CREDENTIAL_PARAMS {
            obj.remove(k);
        }
    }
    json!({
        "run_id": run_id,
        "seq": seq,
        "time": time,
        "method": req.method,
        "params": params,
        "api_key_id": req.params.get("api_key").and_then(Value::as_str).map(api_key_id),
        "user_group": group,
        "outcome": {
            "success": resp.get("success").cloned().unwrap_or(Value::Null),
            "msg": resp.get("msg").cloned().unwrap_or(Value::Null),
        },
    })
}

/// `sha256:` + the first 8 bytes of SHA-256(key), hex.
fn api_key_id(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("sha256:{hex}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(method: &str, params: Value) -> QsRequest {
        QsRequest {
            method: method.into(),
            params,
        }
    }

    #[test]
    fn record_drops_credentials_and_fingerprints_the_key() {
        let r = request_record(
            &req(
                "queue_item_add",
                json!({"item": {"name": "count"}, "api_key": "k-secret", "lock_key": "lk"}),
            ),
            "staff",
            &json!({"success": true, "msg": "", "qsize": 1}),
            "run-a",
            7,
            1.5,
        );
        assert_eq!(r["params"], json!({"item": {"name": "count"}}));
        // A pure function of the key, so the gate can compute the same id
        // from a key it knows.
        assert_eq!(r["api_key_id"], json!(api_key_id("k-secret")));
        assert!(r["api_key_id"].as_str().unwrap().starts_with("sha256:"));
        let text = r.to_string();
        assert!(
            !text.contains("k-secret") && !text.contains("\"lk\""),
            "{text}"
        );
        assert_eq!(r["user_group"], "staff");
        assert_eq!(r["outcome"], json!({"success": true, "msg": ""}));
        assert_eq!(r["time"], 1.5);
        assert_eq!(r["run_id"], "run-a");
        assert_eq!(r["seq"], 7);
    }

    #[test]
    fn record_without_key_has_null_id() {
        let r = request_record(
            &req("re_pause", json!({"option": "deferred"})),
            "primary",
            &json!({"success": false, "msg": "no plan is running"}),
            "run-a",
            1,
            0.0,
        );
        assert_eq!(r["api_key_id"], Value::Null);
        assert_eq!(r["params"], json!({"option": "deferred"}));
        assert_eq!(
            r["outcome"],
            json!({"success": false, "msg": "no plan is running"})
        );
    }

    #[test]
    fn api_key_id_is_sha256_prefix() {
        // sha256("abc") = ba7816bf8f01cfea414140de5dae2223...
        assert_eq!(api_key_id("abc"), "sha256:ba7816bf8f01cfea");
    }
}
