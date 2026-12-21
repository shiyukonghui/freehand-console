use ed25519_dalek::SigningKey;
use fh_node::runtime::{NodeOptions, run_node_with_options};
use fh_node::storage::RuntimePaths;
use fh_node::trust::{load_connection, save_connection, save_trusted_keys};
use fh_protocol::messages::HelloAck;
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("missing env {name}"))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn pub_hex(seed_hex: &str) -> String {
    let bytes = hex::decode(seed_hex).expect("seed hex");
    let seed: [u8; 32] = bytes.try_into().expect("32 byte seed");
    hex::encode(SigningKey::from_bytes(&seed).verifying_key().to_bytes())
}

#[tokio::main]
async fn main() {
    if std::env::var("FH_GIT_ASKPASS").ok().as_deref() == Some("1") {
        let prompt = std::env::args().nth(1).unwrap_or_default().to_lowercase();
        let value = if prompt.contains("username") {
            std::env::var("FH_GIT_ASKPASS_USERNAME").unwrap_or_default()
        } else {
            std::env::var("FH_GIT_ASKPASS_TOKEN").unwrap_or_default()
        };
        println!("{value}");
        return;
    }
    let runtime_dir = env("FH_JOINT_RUNTIME_DIR");
    let paths = RuntimePaths::new(runtime_dir);
    paths.ensure_layout().expect("layout");
    let url = env("FH_JOINT_SCHEDULER_URL");
    let apikey = env("FH_JOINT_CONN_APIKEY");
    let scheduler_seed = env("FH_JOINT_SCHEDULER_SEED");
    let task_seed = env("FH_JOINT_TASK_SEED");
    let now = now_ms();
    save_connection(&paths, &url, &apikey, now).expect("save connection");
    let connection = load_connection(&paths).expect("load").expect("connection");
    let ack = HelloAck {
        session_id: "joint-seed".into(),
        conn_id: String::new(),
        scheduler_pub: pub_hex(&scheduler_seed),
        task_pub: pub_hex(&task_seed),
        model: Value::Null,
        backend_policy: Value::Null,
        server_ts: now,
    };
    save_trusted_keys(&paths, &connection, &ack, now).expect("trust");
    let root = std::fs::read(env("FH_JOINT_TLS_ROOT_DER")).expect("root der");
    let options = NodeOptions {
        extra_root_der: Some(root),
        executor: None,
        ..NodeOptions::default()
    };
    let _outcome = run_node_with_options(paths, options)
        .await
        .expect("console node");
}
