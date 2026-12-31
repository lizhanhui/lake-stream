//! All persistent state, credentials, listeners and processes belong to one test.
#[path = "faults.rs"]
mod faults;

use std::array;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use broker_kv::control::{
    Change, Command as PmCommand, PartitionSpec, PmControlRequest, PmReply, PmRequest, Server,
};
use broker_kv::fb_codec::pm::{decode_control_reply, encode_control_request};
use broker_kv::{Managers, PartitionId, RangePartition, TableId};
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::types::{ExtentState, NodeState, Offset};
use tempfile::TempDir;
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};
use url::Url;
use uuid::Uuid;

const BROKER: &str = env!("CARGO_BIN_EXE_lake-broker");
const TABLE: TableId = TableId(20);
const RANGE: PartitionId = PartitionId(1);
const STARTUP: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);

// Trace the entire process tree, including failed attempts. Require the runner to
// supply a network namespace with no outbound interfaces, not a local AWS proxy.
pub(super) async fn trace_isolated_run(test: &str) -> bool {
    let interfaces = fs::read_to_string("/proc/net/dev").unwrap();
    for line in interfaces.lines().skip(2) {
        assert_eq!(
            line.split_once(':').unwrap().0.trim(),
            "lo",
            "run in a loopback-only namespace"
        );
    }
    if env::var_os("LAKE_SQS_UNDER_STRACE").is_some() {
        return false;
    }
    let scratch = TempDir::new().unwrap();
    let connects = scratch.path().join("connections");
    let status = Command::new("strace")
        .args(["-f", "-e", "trace=connect", "-o"])
        .arg(&connects)
        .arg(env::current_exe().unwrap())
        .args(["--exact", test, "--ignored", "--nocapture"])
        .env("LAKE_SQS_UNDER_STRACE", "1")
        .status()
        .await
        .unwrap();
    let log = fs::read_to_string(connects).unwrap();
    assert!(log.contains("sin_port=htons("), "no traced connections");
    for line in log.lines() {
        assert!(
            ![
                "htons(3306)",
                "htons(2881)",
                "htons(2883)",
                "mysql.sock",
                "mysqld.sock"
            ]
            .iter()
            .any(|port| line.contains(port)),
            "database connection attempted: {line}"
        );
    }
    assert!(status.success(), "isolated suite exited with {status}");
    true
}

fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

struct Ports {
    sm: [SocketAddr; 3],
    sm_peers: [SocketAddr; 3],
    sm_health: [SocketAddr; 3],
    pm: [SocketAddr; 3],
    pm_peers: [SocketAddr; 3],
    en: [SocketAddr; 3],
    ps: [SocketAddr; 2],
    ps_health: [SocketAddr; 2],
    brokers: [SocketAddr; 2],
    health: [SocketAddr; 2],
}

impl Ports {
    fn allocate() -> Self {
        // Keep reservations alive until every process has a distinct port.
        let mut reservations = Vec::new();
        let mut reserve = |_| {
            let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            reservations.push(listener);
            addr
        };
        Self {
            sm: array::from_fn(&mut reserve),
            sm_peers: array::from_fn(&mut reserve),
            sm_health: array::from_fn(&mut reserve),
            pm: array::from_fn(&mut reserve),
            pm_peers: array::from_fn(&mut reserve),
            en: array::from_fn(&mut reserve),
            ps: array::from_fn(&mut reserve),
            ps_health: array::from_fn(&mut reserve),
            brokers: array::from_fn(&mut reserve),
            health: array::from_fn(&mut reserve),
        }
    }
}

// Reverse order stops frontends before storage, then the Raft voters.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Member {
    Pm(usize),
    Sm(usize),
    En(usize),
    Host,
    Broker(usize),
}

pub(super) struct Cluster {
    processes: BTreeMap<Member, Child>,
    root: TempDir,
    ports: Ports,
    pub(super) managers: Managers,
    origin: String,
    rpc_key: String,
    receipt_key: String,
    pagination_key: String,
    access_key: String,
    secret_key: String,
}

impl Cluster {
    pub(super) fn new(origin: String) -> Self {
        let root = TempDir::new().unwrap();
        for name in ["extents", "range"] {
            fs::create_dir(root.path().join(name)).unwrap();
        }
        let ports = Ports::allocate();
        let managers = Managers {
            cluster: format!("lake-{}", Uuid::new_v4().simple()),
            endpoints: ports.pm.map(|a| a.to_string()).to_vec(),
        };
        Self {
            processes: BTreeMap::new(),
            root,
            ports,
            managers,
            origin,
            rpc_key: secret(),
            receipt_key: secret(),
            pagination_key: secret(),
            access_key: secret()[..20].to_ascii_uppercase(),
            secret_key: secret()[..40].into(),
        }
    }

    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cluster = Self::new(format!("https://{}", listener.local_addr().unwrap()));
        let targets = cluster.ports.brokers;
        // Route consecutive TLS connections to different replicas. Do not terminate
        // TLS or rewrite signed authority, request bodies or returned queue URLs.
        tokio::spawn(async move {
            for target in targets.into_iter().cycle() {
                let (mut client, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(target).await {
                        let _ = io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
            }
        });
        let status = Command::new("openssl")
            .current_dir(cluster.root.path())
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=127.0.0.1",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                "key.pem",
                "-out",
                "cert.pem",
            ])
            .status()
            .await
            .unwrap();
        assert!(status.success());
        cluster.boot(true).await;
        cluster
    }

    fn raft_config(&self, kind: &str, index: usize, fresh: bool) -> String {
        let p = &self.ports;
        let (rpc, peer, extra) = if kind == "sm" {
            (
                p.sm,
                p.sm_peers,
                format!(
                    r#"
bind_ip = "127.0.0.1"
advertise_ip = "127.0.0.1"
port = {}
health_port = {}
controller_interval_ms = 500
"#,
                    p.sm[index].port(),
                    p.sm_health[index].port()
                ),
            )
        } else {
            (
                p.pm,
                p.pm_peers,
                format!(
                    r#"
listen = "{}"
cluster = "{}"
raft_bootstrap = {}
"#,
                    p.pm[index],
                    self.managers.cluster,
                    fresh && index == 0
                ),
            )
        };
        let mut cfg = format!(
            r#"{extra}
metadata_backend = "raft"
raft_node_id = {}
raft_port = {}
raft_data_dir = "{kind}-{index}"
"#,
            index + 1,
            peer[index].port()
        );
        for i in 0..3 {
            cfg.push_str(&format!(
                r#"
[[raft_peers]]
node_id = {}
raft_addr = "{}"
rpc_addr = "{}"
"#,
                i + 1,
                peer[i],
                rpc[i]
            ));
        }
        cfg
    }

    fn objects(&self, name: &str) -> String {
        Url::from_directory_path(self.root.path().join(name))
            .unwrap()
            .to_string()
    }

    fn en_config(&self, i: usize, addr: SocketAddr) -> String {
        format!(
            r#"
node_id = "en-{i}"
bind_ip = "127.0.0.1"
advertise_ip = "127.0.0.1"
port = {}
stream_manager_addrs = {:?}
heartbeat_interval_ms = 1000
object_store_url = "{}"
s3_namespace = "sqs"
flush_interval_secs = 600
journal_path = "{}/en-{i}.ring"
journal_size_bytes = 67108864
journal_io_depth = 16
journal_max_batch_bytes = 2097152
journal_direct_io = false
"#,
            addr.port(),
            self.ports.sm.map(|a| a.to_string()),
            self.objects("extents"),
            self.root.path().display()
        )
    }

    pub(super) fn base(&self, health: SocketAddr, provision: bool) -> String {
        format!(
            r#"
cluster_id = "{cluster}"
sm_addrs = {sm:?}
health_listen = "{health}"
provision = {provision}
[partition]
rpc_key_env = "TEST_PS_KEY"
timeout_ms = 5000
[partition.managers]
cluster = "{cluster}"
endpoints = {pm:?}
"#,
            cluster = self.managers.cluster,
            sm = self.ports.sm.map(|a| a.to_string()),
            pm = self.managers.endpoints
        )
    }

    fn host_config(&self, server: &Server, fresh: bool) -> String {
        let index = usize::from(!fresh);
        let mode = if fresh { "create" } else { "open" };
        format!(
            r#"{}
[partition.host]
listen = "{}"
partitions = [{{ id = 1, mode = "{mode}" }}]
replication_factor = 3
max_in_flight = 1
keepalive_ms = 1000
concurrency = 16
l0_flush_interval_secs = 0
storage_class = "journal_s3"
receipt_ttl_ms = 60000
[partition.host.server]
id = {}
incarnation = "{}"
endpoint = "{}"
"#,
            self.base(self.ports.ps_health[index], false),
            server.endpoint,
            server.id,
            server.incarnation,
            server.endpoint
        )
    }

    fn broker_config(&self, index: usize, provision: bool) -> String {
        format!(
            r#"{}
[sqs]
enable_fifo = true
enable_dlq = true
listen = "{}"
origin = "{}"
region = "us-east-1"
table = 20
tls_cert = "cert.pem"
tls_key = "key.pem"
acknowledge_no_sse = true
receipt_key_env = "TEST_RECEIPT_KEY"
pagination_key_env = "TEST_PAGE_KEY"
[[sqs.identities]]
account = "123456789012"
principal = "sdk-reader"
access_key_env = "LAKE_SQS_ACCESS_KEY_ID"
secret_key_env = "LAKE_SQS_SECRET_ACCESS_KEY"
queue_prefix = "lake-"
actions = ["CreateQueue", "GetQueueUrl", "GetQueueAttributes", "SetQueueAttributes", "ListQueues", "ListDeadLetterSourceQueues", "DeleteQueue", "PurgeQueue", "SendMessage", "ReceiveMessage", "ChangeMessageVisibility", "DeleteMessage", "TagQueue", "ListQueueTags", "UntagQueue"]
"#,
            self.base(self.ports.health[index], provision),
            self.ports.brokers[index],
            self.origin
        )
    }

    fn spawn(&self, binary: &Path, name: &str, mode: &[&str], config: String) -> Child {
        let path = self.root.path().join(format!("{name}.toml"));
        fs::write(&path, config).unwrap();
        let mut cmd = Command::new(binary);
        cmd.env_clear()
            .env("TOKIO_WORKER_THREADS", "3")
            .current_dir(self.root.path())
            .args(mode)
            .arg(path)
            .kill_on_drop(true);
        if binary == Path::new(BROKER) {
            cmd.env("TEST_PS_KEY", &self.rpc_key);
        }
        if mode.contains(&"--sqs-only") {
            cmd.env("TEST_RECEIPT_KEY", &self.receipt_key)
                .env("TEST_PAGE_KEY", &self.pagination_key)
                .env("LAKE_SQS_ACCESS_KEY_ID", &self.access_key)
                .env("LAKE_SQS_SECRET_ACCESS_KEY", &self.secret_key);
        }
        cmd.spawn()
            .unwrap_or_else(|e| panic!("{}: {e}", binary.display()))
    }

    fn start_member(&mut self, member: Member, fresh: bool) {
        let child = match member {
            Member::Pm(i) => {
                let pm_bin = Path::new(BROKER).with_file_name("partition-manager");
                assert!(
                    pm_bin.is_file(),
                    "cargo build --locked -p partition-manager first"
                );
                self.spawn(
                    &pm_bin,
                    &format!("pm-{i}"),
                    &[],
                    self.raft_config("pm", i, fresh),
                )
            }
            Member::Sm(i) => self.spawn(
                Path::new(env!("CARGO_BIN_EXE_stream-manager")),
                &format!("sm-{i}"),
                &["--config"],
                self.raft_config("sm", i, fresh),
            ),
            Member::En(i) => self.spawn(
                Path::new(env!("CARGO_BIN_EXE_extent-node")),
                &format!("en-{i}"),
                &["--config"],
                self.en_config(i, self.ports.en[i]),
            ),
            Member::Broker(_) | Member::Host => unreachable!("separate readiness handshake"),
        };
        assert!(self.processes.insert(member, child).is_none());
    }

    async fn boot(&mut self, fresh: bool) {
        for i in 0..3 {
            self.start_member(Member::Pm(i), fresh);
            self.start_member(Member::Sm(i), fresh);
        }
        timeout(STARTUP, async {
            while self.managers.directory().await.is_err() {
                sleep(POLL).await;
            }
        })
        .await
        .expect("PM election");
        for i in 0..3 {
            self.start_member(Member::En(i), fresh);
        }
        timeout(STARTUP, async {
            loop {
                let addr = self.ports.sm[0].to_string();
                if let Ok(client) =
                    StreamClient::connect(&addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                        .await
                    && let Ok(nodes) = client.describe_node(None).await
                    && nodes.len() == 3
                    && nodes.iter().all(|n| {
                        n.journal_enabled
                            && n.state == NodeState::Alive
                            && n.last_heartbeat_age_ms < 2000
                    })
                {
                    break;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("SM election and journaled EN registration");
        if !fresh {
            // A heartbeat is not evidence that the old epoch has been sealed
            // and that a live replica can serve pre-crash WAL records.
            let directory = self.managers.directory().await.unwrap();
            let spec = &directory.map.tables[&TABLE.0][0];
            let wal = format!("partition-{}-{}", RANGE.0, spec.generation);
            let client = ClusterClient::new(self.ports.sm.map(|a| a.to_string()).to_vec());
            let id = client.describe_stream_by_name(&wal).await.unwrap();
            timeout(STARTUP, async {
                loop {
                    if let Ok(extent) = client.seek_extent(id, Offset(0)).await
                        && extent.state != ExtentState::Mutable
                        && let Ok((rows, _, _, _)) = client
                            .read_extent_bounded(id, &extent, Offset(0), 1, 4 << 20)
                            .await
                        && rows.first().is_some_and(|r| r.offset.0 == 0)
                    {
                        break;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .expect("sealed WAL is not readable after journal replay");
        }
        self.start_host(fresh).await;
        self.start_frontend(0, fresh).await;
        self.start_frontend(1, false).await;
    }

    pub(super) async fn prepare_host(&self, fresh: bool) -> Server {
        let i = usize::from(!fresh);
        let server = Server {
            id: (i + 1) as u64,
            incarnation: Uuid::new_v4(),
            endpoint: self.ports.ps[i].to_string(),
        };
        let pm = &self.managers;
        if fresh {
            let range = RangePartition {
                id: RANGE,
                table: TABLE,
                lower: None,
                upper: None,
            };
            let spec = PartitionSpec {
                range,
                generation: Uuid::new_v4(),
                binding: self.objects("range"),
                managed_failover: false,
            };
            let bootstrap = Change::Bootstrap {
                table: TABLE,
                partitions: vec![spec],
            };
            execute(pm, bootstrap).await;
        }
        execute(pm, Change::Register(server.clone())).await;
        if fresh {
            let assign = Change::Assign {
                partition: RANGE,
                expected_epoch: 0,
                server_id: server.id,
                incarnation: server.incarnation,
            };
            execute(pm, assign).await;
        } else {
            let prev = pm.directory().await.unwrap().map.routes[&RANGE.0].epoch;
            let move_range = Change::BeginMove {
                partition: RANGE,
                expected_epoch: prev,
                target: server.id,
                incarnation: server.incarnation,
            };
            execute(pm, move_range).await;
            let operation = pm.directory().await.unwrap().transfers[&RANGE.0].operation;
            let fence = Change::ConfirmIsolation {
                partition: RANGE,
                operation,
                source_epoch: prev,
                wal_evidence: "Previous PS process killed and reaped before restart".into(),
                manifest_evidence:
                    "Exclusive fixture-owned object directory; previous owner reaped".into(),
            };
            execute(pm, fence).await;
        }
        server
    }

    async fn start_host(&mut self, fresh: bool) {
        let i = usize::from(!fresh);
        let server = self.prepare_host(fresh).await;
        let mut ps = self.spawn(
            Path::new(BROKER),
            "host",
            &["--partition-host-only", "--config"],
            self.host_config(&server, fresh),
        );
        wait_ready(&mut ps, self.ports.ps_health[i]).await;
        timeout(STARTUP, async {
            while self
                .managers
                .directory()
                .await
                .unwrap()
                .map
                .routes
                .get(&RANGE.0)
                .is_none_or(|a| a.incarnation != server.incarnation)
            {
                sleep(POLL).await;
            }
        })
        .await
        .expect("PS did not publish its ready range");
        assert_eq!(
            self.managers.directory().await.unwrap().map.routes[&RANGE.0].incarnation,
            server.incarnation
        );
        self.processes.insert(Member::Host, ps);
    }

    async fn start_frontend(&mut self, index: usize, provision: bool) {
        let mut broker = self.spawn(
            Path::new(BROKER),
            &format!("sqs-{index}"),
            &["--sqs-only", "--config"],
            self.broker_config(index, provision),
        );
        wait_ready(&mut broker, self.ports.health[index]).await;
        self.processes.insert(Member::Broker(index), broker);
    }

    pub(super) async fn restart_frontend(&mut self) {
        self.kill(Member::Broker(1)).await;
        self.start_frontend(1, false).await;
    }

    async fn kill(&mut self, member: Member) {
        let mut child = self.processes.remove(&member).unwrap();
        assert!(
            child.try_wait().unwrap().is_none(),
            "{member:?} exited unexpectedly"
        );
        child.kill().await.unwrap();
    }

    pub(super) async fn stop(&mut self) {
        while let Some(&member) = self.processes.keys().next_back() {
            self.kill(member).await;
        }
    }

    pub(super) async fn reopen(&mut self) {
        assert!(self.processes.is_empty());
        self.boot(false).await;
    }

    fn sdk(&self) -> Command {
        let mut cmd = Command::new("python3");
        cmd.env_clear()
            .env("PATH", env::var_os("PATH").unwrap())
            .arg("-B")
            .env("HOME", self.root.path())
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("LAKE_SQS_ENDPOINT", &self.origin)
            .env("LAKE_SQS_ORIGIN", &self.origin)
            .env("LAKE_SQS_ACCESS_KEY_ID", &self.access_key)
            .env("LAKE_SQS_SECRET_ACCESS_KEY", &self.secret_key)
            .env("AWS_CA_BUNDLE", self.root.path().join("cert.pem"))
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        cmd
    }

    pub(super) async fn sdk_smoke(&self) {
        for gate in ["standard", "fifo", "dlq"] {
            let status = timeout(
                STARTUP,
                self.sdk()
                    .args(["tests/sqs/sdk/interop.py", gate, "--no-retry"])
                    .status(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(status.success(), "SDK gate: {gate}");
        }
    }

    pub(super) async fn python(&self, script: &str, scenario: &str) -> String {
        let prologue = r#"
import json, os, time
from concurrent.futures import ThreadPoolExecutor
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
endpoint = os.environ['LAKE_SQS_ENDPOINT']
name = os.environ['TEST_QUEUE_NAME']
url = endpoint + '/123456789012/' + name
def client():
    return boto3.client('sqs', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id=os.environ['LAKE_SQS_ACCESS_KEY_ID'],
        aws_secret_access_key=os.environ['LAKE_SQS_SECRET_ACCESS_KEY'],
        config=Config(read_timeout=30, retries={'total_max_attempts':1}))
a, b = client(), client()
def expect(codes, operation, *args, **kwargs):
    try:
        operation(*args, **kwargs)
    except ClientError as error:
        code = error.response['Error']['Code'].removeprefix('AWS.SimpleQueueService.')
        assert code in codes, code
        assert error.response['ResponseMetadata']['RequestId']
    else:
        raise AssertionError('expected ' + repr(codes))
"#;
        let name = format!("{}-{scenario}", self.managers.cluster);
        // Feed scripts via stdin; recovery scripts contain opaque receipt handles.
        let mut child = self
            .sdk()
            .env("TEST_QUEUE_NAME", name)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(format!("{prologue}\n{script}").as_bytes())
            .await
            .unwrap();
        let output = timeout(STARTUP, child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert!(output.status.success(), "{scenario} SDK assertions failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }
}

// Bootstrap and fencing are operator commands, not PS Publish requests.
async fn execute(managers: &Managers, change: Change) {
    let directory = managers.directory().await.unwrap();
    let command = PmCommand {
        term: directory.term,
        request: Uuid::new_v4(),
        expected_revision: directory.map.revision,
        change,
    };
    let request = PmControlRequest {
        deadline_ms: None,
        request: PmRequest::Execute(command),
    };
    let encoded = encode_control_request(&request);
    let reply = timeout(Duration::from_secs(10), async {
        let mut stream = TcpStream::connect(&managers.endpoints[0]).await.unwrap();
        stream.write_u32(encoded.len() as u32).await.unwrap();
        stream.write_all(&encoded).await.unwrap();
        let len = stream.read_u32().await.unwrap() as usize;
        assert!((1..=4096).contains(&len));
        let mut data = vec![0; len];
        stream.read_exact(&mut data).await.unwrap();
        decode_control_reply(&data).unwrap()
    })
    .await
    .expect("PM command timed out");
    assert!(
        matches!(reply, PmReply::Outcome(Ok(_))),
        "PM command rejected: {reply:?}"
    );
}

async fn wait_ready(child: &mut Child, addr: SocketAddr) {
    wait_status(child, addr, b"HTTP/1.1 200").await;
}

async fn wait_status(child: &mut Child, addr: SocketAddr, expected: &[u8; 12]) {
    timeout(STARTUP, async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("process for {addr} exited with {status}");
            }
            if let Ok(mut stream) = TcpStream::connect(addr).await {
                let mut status = [0u8; 12];
                if stream
                    .write_all(
                        b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .is_ok()
                    && stream.read_exact(&mut status).await.is_ok()
                    && &status == expected
                {
                    break;
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("readiness timed out at {addr}"));
}
