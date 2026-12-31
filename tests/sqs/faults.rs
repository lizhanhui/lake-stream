//! Faults are confined to children and persistent directories owned by this fixture.
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::types::{ExtentId, ExtentInfo, ExtentState, Offset, ROLE_PRIMARY, StreamId};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use super::{Cluster, Member, POLL, RANGE, STARTUP, wait_status};

impl Cluster {
    pub(crate) async fn qualify(&mut self) {
        // The client (and thus the ID/body ledger) stays alive across full shutdown.
        let mut sdk = self
            .sdk()
            .arg("tests/sqs/sdk/qualification.py")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut reports = BufReader::new(sdk.stdout.take().unwrap()).lines();
        let checkpoint = timeout(STARTUP, reports.next_line())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.as_deref(), Some("accepted"));

        self.restart_frontend().await;
        // The owning broker is restarted with a fenced replacement below.
        let pm = [Member::Pm(0), Member::Pm(1)];
        self.lose_quorum(pm).await;
        timeout(Duration::from_secs(5), self.check_broker_ready())
            .await
            .unwrap();
        for voter in pm {
            self.start_member(voter, false);
        }
        self.brokers_status(b"HTTP/1.1 200").await;
        let (stream, extent, payload) = self.kill_primary().await;
        self.brokers_status(b"HTTP/1.1 200").await;

        // Loss of SM can terminate a WAL writer. Reopen from durable state on
        // a fenced replacement PS, rather than assuming the writer can resume.
        let before = self.managers.directory().await.unwrap().map.routes[&RANGE.0].clone();
        self.lose_quorum([Member::Sm(0), Member::Sm(1)]).await;
        self.stop().await;
        self.reopen().await;
        let after = self.managers.directory().await.unwrap().map.routes[&RANGE.0].clone();
        assert!(after.epoch > before.epoch);
        assert_ne!(after.server_id, before.server_id);
        self.cold_read(stream, &extent, &payload).await;
        sdk.stdin
            .take()
            .unwrap()
            .write_all(b"recovered\n")
            .await
            .unwrap();
        timeout(Duration::from_secs(180), async {
            while let Some(report) = reports.next_line().await.unwrap() {
                println!("{report}");
            }
            assert!(
                sdk.wait().await.unwrap().success(),
                "P9 SDK workload failed"
            );
        })
        .await
        .expect("P9 drain timed out");
    }

    async fn brokers_status(&mut self, status: &[u8; 12]) {
        for (i, addr) in self.ports.health.into_iter().enumerate() {
            let broker = self.processes.get_mut(&Member::Broker(i)).unwrap();
            wait_status(broker, addr, status).await;
        }
    }

    async fn lose_quorum(&mut self, voters: [Member; 2]) {
        eprintln!("P9: quorum loss {voters:?}");
        for voter in voters {
            self.kill(voter).await;
        }
        self.brokers_status(b"HTTP/1.1 503").await;
        self.python(
            r#"
expect(('ServiceUnavailable',), a.list_queues)
expect(('ServiceUnavailable',), b.list_queues)
"#,
            "outage",
        )
        .await;
    }

    async fn kill_primary(&mut self) -> (StreamId, ExtentInfo, Bytes) {
        let client = ClusterClient::new(self.ports.sm.map(|a| a.to_string()).to_vec());
        // This fresh Raft fixture has two KV WALs and one queue. Identify the
        // payload by its marker rather than assuming any stream creation order.
        let mut payload = None;
        for id in 1..=3 {
            let stream = StreamId(id);
            let head = client.read(stream, Offset(0), 1).await.unwrap();
            if head
                .first()
                .is_some_and(|r| r.payload.starts_with(b"sqs/v1/marker/"))
            {
                assert!(payload.replace(stream).is_none());
            }
        }
        let stream = payload.expect("private queue stream");
        let records = client.read(stream, Offset(0), 21).await.unwrap();
        assert_eq!(records.len(), 21);
        assert!(records[0].payload.starts_with(b"sqs/v1/marker/"));
        let tail = client.describe_stream(stream, 1).await.unwrap().remove(0);
        assert_eq!(tail.state, ExtentState::Mutable);
        let primary = tail
            .replicas
            .iter()
            .find(|r| r.role == ROLE_PRIMARY && r.is_alive)
            .unwrap();
        let index = self
            .ports
            .en
            .iter()
            .position(|a| a.to_string() == primary.node_addr)
            .unwrap();
        eprintln!("P9: killing active queue primary EN {index}");
        self.kill(Member::En(index)).await;
        self.start_member(Member::En(index), false);
        let extent = timeout(STARTUP, async {
            loop {
                if let Ok(extent) = client.seek_extent(stream, Offset(1)).await
                    && extent.state == ExtentState::Flushed
                    && extent.s3_key.is_some()
                {
                    break extent;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("queue payload extent was not flushed after primary loss");
        (stream, extent, records[1].payload.clone())
    }

    async fn cold_read(&mut self, stream: StreamId, extent: &ExtentInfo, expected: &[u8]) {
        // A fourth EN, with no previous journal, cannot satisfy this from replay or RAM.
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let mut cold = self.spawn(
            Path::new(env!("CARGO_BIN_EXE_extent-node")),
            "cold-en",
            &["--config"],
            self.en_config(3, addr),
        );
        let en = timeout(STARTUP, async {
            loop {
                assert!(cold.try_wait().unwrap().is_none());
                if let Ok(en) = StreamClient::connect(
                    &addr.to_string(),
                    DEFAULT_CONNECT_TIMEOUT,
                    DEFAULT_REQUEST_TIMEOUT,
                )
                .await
                {
                    break en;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("cold EN did not start");
        let records = en
            .read_with_s3_key(
                stream,
                ExtentId(extent.extent_id),
                Offset(1),
                1,
                extent.s3_key.as_deref(),
            )
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset, Offset(1));
        assert!(records[0].payload == expected, "object payload changed");
        self.processes.insert(Member::En(3), cold);
    }
}
