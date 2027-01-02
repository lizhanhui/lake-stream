use partition_api::fb_codec::pm;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::control::{PartitionMap, Server};

#[tokio::test]
async fn uncertain_enrollment_reads_back_the_original_boot_without_replacing_its_successor() {
    for superseded in [false, true] {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap().to_string();
        let pm = Managers {
            cluster: "test".into(),
            endpoints: vec!["127.0.0.1:1".into()],
            lifecycle_endpoints: vec![addr],
        };
        let session = Uuid::new_v4();
        let endpoint = "127.0.0.1:7910";
        let server = tokio::spawn(async move {
            let mut map = PartitionMap::default();
            let mut incarnation = None;
            for step in 0..5 {
                let (mut io, _) = socket.accept().await.unwrap();
                let len = io.read_u32().await.unwrap() as usize;
                let mut frame = vec![0; len];
                io.read_exact(&mut frame).await.unwrap();
                let request = pm::decode_control_request(&frame).unwrap().request;
                if step == 2 {
                    let PmRequest::Enroll {
                        boot,
                        term,
                        expected_revision,
                        cluster,
                    } = request
                    else {
                        panic!("expected enroll")
                    };
                    assert_eq!(cluster, "test");
                    assert_eq!((term, expected_revision, boot.previous_id), (1, 0, 0));
                    assert_eq!(boot.session, session);
                    assert_eq!(boot.endpoint, endpoint);
                    assert_ne!(boot.incarnation, session);
                    incarnation = Some(boot.incarnation);
                    let id = if superseded { 2 } else { 1 };
                    let server = Server {
                        id,
                        endpoint: boot.endpoint,
                        incarnation: if superseded {
                            Uuid::new_v4()
                        } else {
                            boot.incarnation
                        },
                    };
                    map.servers.insert(id, server);
                    map.enrolled
                        .insert(id, if superseded { Uuid::new_v4() } else { session });
                    map.revision = id;
                    // The reply was lost after commit. Force a new authoritative read.
                    continue;
                }
                assert!(matches!(request, PmRequest::Directory { .. }));
                let d = Directory {
                    heartbeat_timeout_ms: 60000,
                    term: 1,
                    map: map.clone(),
                    pending: Default::default(),
                    sessions: Default::default(),
                    transfers: Default::default(),
                    writer_tokens: Default::default(),
                    recovery_floors: Default::default(),
                };
                let reply = pm::encode_control_reply(&PmReply::Directory(d));
                io.write_u32(reply.len() as u32).await.unwrap();
                io.write_all(&reply).await.unwrap();
            }
            incarnation.unwrap()
        });
        let boot = pm
            .prepare_enrollment(endpoint.to_owned(), session)
            .await
            .unwrap();
        let registration = pm.enroll(&boot).await;
        let replay = timeout(Duration::from_secs(1), pm.enroll(&boot))
            .await
            .expect("retry should resolve from directory");
        let incarnation = timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
        if superseded {
            assert!(matches!(registration, Err(Error::StaleRoute { .. })));
            assert!(matches!(replay, Err(Error::StaleRoute { .. })));
        } else {
            let (registered, _) = registration.unwrap();
            assert_eq!(replay.unwrap().0, registered);
            assert_eq!((registered.id, registered.incarnation), (1, incarnation));
        }
    }
}
