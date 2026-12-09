//! 验证复制连接的双向 TLS、固定证书及握手期限。
use matching_control::TlsReplicaStream;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CA: &[u8] = include_bytes!("fixtures/test-ca.der");
const SERVER: &[u8] = include_bytes!("fixtures/test-server.der");
const SERVER_KEY: &[u8] = include_bytes!("fixtures/test-server-key.der");
const CLIENT: &[u8] = include_bytes!("fixtures/test-client.der");
const CLIENT_KEY: &[u8] = include_bytes!("fixtures/test-client-key.der");
const OTHER: &[u8] = include_bytes!("fixtures/test-other.der");
const OTHER_KEY: &[u8] = include_bytes!("fixtures/test-other-key.der");

fn configs() -> (Arc<rustls::ClientConfig>, Arc<rustls::ServerConfig>) {
    let server = matching_control::replica_server_config(
        &[CA],
        vec![CertificateDer::from(SERVER.to_vec())],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(SERVER_KEY.to_vec())),
    )
    .unwrap();
    let client = matching_control::replica_client_config(
        &[CA],
        vec![CertificateDer::from(CLIENT.to_vec())],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(CLIENT_KEY.to_vec())),
    )
    .unwrap();
    (Arc::new(client), Arc::new(server))
}

#[test]
fn secure_configs_reject_empty_roots_and_mismatched_keys() {
    let key = || PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(CLIENT_KEY.to_vec()));
    assert!(
        matching_control::replica_client_config(
            &[],
            vec![CertificateDer::from(CLIENT.to_vec())],
            key()
        )
        .is_err()
    );
    assert!(
        matching_control::replica_server_config(
            &[],
            vec![CertificateDer::from(SERVER.to_vec())],
            key()
        )
        .is_err()
    );
    assert!(
        matching_control::replica_server_config(
            &[CA],
            vec![CertificateDer::from(SERVER.to_vec())],
            key()
        )
        .is_err()
    );
}

#[test]
fn mutual_tls_checks_peer_certificate_and_transports_bytes() {
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            let mut stream = TlsReplicaStream::accept(
                socket,
                server,
                CLIENT,
                Instant::now() + Duration::from_secs(3),
            )
            .unwrap();
            let mut bytes = [0_u8; 4];
            stream.read_exact(&mut bytes).unwrap();
            assert_eq!(&bytes, b"test");
            stream.write_all(b"okay").unwrap();
            stream.flush().unwrap();
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let mut stream = TlsReplicaStream::connect(
            socket,
            client,
            name,
            SERVER,
            Instant::now() + Duration::from_secs(3),
        )
        .unwrap();
        stream.write_all(b"test").unwrap();
        stream.flush().unwrap();
        let mut bytes = [0_u8; 4];
        stream.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"okay");
        worker.join().unwrap();
    });
}

#[test]
fn wrong_peer_pin_is_rejected() {
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            assert!(
                TlsReplicaStream::accept(
                    socket,
                    server,
                    OTHER,
                    Instant::now() + Duration::from_secs(3)
                )
                .is_err()
            );
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let _result = TlsReplicaStream::connect(
            socket,
            client,
            name,
            SERVER,
            Instant::now() + Duration::from_secs(3),
        );
        worker.join().unwrap();
    });
}

#[test]
fn rotated_client_certificate_requires_explicit_pin_update() {
    for updated in [false, true] {
        let (_, server) = configs();
        let client = Arc::new(
            matching_control::replica_client_config(
                &[CA],
                vec![CertificateDer::from(OTHER.to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(OTHER_KEY.to_vec())),
            )
            .unwrap(),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let (socket, _) = listener.accept().unwrap();
                let pin = if updated { OTHER } else { CLIENT };
                let result = TlsReplicaStream::accept(
                    socket,
                    server,
                    pin,
                    Instant::now() + Duration::from_secs(3),
                );
                assert_eq!(result.is_ok(), updated);
            });
            let socket = std::net::TcpStream::connect(address).unwrap();
            let name = ServerName::try_from("server.test".to_string()).unwrap();
            let _result = TlsReplicaStream::connect(
                socket,
                client,
                name,
                SERVER,
                Instant::now() + Duration::from_secs(3),
            );
            worker.join().unwrap();
        });
    }
}

#[test]
fn server_requires_client_certificate() {
    let (_, server) = configs();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(CA.to_vec())).unwrap();
    let client = Arc::new(
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            assert!(
                TlsReplicaStream::accept(
                    socket,
                    server,
                    CLIENT,
                    Instant::now() + Duration::from_secs(3)
                )
                .is_err()
            );
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let _result = TlsReplicaStream::connect(
            socket,
            client,
            name,
            SERVER,
            Instant::now() + Duration::from_secs(3),
        );
        worker.join().unwrap();
    });
}

#[test]
fn handshake_times_out_if_peer_does_not_respond() {
    let (client, _) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (_socket, _) = listener.accept().unwrap();
            std::thread::sleep(Duration::from_millis(150));
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let start = Instant::now();
        assert!(
            TlsReplicaStream::connect(
                socket,
                client,
                name,
                SERVER,
                start + Duration::from_millis(30)
            )
            .is_err()
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        worker.join().unwrap();
    });
}

#[test]
fn handshake_slow_drip_respects_total_deadline() {
    let (client, _) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (mut socket, _) = listener.accept().unwrap();
            let mut hello = [0_u8; 4096];
            let _ = socket.read(&mut hello);
            for byte in [0x16_u8, 0x03, 0x03, 0x01, 0x00]
                .into_iter()
                .chain(std::iter::repeat_n(0, 50))
            {
                if socket.write_all(&[byte]).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let start = Instant::now();
        assert!(
            TlsReplicaStream::connect(
                socket,
                client,
                name,
                SERVER,
                start + Duration::from_millis(35)
            )
            .is_err()
        );
        assert!(start.elapsed() < Duration::from_millis(250));
        worker.join().unwrap();
    });
}

#[test]
fn encrypted_application_record_respects_shared_read_deadline() {
    use matching_control::ReplicationStream;
    struct SlowWire {
        /// 承载测试流量的实际 TCP 连接。
        socket: std::net::TcpStream,
        /// 控制是否模拟缓慢写入。
        slow: bool,
    }
    impl Read for SlowWire {
        fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
            self.socket.read(bytes)
        }
    }
    impl Write for SlowWire {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.slow && !bytes.is_empty() {
                std::thread::sleep(Duration::from_millis(10));
                self.socket.write(&bytes[..1])
            } else {
                self.socket.write(bytes)
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.socket.flush()
        }
    }
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            let mut wire = SlowWire {
                socket,
                slow: false,
            };
            let mut connection = rustls::ServerConnection::new(server).unwrap();
            while connection.is_handshaking() {
                connection.complete_io(&mut wire).unwrap();
            }
            wire.slow = true;
            let mut stream = rustls::StreamOwned::new(connection, wire);
            ready_tx.send(()).unwrap();
            let _result = stream
                .write_all(b"encrypted payload")
                .and_then(|()| stream.flush());
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let mut stream = TlsReplicaStream::connect(
            socket,
            client,
            name,
            SERVER,
            Instant::now() + Duration::from_secs(3),
        )
        .unwrap();
        ready_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        stream.set_io_timeout(Duration::from_millis(35)).unwrap();
        let started = Instant::now();
        let mut payload = [0_u8; 17];
        assert!(stream.read_exact(&mut payload).is_err());
        assert!(started.elapsed() < Duration::from_millis(250));
        drop(stream);
        worker.join().unwrap();
    });
}

#[test]
fn client_rejects_wrong_server_name_and_untrusted_ca() {
    for wrong_name in [true, false] {
        let (client, server) = configs();
        let client = if wrong_name {
            client
        } else {
            Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(rustls::RootCertStore::empty())
                    .with_client_auth_cert(
                        vec![CertificateDer::from(CLIENT.to_vec())],
                        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(CLIENT_KEY.to_vec())),
                    )
                    .unwrap(),
            )
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let (socket, _) = listener.accept().unwrap();
                assert!(
                    TlsReplicaStream::accept(
                        socket,
                        server,
                        CLIENT,
                        Instant::now() + Duration::from_secs(3)
                    )
                    .is_err()
                );
            });
            let socket = std::net::TcpStream::connect(address).unwrap();
            let name = ServerName::try_from(
                if wrong_name {
                    "other.test"
                } else {
                    "server.test"
                }
                .to_string(),
            )
            .unwrap();
            assert!(
                TlsReplicaStream::connect(
                    socket,
                    client,
                    name,
                    SERVER,
                    Instant::now() + Duration::from_secs(3)
                )
                .is_err()
            );
            worker.join().unwrap();
        });
    }
}

#[test]
fn client_rejects_wrong_server_pin() {
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            let _result = TlsReplicaStream::accept(
                socket,
                server,
                CLIENT,
                Instant::now() + Duration::from_secs(3),
            );
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        assert!(
            TlsReplicaStream::connect(
                socket,
                client,
                name,
                OTHER,
                Instant::now() + Duration::from_secs(3)
            )
            .is_err()
        );
        worker.join().unwrap();
    });
}

use matching_persistence::{DurableAppender, WalRecord};

/// 供写权核验和心跳测试使用的本地写入器。触发 WAL 追加或同步即令测试失败。
struct NoWrite;
impl DurableAppender for NoWrite {
    fn would_rotate(&self, _: &WalRecord) -> std::io::Result<bool> {
        panic!("写权查验不应访问 WAL")
    }
    fn append(&mut self, _: &WalRecord) -> std::io::Result<()> {
        panic!("写权查验不应追加 WAL")
    }
    fn sync(&mut self) -> std::io::Result<()> {
        panic!("写权查验不应同步 WAL")
    }
}

/// 连续核验超过最初申请的租约时长，期间应持续续租。显式撤销后，同一主节点应被拒绝。
#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn control_owner_verification_renews_authenticated_writer_and_fails_after_revoke() {
    use matching_control::{EtcdClient, FencedLog, ReplicatedAppender};
    use matching_domain::{ClusterId, ShardId};
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS").unwrap();
    let client = EtcdClient::new(
        endpoints.split(',').map(str::to_owned).collect(),
        Duration::from_secs(3),
        true,
    )
    .unwrap();
    let prefix = format!("/tide-test/control-writer/{}", std::process::id());
    let log = FencedLog::new(client, &prefix, ClusterId(194), ShardId(195)).unwrap();
    let writer = log.acquire_bound(2, CLIENT).unwrap();
    let identity = writer.replica_identity();
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    std::thread::scope(|scope| {
        let (done, rx) = std::sync::mpsc::sync_channel::<()>(1);
        let worker = scope.spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            let _tls = TlsReplicaStream::accept(socket, server, CLIENT, deadline()).unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(20));
        });
        let socket = std::net::TcpStream::connect(address).unwrap();
        let name = ServerName::try_from("server.test".to_string()).unwrap();
        let tls = TlsReplicaStream::connect(socket, client, name, SERVER, deadline()).unwrap();
        let mut appender = ReplicatedAppender::new_authenticated(
            NoWrite,
            tls,
            writer,
            32 * 1024 * 1024,
            Duration::from_secs(3),
        )
        .unwrap();
        let record = WalRecord {
            cluster_id: identity.cluster_id,
            shard_id: identity.shard_id,
            epoch: identity.epoch,
            flags: 0,
            shard_seq: 1,
            command_id: 1,
            engine_time: 0,
            payload: vec![1],
        };
        // 集群、分片或纪元任一项不匹配，都应在本地追加前拒绝。
        for (cluster_id, shard_id, epoch) in [
            (193, identity.shard_id, identity.epoch),
            (identity.cluster_id, 193, identity.epoch),
            (identity.cluster_id, identity.shard_id, 0),
        ] {
            let wrong = WalRecord {
                cluster_id,
                shard_id,
                epoch,
                ..record.clone()
            };
            assert_eq!(
                appender.append(&wrong).unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
        }
        let until = Instant::now() + Duration::from_secs(7);
        while Instant::now() < until {
            appender.verify_control_owner(identity.epoch).unwrap();
            std::thread::sleep(Duration::from_millis(100));
        }
        ureq::post(&format!(
            "{}/v3/lease/revoke",
            endpoints.split(',').next().unwrap()
        ))
        .set("Content-Type", "application/json")
        .send_string(&serde_json::json!({"ID":identity.lease_id.to_string()}).to_string())
        .unwrap();
        // 此前的核验已经成功，直接调用追加入口仍须重新验证写权。NoWrite 在任何本地写入时令测试失败。
        assert!(appender.append(&record).is_err());
        let mut next = log.acquire_bound(30, OTHER).unwrap();
        assert!(next.epoch() > identity.epoch);
        assert!(appender.verify_control_owner(identity.epoch).is_err());
        assert_eq!(log.committed().unwrap(), 0);
        next.revoke().unwrap();
        drop(appender);
        done.send(()).unwrap();
        worker.join().unwrap();
    });
}

/// 写权仍有效且查验请求持续到达时，认证备机断线也应在心跳期限内被发现。
#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn continuous_owner_verification_cannot_hide_a_disconnected_standby() {
    use matching_control::{EtcdClient, FencedLog, ReplicatedAppender};
    use matching_domain::{ClusterId, ShardId};
    use matching_persistence::{
        DurabilityConfig, DurabilityMode, DurableBatcher, FencedStandbyReplica, Profile,
        ReplicaEpochStore, ReplicationMode, StandbyReplica,
    };

    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    let control = EtcdClient::new(endpoints, Duration::from_secs(3), true).unwrap();
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("tide-owner-heartbeat-{}-{stamp}", std::process::id());
    let epoch_file = std::env::temp_dir().join(&name);
    let (cluster, shard) = (ClusterId(196), ShardId(197));
    let log = FencedLog::new(control, &format!("/tide-test/{name}"), cluster, shard).unwrap();
    let writer = log.acquire_bound(15, CLIENT).unwrap();
    let identity = writer.replica_identity();
    let local = DurableBatcher::new_with_config(
        NoWrite,
        DurabilityConfig {
            profile: Profile::Development,
            mode: DurabilityMode::FsyncEach,
            replication: ReplicationMode::LocalDurable,
            crash_recovery_required: true,
            ha_enabled: false,
            allow_data_loss_on_failover: false,
        },
        identity.epoch,
    )
    .unwrap();
    let replica = StandbyReplica::new(local, cluster.0, shard.0, identity.epoch, 1).unwrap();
    let mut standby = FencedStandbyReplica::new(
        replica,
        ReplicaEpochStore::create(&epoch_file, cluster.0, shard.0, identity.epoch, 0).unwrap(),
    )
    .unwrap();
    let deadline = || Instant::now().checked_add(Duration::from_secs(5)).unwrap();
    matching_control::activate_replica_writer(&log, &mut standby, identity, deadline()).unwrap();
    standby
        .confirm_reconciled(0, |_, _, _| {
            log.verify_bound_replica_writer(identity, CLIENT, deadline())
        })
        .unwrap();
    let (client, server) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let peer = scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            let mut tls = TlsReplicaStream::accept(socket, server, CLIENT, deadline()).unwrap();
            assert!(
                matching_control::serve_authenticated_replica_request(
                    &mut tls,
                    &log,
                    &mut standby,
                    identity,
                    1,
                    32 * 1024 * 1024,
                    Duration::from_secs(3)
                )
                .unwrap()
                .is_none()
            );
            // 启动的基线心跳已确认。随后直接关连接，双方的业务 WAL 始终为空。
        });
        let tls = TlsReplicaStream::connect(
            std::net::TcpStream::connect(addr).unwrap(),
            client,
            ServerName::try_from("server.test").unwrap(),
            SERVER,
            deadline(),
        )
        .unwrap();
        let mut appender = ReplicatedAppender::new_authenticated_reconnecting(
            NoWrite,
            tls,
            writer,
            32 * 1024 * 1024,
            Duration::from_secs(2),
            |_| Err(std::io::ErrorKind::ConnectionRefused.into()),
        )
        .unwrap();
        peer.join().unwrap();
        let until = deadline();
        let health = appender.health_handle();
        while health.ready() {
            assert!(Instant::now() < until, "持续核验写权掩盖了备机断线");
            appender.verify_control_owner(identity.epoch).unwrap();
        }
        assert_eq!(log.committed().unwrap(), 0);
        log.verify_bound_replica_writer(identity, CLIENT, deadline())
            .unwrap();
    });
    drop(standby);
    std::fs::remove_file(epoch_file).unwrap();
}
