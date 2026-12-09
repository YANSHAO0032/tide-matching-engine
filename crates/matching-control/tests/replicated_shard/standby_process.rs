//! 演练用备机进程。每次启动独占自己的 WAL、清单和纪元文件，通过真实 TLS 向主机确认前缀。
use super::*;
use matching_control::ReplicaWriterIdentity;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command as ProcessCommand, Stdio};

/// 传给备机子进程的环境变量名，其值是 WAL、清单和演练同步文件所在的根目录。
pub(super) const PROCESS_ROOT: &str = "TIDE_HA_STANDBY_PROCESS_ROOT";

/// 父进程负责在异常退出或演练结束时回收专用备机。
pub(super) struct Peer {
    /// 正在使用演练磁盘目录的备机进程。
    child: Child,
}

impl Peer {
    /// 在空目录启动，或从前一备机被终止时留下的目录恢复。
    pub(super) fn start(
        root: &Path,
        prefix: &str,
        identity: ReplicaWriterIdentity,
        restart: bool,
    ) -> Self {
        let stage = if restart { "restarted" } else { "initial" };
        let mut command = ProcessCommand::new(std::env::current_exe().unwrap());
        command.args([
            "--exact",
            "live_replication::authenticated_partial_commit_blocks_ingress_and_catches_up_in_same_epoch",
            "--ignored",
            "--nocapture",
        ])
        .env(PROCESS_ROOT, root)
        .env("TIDE_HA_STANDBY_STAGE", stage)
        .env("TIDE_HA_STANDBY_PREFIX", prefix)
        .env("TIDE_HA_STANDBY_EPOCH", identity.epoch.to_string())
        .env("TIDE_HA_STANDBY_LEASE", identity.lease_id.to_string())
        .stdout(Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000);
        }
        let mut peer = Self {
            child: command.spawn().unwrap(),
        };
        assert_ne!(peer.child.id(), std::process::id());
        peer.wait_for(&root.join(stage));
        peer
    }

    /// 等到备机进入指定故障窗口，并检查意外进程退出。
    pub(super) fn wait_for(&mut self, path: &Path) {
        eventually(|| {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "备机提前退出，等待 {}",
                path.display()
            );
            path.exists()
        });
    }

    /// 强制终止已刷盘但未成功发回确认的备机，等待系统释放其文件。
    pub(super) fn kill_and_wait(&mut self) {
        self.child.kill().unwrap();
        assert!(!self.child.wait().unwrap().success());
    }

    /// 等待接替进程退出并验证退出状态；父进程已通过健康窗口重新开放准入。
    pub(super) fn wait_for_exit(&mut self) {
        eventually(|| self.child.try_wait().unwrap().is_some());
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// 只在地址文件完整发布后读取本机监听地址。
pub(super) fn address(root: &Path, stage: &str) -> SocketAddr {
    fs::read_to_string(root.join(stage))
        .unwrap()
        .parse()
        .unwrap()
}

/// 从初始或严格恢复路径打开真实磁盘，再处理已认证的复制请求。
pub(super) fn serve(root: &Path) {
    let stage = std::env::var("TIDE_HA_STANDBY_STAGE").unwrap();
    let restart = match stage.as_str() {
        "initial" => false,
        "restarted" => true,
        _ => panic!("备机启动阶段未知"),
    };
    let identity = ReplicaWriterIdentity {
        cluster_id: CLUSTER.0,
        shard_id: SHARD_ID.0,
        epoch: std::env::var("TIDE_HA_STANDBY_EPOCH")
            .unwrap()
            .parse()
            .unwrap(),
        lease_id: std::env::var("TIDE_HA_STANDBY_LEASE")
            .unwrap()
            .parse()
            .unwrap(),
    };
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    let client = EtcdClient::new(endpoints, Duration::from_secs(3), true).unwrap();
    let log = FencedLog::new(
        client,
        &std::env::var("TIDE_HA_STANDBY_PREFIX").unwrap(),
        ClusterId(identity.cluster_id),
        ShardId(identity.shard_id),
    )
    .unwrap();
    let config = DurabilityConfig {
        profile: Profile::Development,
        mode: DurabilityMode::FsyncEach,
        replication: ReplicationMode::LocalDurable,
        crash_recovery_required: true,
        ha_enabled: false,
        allow_data_loss_on_failover: false,
    };
    let manifest_dir = root.join("standby-manifest");
    let wal_dir = root.join("standby-wal");
    let epoch_file = root.join("epoch");
    let (batcher, epochs) = if restart {
        let manifest = ManifestManager::<FileManifestStorage>::open_recovery(manifest_dir).unwrap();
        let local = RegisteredAppender::recover_local(
            wal_dir,
            4096,
            manifest,
            0,
            identity.cluster_id,
            identity.shard_id,
        )
        .unwrap();
        (
            DurableBatcher::resume_local(local, config, identity.epoch).unwrap(),
            ReplicaEpochStore::open(epoch_file, identity.cluster_id, identity.shard_id).unwrap(),
        )
    } else {
        let local = RegisteredAppender::new(
            SegmentWriter::new(wal_dir, 4096).unwrap(),
            ManifestManager::<FileManifestStorage>::open(manifest_dir).unwrap(),
        )
        .unwrap();
        (
            DurableBatcher::new_with_config(local, config, identity.epoch).unwrap(),
            ReplicaEpochStore::create(
                epoch_file,
                identity.cluster_id,
                identity.shard_id,
                identity.epoch,
                0,
            )
            .unwrap(),
        )
    };
    // 允许两条记录一帧，备机每次只持久确认一条。
    let replica = StandbyReplica::new(
        batcher,
        identity.cluster_id,
        identity.shard_id,
        identity.epoch,
        1,
    )
    .unwrap();
    let mut standby = FencedStandbyReplica::new(replica, epochs).unwrap();
    if !restart {
        matching_control::activate_replica_writer(&log, &mut standby, identity, deadline())
            .unwrap();
        standby
            .confirm_reconciled(0, |_, _, _| {
                log.verify_bound_replica_writer(identity, CLIENT_CERT, deadline())
            })
            .unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let (_, server_config) = replica_tls_configs();
    // 使用同目录重命名，以免父进程在地址写完前建立连接。
    let pending = root.join("listening.tmp");
    fs::write(&pending, listener.local_addr().unwrap().to_string()).unwrap();
    fs::rename(pending, root.join(stage)).unwrap();
    let accept = || {
        // 父进程若意外退出，备机也要在期限内释放该次演练的目录和端口。
        let until = deadline();
        let socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(err) => panic!("等待复制连接失败：{err}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        let raw = socket.try_clone().unwrap();
        let tls = TlsReplicaStream::accept(socket, server_config.clone(), CLIENT_CERT, deadline())
            .unwrap();
        (raw, tls)
    };
    let (_, mut tls) = accept();
    let request = |tls: &mut _, standby: &mut _| {
        matching_control::serve_authenticated_replica_request(
            tls, &log, standby, identity, 2, MAX_FRAME, TIMEOUT,
        )
    };
    if restart {
        assert_eq!(
            matching_control::restore_authenticated_replica_session(
                &tls,
                &log,
                &mut standby,
                identity,
                deadline()
            )
            .unwrap(),
            2
        );
        // 备机先比对已刷盘的重传记录并回送原序号，再刷盘并确认下一条新记录。
        for seq in [2, 3] {
            loop {
                if let Some(ack) = request(&mut tls, &mut standby).unwrap() {
                    assert_eq!((ack.first_seq, ack.through_seq), (seq, seq));
                    break;
                }
            }
        }
        drop(tls);
        let (_, mut tls) = accept();
        loop {
            let result = request(&mut tls, &mut standby);
            if root.join("finish").exists() {
                break;
            }
            assert!(result.unwrap().is_none());
        }
    } else {
        loop {
            if let Some(ack) = request(&mut tls, &mut standby).unwrap() {
                assert_eq!((ack.first_seq, ack.through_seq), (1, 1));
                break;
            }
        }
        drop(tls);
        let (socket, mut tls) = accept();
        assert!(request(&mut tls, &mut standby).unwrap().is_none());
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        assert_eq!(socket.peek(&mut [0; 1]).unwrap(), 1);
        fs::write(root.join("suffix-arrived"), []).unwrap();
        eventually(|| root.join("cut-ack").exists());
        socket.shutdown(std::net::Shutdown::Write).unwrap();
        assert!(request(&mut tls, &mut standby).is_err());
        assert_eq!(
            standby
                .active_prefix(identity.cluster_id, identity.shard_id, identity.epoch)
                .unwrap(),
            2
        );
        fs::write(root.join("ack-lost"), []).unwrap();
        // 父进程将在此窗口强杀备机；超时表示演练编排错误。
        std::thread::sleep(TIMEOUT);
        panic!("未在丢失确认的窗口终止备机");
    }
}
