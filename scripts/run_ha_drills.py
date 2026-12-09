"""在独立的三成员 etcd 上执行高可用故障演练，退出时回收本次创建的进程。"""

import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
HIDDEN = getattr(subprocess, "CREATE_NO_WINDOW", 0)
LOCAL_DRILL = (
    "worker::ha_local_drill::"
    "audited_local_durable_loses_only_the_acknowledged_suffix_missing_on_standby"
)
REQUIRED_CONTROL_DRILLS = {
    "ha_failover::graceful_shutdown_then_promote",
    "ha_failover::kill_before_ack_then_promote_and_fence_restarted_primary",
    "live_replication::authenticated_partial_commit_blocks_ingress_and_catches_up_in_same_epoch",
    "promotion::divergent_shadow_wal_blocks_promotion_and_reports_digest_fault",
    "promotion::promotion_halts_on_state_or_event_divergence_or_extra_replica_tail",
    "publisher::tests::process_exit_before_and_after_checkpoint_cas",
    "publisher::tests::primary_loss_fences_delivery_checkpoint_renewal_and_gc",
    "publisher::tests::stale_checkpoint_replays_exact_suffix_and_gc_tracks_slowest_durable_sink",
    "shard_discards_local_tail_not_synced_by_standby",
}


def executable(name):
    """允许通过环境指定可执行文件，默认在 PATH 中查找。"""
    path = shutil.which(os.environ.get(name.upper(), name))
    if path is None:
        raise SystemExit(f"找不到 {name}，请设置 {name.upper()} 或 PATH")
    return path


def addresses(count):
    """同时预留回环端口，避免为不同成员选择同一端口。"""
    with ExitStack() as sockets:
        urls = []
        for _ in range(count):
            listener = sockets.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
            listener.bind(("127.0.0.1", 0))
            urls.append(f"http://127.0.0.1:{listener.getsockname()[1]}")
        return urls


def stop(process):
    """只终止本次启动且仍在运行的节点，等待其释放数据目录。"""
    if process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def wait_for_cluster(ctl, endpoints, nodes):
    """等待每个成员成功提交健康探测，同时检查节点是否提前退出。"""
    deadline = time.monotonic() + 40
    while True:
        for process, log in nodes:
            if process.poll() is not None:
                raise RuntimeError(log.read_text(encoding="utf-8", errors="replace")[-2000:])
        result = subprocess.run(
            [ctl, "--endpoints", endpoints, "--command-timeout", "3s", "endpoint", "health"],
            capture_output=True, text=True, creationflags=HIDDEN, timeout=10,
        )
        if result.returncode == 0:
            print(result.stdout + result.stderr, flush=True)
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(result.stdout + result.stderr)
        time.sleep(0.25)


def main():
    etcd, ctl = executable("etcd"), executable("etcdctl")
    control = ["cargo", "test", "--locked", "-p", "matching-control", "--", "--ignored"]
    # Cargo 筛出零项时也能成功退出。先检查同一组筛选条件确实选中各故障窗口。
    listing = subprocess.run(
        [*control, "--list"], cwd=ROOT, check=True,
        stdout=subprocess.PIPE, text=True, encoding="utf-8",
    )
    registered = {
        line.rpartition(": ")[0] for line in listing.stdout.splitlines() if line.endswith(": test")
    }
    missing = REQUIRED_CONTROL_DRILLS - registered
    if missing:
        raise RuntimeError("缺少故障演练用例：" + "、".join(sorted(missing)))
    urls = addresses(6)
    clients, peers = urls[:3], urls[3:]
    endpoints = ",".join(clients)
    members = ",".join(f"n{i}={peer}" for i, peer in enumerate(peers))
    token = uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix="tide-ha-") as tmp, ExitStack() as stack:
        nodes = []
        for i in range(3):
            log = Path(tmp, f"n{i}.log")
            output = stack.enter_context(log.open("wb"))
            process = subprocess.Popen([
                etcd, "--name", f"n{i}", "--data-dir", str(Path(tmp, f"data{i}")),
                "--listen-client-urls", clients[i], "--advertise-client-urls", clients[i],
                "--listen-peer-urls", peers[i], "--initial-advertise-peer-urls", peers[i],
                "--initial-cluster", members, "--initial-cluster-token", token,
            ], stdout=output, stderr=subprocess.STDOUT, creationflags=HIDDEN)
            stack.callback(stop, process)
            nodes.append((process, log))
        wait_for_cluster(ctl, endpoints, nodes)
        env = {**os.environ, "TIDE_ETCD_TEST_ENDPOINTS": endpoints}
        local = subprocess.run([
            "cargo", "test", "--locked", "-p", "matching-runtime", "--lib",
            LOCAL_DRILL, "--", "--exact", "--format", "pretty", "--color", "never",
        ], cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True, encoding="utf-8")
        print(local.stdout, flush=True)
        local.check_returncode()
        if f"test {LOCAL_DRILL} ... ok" not in local.stdout.splitlines():
            raise RuntimeError("本地持久演练未执行预期用例")
        subprocess.run([*control, "--test-threads=1"], cwd=ROOT, env=env, check=True)
        wait_for_cluster(ctl, endpoints, nodes)


if __name__ == "__main__":
    main()
