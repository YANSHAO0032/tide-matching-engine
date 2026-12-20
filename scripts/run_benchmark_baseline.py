"""构建并测量撮合、队列与本地持久化的固定工作负载。"""

import argparse
import contextlib
import ctypes
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GROUPS = {
    "book_baseline": {
        "empty-insert": 1, "cancel": 32, "fifo": 1, "full-match": 1, "partial-match": 1,
        "sweep-10": 1, "sweep-100": 1, "ioc": 1, "fok-scan": 1, "iceberg": 1,
        "mixed-markets": 16,
    },
    "queue_baseline": {"ring-queue": 256, "queue-pressure": 64},
    "io_baseline": {"wal-append": 32, "group-fsync": 32, "snapshot": 1, "recovery": 32},
}


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True, encoding="utf-8").strip()


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def source_digest(path):
    """按 LF 换行计算源码指纹，兼容 Git 在 Windows 检出时转换的 CRLF。"""
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def workload_sources():
    paths = [
        *sorted((ROOT / "crates/matching-orderbook/examples/book_baseline").glob("*.rs")),
        ROOT / "crates/matching-runtime/examples/io_baseline.rs",
        ROOT / "crates/matching-runtime/examples/queue_baseline.rs",
        ROOT / "crates/matching-runtime/tests/t22_support/mod.rs",
    ]
    return {p.relative_to(ROOT).as_posix(): source_digest(p) for p in paths}


def parse_samples(output, count):
    rows = []
    for line in output.splitlines():
        ns, units = map(int, line.split(","))
        if min(ns, units) <= 0 or (rows and units != rows[0][1]):
            raise ValueError(f"无效样本 {line!r}")
        rows.append((ns, units))
    if len(rows) != count:
        raise ValueError(f"样本数 {len(rows)}，预期 {count}")
    return rows


def summarize(rows):
    ordered = sorted(ns for ns, _ in rows)
    result = {f"p{p}_ns": ordered[(p * len(rows) + 99) // 100 - 1] for p in (50, 95, 99)}
    result["elapsed_ns"] = sum(ordered)
    result["units"] = sum(units for _, units in rows)
    result["units_per_second"] = float(rate(result))
    return result


def rate(run):
    """比较保留精确比值，展示时才转成小数。"""
    return Fraction(run["units"] * 10**9, run["elapsed_ns"])


def median_rate(runs):
    return statistics.median(rate(run) for run in runs)


def regression(before, after):
    return 10 * after < 9 * before


def available_cpus():
    if os.name != "nt":
        return sorted(os.sched_getaffinity(0))
    mask, system = ctypes.c_size_t(), ctypes.c_size_t()
    if not ctypes.windll.kernel32.GetProcessAffinityMask(ctypes.c_void_p(-1), ctypes.byref(mask), ctypes.byref(system)):
        raise ctypes.WinError()
    return [cpu for cpu in range(mask.value.bit_length()) if mask.value & (1 << cpu)]


@contextlib.contextmanager
def affinity(cpus):
    """子进程从启动时起继承此集合，启动后恢复采集进程的亲和性。"""
    old = available_cpus()

    def apply(ids):
        if os.name == "nt":
            mask = ctypes.c_size_t(sum(1 << i for i in ids))
            if not ctypes.windll.kernel32.SetProcessAffinityMask(ctypes.c_void_p(-1), mask):
                raise ctypes.WinError()
        else:
            os.sched_setaffinity(0, ids)

    apply(cpus)
    try:
        yield
    finally:
        apply(old)


def windows_peak_rss(handle):
    """通过已退出子进程的句柄读取整个进程生命周期的峰值工作集，单位为字节。"""
    class ProcessMemoryCounters(ctypes.Structure):
        """遵循 Windows SDK 的 PROCESS_MEMORY_COUNTERS 字段顺序和本机字宽。"""
        _fields_ = [
            ("cb", ctypes.c_uint32),                       # 结构体大小，单位为字节。
            ("PageFaultCount", ctypes.c_uint32),           # 进程累计缺页次数。
            ("PeakWorkingSetSize", ctypes.c_size_t),       # 峰值工作集字节数，采集器报告此值。
            ("WorkingSetSize", ctypes.c_size_t),           # 当前工作集字节数。
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),  # 分页池配额的峰值用量，单位为字节。
            ("QuotaPagedPoolUsage", ctypes.c_size_t),      # 分页池配额的当前用量，单位为字节。
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),  # 非分页池配额的峰值用量，单位为字节。
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),      # 非分页池配额的当前用量，单位为字节。
            ("PagefileUsage", ctypes.c_size_t),            # 当前为进程提交的内存字节数。
            ("PeakPagefileUsage", ctypes.c_size_t),        # 为进程提交的内存字节数峰值。
        ]

    counters = ProcessMemoryCounters()
    if not ctypes.windll.psapi.GetProcessMemoryInfo(
        ctypes.c_void_p(handle), ctypes.byref(counters), ctypes.sizeof(counters)
    ):
        raise ctypes.WinError()
    return counters.PeakWorkingSetSize


def run_process(exe, case, total, cpus):
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        with affinity(cpus):
            proc = subprocess.Popen([exe, case, str(total)], stdout=out, stderr=err, cwd=ROOT)
        with proc:
            if os.name == "nt":
                proc.wait()
                rss = windows_peak_rss(int(proc._handle))
            else:
                _, status, resources = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
                rss = resources.ru_maxrss * 1024
            err.seek(0)
            details = err.read().decode("utf-8", errors="replace").strip()
            if proc.returncode or rss <= 0:
                raise RuntimeError(f"{case} exit={proc.returncode} RSS={rss}\n{details}")
            out.seek(0)
            return parse_samples(out.read().decode("ascii"), total), rss, details


def build():
    args = ["cargo", "build", "--locked", "--release", "--message-format=json-render-diagnostics"]
    for name in GROUPS:
        args += ["--example", name]
    artifacts = {}
    for line in command(*args).splitlines():
        msg = json.loads(line)
        if msg.get("executable") and msg["target"]["name"] in GROUPS:
            artifacts[msg["target"]["name"]] = Path(msg["executable"])
    if artifacts.keys() != GROUPS.keys():
        raise ValueError("缺少所需的 release 可执行文件")
    return artifacts


def host():
    if os.name == "nt":
        hardware = json.loads(command(
            "powershell.exe", "-NoProfile", "-Command",
            "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false); "
            "$p=Get-CimInstance Win32_Processor; "
            "@{cpu=$p.Name;cores=$p.NumberOfCores;logical=$p.NumberOfLogicalProcessors;"
            "disks=@(Get-CimInstance Win32_DiskDrive | % Model)} | ConvertTo-Json -Compress"
        ))
    else:
        info = Path("/proc/cpuinfo").read_text()
        hardware = {"cpu": next(x.partition(":")[2].strip() for x in info.splitlines()
                                if x.startswith(("model name", "Hardware", "Processor"))),
                    "logical": os.cpu_count(),
                    "temp_filesystem": command("findmnt", "-no", "SOURCE,FSTYPE,TARGET",
                                               "-T", tempfile.gettempdir())}
    return {"os": platform.platform(), "arch": platform.machine(), "hardware": hardware,
            "rustc": command("rustc", "-vV"), "cargo": command("cargo", "-V"),
            "profile": "release", "cargo_config": (ROOT / ".cargo/config.toml").read_text("utf-8"),
            "build_overrides": {k: v for k, v in os.environ.items()
                                if k in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_BUILD_TARGET",
                                         "CARGO_BUILD_RUSTFLAGS") or k.startswith("CARGO_PROFILE_RELEASE_")
                                or (k.startswith("CARGO_TARGET_") and k.endswith("_RUSTFLAGS"))},
            "temp_location": tempfile.gettempdir()}


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("需要正整数")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--samples", type=positive, default=200)
    parser.add_argument("--warmup", type=positive, default=16)
    parser.add_argument("--repeats", type=positive, default=3)
    parser.add_argument("--cpus", help="允许执行基准线程的逻辑 CPU 编号，以逗号分隔")
    parser.add_argument("--compare", type=Path, help="在同一台机器上采集的 summary.json")
    args = parser.parse_args()
    allowed = available_cpus()
    cpus = sorted(set(map(int, args.cpus.split(",")))) if args.cpus else allowed[:2]
    if not set(cpus).issubset(allowed):
        parser.error(f"CPU 必须属于 {allowed}")
    binaries = build()
    config = {**host(), "cpus": cpus, "samples": args.samples,
              "warmup": args.warmup, "repeats": args.repeats, "units": GROUPS,
              "workload_sources": workload_sources(), "dataset": "book-queue-io-v1"}
    prior = None
    if args.compare:
        prior = json.loads(args.compare.read_text("utf-8"))
        if not isinstance(prior, dict) or prior.get("config") != config:
            parser.error("比较双方的机器、参数或数据集不同")
    raw = {}
    cases = {}
    regressions = []
    for binary, workloads in GROUPS.items():
        for case, units in workloads.items():
            runs = []
            raw[case] = []
            for _ in range(args.repeats):
                rows, rss, details = run_process(binaries[binary], case, args.warmup + args.samples, cpus)
                if rows[0][1] != units:
                    raise ValueError(f"{case} 每批实际操作数与约定不符")
                measured = rows[args.warmup:]
                raw[case].append([ns for ns, _ in rows])
                runs.append({**summarize(measured), "peak_rss_bytes": rss, "diagnostics": details})
            current = median_rate(runs)
            cases[case] = {"runs": runs, "median_units_per_second": float(current)}
            if prior and regression(median_rate(prior["cases"][case]["runs"]), current):
                regressions.append(case)
            print(f"{case:16} {float(current):12,.0f} units/s", flush=True)
    report = {"config": config, "base_commit": command("git", "rev-parse", "HEAD"),
              "measured_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "binary_sha256": {key: digest(path) for key, path in binaries.items()},
              "cases": cases, "regressions": regressions}
    args.output.mkdir(parents=True, exist_ok=True)
    for name, data in (("samples", raw), ("summary", report)):
        (args.output / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    if regressions:
        sys.exit("以下吞吐回退超过 10%，须解释原因：" + ", ".join(regressions))


if __name__ == "__main__":
    main()
