#!/usr/bin/env bash
# 在独立运行中归因生产 GTC 的指令、缓存模型与分支，并观察堆分配和系统调用。
set -eu -o pipefail
export LC_ALL=C
bin=${1:?需要包含三个基准程序的目录}
out=${2:?需要输出目录}
mkdir -p "$out"
valgrind --version >"$out/tools.txt"
strace -V >>"$out/tools.txt"
uname -srm >>"$out/tools.txt"
sha256sum "$bin"/{book_baseline,io_baseline,queue_baseline} >>"$out/tools.txt"

# 只在生产入口及其被调函数执行时累计；夹具照常执行并影响进入时的缓存状态。
for levels in 10 100; do
    stem="$out/sweep-$levels"
    valgrind --tool=callgrind --cache-sim=yes --branch-sim=yes \
        --I1=32768,8,64 --D1=49152,12,64 --LL=31457280,15,64 \
        --collect-atstart=no '--toggle-collect=*place_limit_gtc_with_events*' \
        --callgrind-out-file="$stem.callgrind" --log-file="$stem.log" \
        "$bin/book_baseline" "sweep-$levels" 64 >"$stem.csv"
    # 优化器更改符号后，空的函数范围不能充当热点证据。
    awk '/^totals:/ && $2 > 0 { found=1 } END { exit !found }' "$stem.callgrind"
    callgrind_annotate --auto=no --show-percs=no --threshold=100 \
        --show=Ir,D1mr,D1mw,Bc,Bcm "$stem.callgrind" >"$stem.functions"
done

# 分配文件覆盖进程全程，按调用栈辨别撮合、建簿与校验。
valgrind --tool=dhat --num-callers=40 --dhat-out-file="$out/heap.json" \
    --log-file="$out/heap.log" "$bin/book_baseline" sweep-100 64 >"$out/heap.csv"

# 按描述符路径识别 WAL 和清单。压力统计含进程启动、所有线程和关闭。
strace -f -T -yy -e trace=write,fsync,fdatasync,rename,renameat,renameat2 \
    -o "$out/group-fsync.trace" "$bin/io_baseline" group-fsync 8 >"$out/group-fsync.csv"
strace -f -c -w -e trace=futex,sched_yield -o "$out/queue-pressure.trace" \
    "$bin/queue_baseline" queue-pressure 64 >"$out/queue-pressure.csv" 2>"$out/queue-pressure.log"
