#!/bin/sh
# 在独立的 Linux 用户和网络命名空间里，按 IPv4 包模拟双向时延、抖动和丢包。
set -eu
if [ "$#" -lt 5 ]; then
    echo "usage: $0 delay_ms jitter_ms loss_percent seed command [args...]" >&2
    exit 2
fi

exec unshare -Urn sh -eu -s -- "$@" <<'NETNS'
ip link set lo mtu 1500 up
ethtool -K lo tso off gso off gro off >&2
ip tuntap add dev weak0 mode tun
ip link set weak0 mtu 1500 up
# 允许从 TUN 回注源地址和目的地址均为 127.0.0.1 的包。
echo 1 > /proc/sys/net/ipv4/conf/weak0/route_localnet
echo 1 > /proc/sys/net/ipv4/conf/weak0/accept_local
echo 0 > /proc/sys/net/ipv4/conf/all/rp_filter
echo 0 > /proc/sys/net/ipv4/conf/weak0/rp_filter
tc qdisc add dev lo clsact
tc filter add dev lo egress protocol ip matchall action mirred egress redirect dev weak0

exec python3 - "$@" <<'PY'
import fcntl
import heapq
import json
import os
import random
import select
import struct
import subprocess
import sys
import time

delay, jitter, loss = map(float, sys.argv[1:4])
if not 0 <= jitter <= delay or not 0 <= loss <= 100:
    sys.exit('expected 0 <= jitter <= delay and 0 <= loss <= 100')
rng = random.Random(int(sys.argv[4]))
fd = os.open('/dev/net/tun', os.O_RDWR)
# Linux TUNSETIFF，IFF_TUN | IFF_NO_PI。每次读写一个完整 IP 包。
fcntl.ioctl(fd, 0x400454ca, struct.pack('16sH', b'weak0', 0x1001))
# 4 KiB 对照组可按单向流保序。相同到期时间按读包顺序交付。
ordered = os.environ.get('WEAKNET_FIFO') == '1'
last_due = {}
pending = []
packets = dropped = 0
child = subprocess.Popen(sys.argv[5:], stdin=subprocess.DEVNULL)
try:
    while child.poll() is None:
        while pending and pending[0][0] <= time.monotonic():
            _, _, packet = heapq.heappop(pending)
            if os.write(fd, packet) != len(packet):
                sys.exit('short TUN write')
        wait = max(0, pending[0][0] - time.monotonic()) if pending else 0.05
        if select.select([fd], [], [], wait)[0]:
            packet = os.read(fd, 65535)
            if packet[0] >> 4 != 4:
                continue
            packets += 1
            if rng.random() < loss / 100:
                dropped += 1
                continue
            due = time.monotonic() + rng.uniform(delay - jitter, delay + jitter) / 1000
            if ordered:
                # 基准的 TCP/UDP 包均不超过 MTU，IP 头后为源端口和目的端口。
                offset = (packet[0] & 15) * 4
                flow = packet[9], packet[12:20], packet[offset:offset + 4]
                last_due[flow] = due = max(due, last_due.get(flow, 0))
            heapq.heappush(pending, (due, packets, packet))
finally:
    if child.poll() is None:
        child.kill()
        child.wait()

stats = json.loads(subprocess.check_output(['ip', '-j', '-s', 'link', 'show', 'weak0']))[0]['stats64']
print(f'packets={packets} dropped={dropped}', file=sys.stderr)
if any(stats[d][k] for d in ('rx', 'tx') for k in ('errors', 'dropped')):
    sys.exit(f'unexpected TUN errors or drops: {stats}')
if not packets:
    sys.exit('no IPv4 packets observed')
sys.exit(child.returncode)
PY
NETNS
