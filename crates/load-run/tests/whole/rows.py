"""The whole-run measurement's rows (ADR-0047 decision 22, K2b-7e-2b-3d-4a).

Usage: rows.py BINARY OUT.jsonl [ROW ...]

BINARY is load-run's `whole` test binary, built with --release. Each row runs
in a scope of its own without swap and with an explicit memory.max, its stand
in another scope; the row's line (`WHOLE {...}`) and its journal are read
back, and each window's counted peak is set beside the heap-basis terms of its
phase as the journal's header carries them, with the realised counts that
guard it. Prints a row a line; appends the readings to OUT.jsonl. The
standard library only.
"""

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

STAND = r'''
import socket, sys, threading
port, mode, n, size = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
lock, out, released = threading.Lock(), [0], threading.Event()
body = b'"' + b"a" * max(size - 2, 0) + b'"'
def sent_all_but_the_last():
    with lock:
        out[0] += 1
        if out[0] >= n:
            released.set()
    released.wait()
def serve(c):
    buf = b""
    try:
        while True:
            d = c.recv(65536)
            if not d:
                break
            buf += d
            while b"\r\n\r\n" in buf:
                head, _, buf = buf.partition(b"\r\n\r\n")
                length = 0
                for h in head.split(b"\r\n")[1:]:
                    k, _, v = h.partition(b":")
                    if k.strip().lower() == b"content-length":
                        length = int(v)
                while len(buf) < length:
                    buf += c.recv(65536)
                buf = buf[length:]
                if mode == "never":
                    threading.Event().wait()
                elif mode == "now":
                    c.sendall(b"HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: "
                              + str(len(body)).encode() + b"\r\n\r\n" + body)
                elif mode == "held":
                    c.sendall(b"HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: "
                              + str(len(body)).encode() + b"\r\n\r\n" + body[:-1])
                    sent_all_but_the_last()
                    c.sendall(body[-1:])
                elif mode == "chunked":
                    c.sendall(b"HTTP/1.1 200 X\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\n\r\n"
                              + hex(len(body))[2:].encode() + b"\r\n" + body + b"\r\n")
                    sent_all_but_the_last()
                    c.sendall(b"0\r\n\r\n")
    except OSError:
        pass
    finally:
        c.close()
l = socket.socket()
l.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
l.bind(("127.0.0.1", port))
l.listen(8192)
while True:
    c, _ = l.accept()
    threading.Thread(target=serve, args=(c,), daemon=True).start()
'''

MIB = 1 << 20

# A row: the stand's mode, the reads at one instant, each answer's bytes, each
# request's body, the sockets' cap, the operation's timeout (µs), a zstd log,
# the scope's memory.max.
ROWS = {
    "L0": dict(mode="now", n=1, size=64, body=0, cap=16, timeout=3_000_000, zstd=0, most="1G"),
    "L5": dict(mode="now", n=1, size=64, body=0, cap=16, timeout=3_000_000, zstd=1, most="1G"),
    "L1-125": dict(mode="held", n=125, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G"),
    "L1-250": dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G"),
    "L1c-250": dict(mode="chunked", n=250, size=2, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G"),
    "L2-200-1k": dict(mode="never", n=200, size=0, body=1024, cap=512, timeout=500_000, zstd=0, most="2G"),
    "L2-400-1k": dict(mode="never", n=400, size=0, body=1024, cap=512, timeout=500_000, zstd=0, most="2G"),
    "L2-400-64k": dict(mode="never", n=400, size=0, body=65536, cap=512, timeout=500_000, zstd=0, most="2G"),
    # K2b-7e-2b-3d-4b: idle sources, one read each; the kernel's sockets with
    # every body sent at once; THP off and on; arenas over four sources.
    "L4-1-100": dict(mode="now", n=1, size=64, body=0, cap=100, timeout=3_000_000, zstd=0, most="1G", sources=1),
    "L4-4-100": dict(mode="now", n=4, size=64, body=0, cap=100, timeout=3_000_000, zstd=0, most="1G", sources=4),
    "L4-1-1000": dict(mode="now", n=1, size=64, body=0, cap=1000, timeout=3_000_000, zstd=0, most="4G", sources=1),
    "L4-4-1000": dict(mode="now", n=4, size=64, body=0, cap=1000, timeout=3_000_000, zstd=0, most="8G", sources=4),
    "L6": dict(mode="now", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G"),
    "L1-250-thp-off": dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G", thp="off"),
    "L1-250-thp-on": dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G",
                          env={"GLIBC_TUNABLES": "glibc.malloc.hugetlb=1"}),
    "L1-4x-250": dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="4G", sources=4),
    "L1-4x-250-arena1": dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="4G",
                             sources=4, env={"MALLOC_ARENA_MAX": "1"}),
}

# K2b-7e-2b-3d-4c: 1,200 reads at 200 a second, answered at once, the process
# stopped 2 s into its run for 0, 0.25, 0.5 and 1 s — below the operation's
# 3 s; and at 500 ms timeouts, a stop of 1 s past them (the late handles).
for stop in (0, 0.25, 0.5, 1.0):
    ROWS[f"S3-{stop}"] = dict(mode="now", n=1200, size=4096, body=0, cap=1024, timeout=3_000_000, zstd=0, most="3G",
                              every=5_000, stop=stop, stop_at=2.0)
ROWS["S3-late"] = dict(mode="never", n=400, size=0, body=1024, cap=512, timeout=500_000, zstd=0, most="2G",
                       every=5_000, stop=1.0, stop_at=0.6)
ROWS["S3-late-0"] = dict(mode="never", n=400, size=0, body=1024, cap=512, timeout=500_000, zstd=0, most="2G",
                         every=5_000)
# K2b-7e-2b-3e-3c: M2, the writer's samples holding the machine — 1,200 reads
# at 200 a second, the channel 1 and 64 lines behind, the sampler at its floor
# and off; M3, a prober reading glibc's arenas every 100 ms beside four
# sources, against none; M6, the sockets' memory as the samples see it at 1 s
# and 100 ms against the 20 ms outside sampler, the answers held.
# The control samples at an hour: its baseline and finish alone, the channel's
# full sends still counted (the count lives with the sampler).
for behind in (1, 64):
    for period in (3_600_000_000, 100_000):
        ROWS[f"M2-b{behind}-p{period // 1000}"] = dict(mode="now", n=1200, size=4096, body=0, cap=1024,
                                                      timeout=3_000_000, zstd=0, most="3G", every=5_000,
                                                      env={"WHOLE_BEHIND": str(behind), "WHOLE_PERIOD": str(period)})
for prober in ("0", "1"):
    ROWS[f"M3-prober{prober}"] = dict(mode="now", n=1200, size=4096, body=0, cap=1024, timeout=3_000_000, zstd=0,
                                     most="3G", every=5_000, sources=4,
                                     env={"WHOLE_PROBER": prober, "WHOLE_PERIOD": "100000"})
# K2b-7e-2b-3e-3c-2's S2: a launch-size row with glibc's probe at the baseline
# and the finish, their walks' time and chunks.
ROWS["S2-probe-small"] = dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0, most="3G",
                              env={"WHOLE_PROBE": "1"})
ROWS["S2-probe"] = dict(mode="held", n=900, size=MIB, body=0, cap=1000, timeout=10_000_000, zstd=0, most="12G",
                        env={"WHOLE_PROBE": "1"})
for period in (1_000_000, 100_000):
    ROWS[f"M6-p{period // 1000}"] = dict(mode="held", n=250, size=MIB, body=0, cap=256, timeout=10_000_000, zstd=0,
                                        most="3G", env={"WHOLE_PERIOD": str(period)})
# The server's matrix: answers held at a cap of 1,000, one source and four,
# THP off and on, one arena and the default; every body sent at once.
ROWS["S1-1"] = dict(mode="held", n=900, size=MIB, body=0, cap=1000, timeout=10_000_000, zstd=0, most="12G")
ROWS["S1-1-thp-off"] = dict(ROWS["S1-1"], thp="off")
ROWS["S1-1-thp-on"] = dict(ROWS["S1-1"], env={"GLIBC_TUNABLES": "glibc.malloc.hugetlb=1"})
ROWS["S1-4"] = dict(mode="held", n=900, size=MIB, body=0, cap=4000, timeout=10_000_000, zstd=0, most="24G", sources=4)
ROWS["S1-4-arena1"] = dict(ROWS["S1-4"], env={"MALLOC_ARENA_MAX": "1"})
ROWS["S2"] = dict(mode="now", n=900, size=MIB, body=0, cap=1000, timeout=10_000_000, zstd=0, most="12G")

CGROUP = ("anon", "sock", "kernel_stack", "file", "shmem", "pagetables", "slab_unreclaimable")


def cgroup_of(unit):
    """The scope's cgroup directory, once systemd has made it."""
    for _ in range(200):
        shown = subprocess.run(["systemctl", "--user", "show", "-p", "ControlGroup", "--value", unit],
                               capture_output=True, text=True).stdout.strip()
        if shown and os.path.isdir("/sys/fs/cgroup" + shown):
            return "/sys/fs/cgroup" + shown
        time.sleep(0.01)
    return None


def stopped(proc, d, at, length):
    """The harness stopped `at` s after its run starts, for `length` s: a
    whole process stalled (K2b-7e-2b-3d-4c)."""
    marker = os.path.join(d, "started")
    while not os.path.exists(marker) and proc.poll() is None:
        time.sleep(0.005)
    time.sleep(at)
    if proc.poll() is None:
        os.kill(proc.pid, signal.SIGSTOP)
        time.sleep(length)
        os.kill(proc.pid, signal.SIGCONT)


def sampled(proc, unit):
    """The scope's memory, sampled from outside every 20 ms while `proc`
    runs: each `memory.stat` field's most, and `memory.peak`'s last."""
    most = {k: 0 for k in CGROUP}
    peak = 0
    path = cgroup_of(unit)
    while proc.poll() is None and path:
        try:
            for line in open(path + "/memory.stat"):
                k, v = line.split()
                if k in most:
                    most[k] = max(most[k], int(v))
            peak = max(peak, int(open(path + "/memory.peak").read()))
        except OSError:
            break
        time.sleep(0.02)
    return {**most, "peak": peak}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def listening(port, within=10.0):
    end = time.monotonic() + within
    while time.monotonic() < end:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    sys.exit(f"the stand never listened on {port}")


def journal_of(path, timeout):
    """The header's memory and the realised counts, each at its most at once:
    the attempts in flight (sent, not answered), the handles late (past their
    step's deadline, its release and `timeout`, until their answer — what
    `late_shape` prices), the steps released and not ended."""
    with open(path) as f:
        lines = [json.loads(l) for l in f]
    memory = lines[0]["header"]["admission"]["memory"]
    inflight = most_inflight = late = most_late = pending = most_pending = 0
    ended, answered = set(), set()
    for l in lines[1:-1]:
        (kind, v), = l.items()
        if kind == "released":
            pending += 1
            most_pending = max(most_pending, pending)
        if kind == "end":
            pending = max(0, pending - 1)
        if kind == "sent":
            inflight += 1
            most_inflight = max(most_inflight, inflight)
        elif kind == "answer":
            if v.get("ignored") is None:
                inflight = max(0, inflight - 1)
            key = v["line"]
            answered.add(key)
            if key in ended:
                late = max(0, late - 1)
        elif kind == "end":
            key = v["line"]
            ended.add(key)
            if key not in answered:
                late += 1
                most_late = max(most_late, late)
    released_at, answered_at = {}, {}
    for l in lines[1:-1]:
        (kind, v), = l.items()
        if kind == "released":
            released_at[v["line"]] = int(v["at"])
        elif kind == "answer" and v.get("ignored") is None:
            answered_at.setdefault(v["line"], int(v["at"]))
    events = []
    for line, at in answered_at.items():
        deadline = released_at.get(line, 0) + timeout
        if at > deadline:
            events += [(deadline, 1), (at, -1)]
    now = most_late = 0
    for _, d in sorted(events):
        now += d
        most_late = max(most_late, now)
    return memory, most_inflight, most_late, most_pending


def lags(path):
    """K2b-7e-2b-3e-3c: each dispatch's lateness against its due, the
    samples' count and their groups' reads, the journal's channel full and
    waited at the last sample, and each sampled cgroup field's most."""
    with open(path) as f:
        lines = [json.loads(l) for l in f]
    late, samples, took, most = [], [], [], {k: 0 for k in CGROUP}
    first = None
    for l in lines[1:]:
        (kind, v), = l.items()
        if kind == "dispatch":
            late.append(int(v["at"]) - int(v["due"]))
            if first is None:
                first = late[-1]
        elif kind == "sample":
            samples.append(v)
            t = 0
            for g in ("process", "cgroup"):
                if "read" in v[g]:
                    t += int(v[g]["read"]["took"])
            took.append(t)
            if "read" in v["cgroup"]:
                for k in most:
                    if k in v["cgroup"]["read"] and v["cgroup"]["read"][k] is not None:
                        most[k] = max(most[k], int(v["cgroup"]["read"][k]))
    late.sort()
    took.sort()
    q = lambda xs, p: xs[int((len(xs) - 1) * p)] if xs else None
    last = samples[-1]["live"] if samples else {}
    probe = {s["why"]: (int(s["allocator"]["took"]), s["allocator"].get("chunks"), s["allocator"]["state"])
             for s in samples if s["why"] in ("baseline", "finish")}
    return {"late_first": first, "probe": probe,
            "late_p50": q(late, 0.5), "late_p99": q(late, 0.99), "late_max": late[-1] if late else None,
            "dispatches": len(late), "samples": len(samples), "took_p50": q(took, 0.5), "took_max": q(took, 1.0),
            "full": int(last.get("full", 0)), "waited": int(last.get("waited", 0)), "sampled_most": most}


def sums(memory):
    """The heap-basis terms by phase, and named terms' counts and costs."""
    out = {p: 0 for p in ("fixed", "stages", "gates", "run", "pool")}
    named = {}
    for t in memory["terms"]:
        if t["basis"] == "heap":
            out[t["phase"]] += int(t["bytes"])
        named.setdefault(t["part"], []).append((int(t["count"]), int(t["cost"]), int(t["rest"]), int(t["bytes"])))
    return out, named


def row(binary, name):
    r = ROWS[name]
    port = free_port()
    with tempfile.TemporaryDirectory(dir=os.environ.get("WHOLE_TMP")) as d:
        script = os.path.join(d, "stand.py")
        with open(script, "w") as f:
            f.write(STAND)
        stand = subprocess.Popen(
            ["systemd-run", "--user", "--scope", "-q", "--", "python3", "-I", script, str(port), r["mode"], str(r["n"]), str(r["size"])],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            listening(port)
            env = {"WHOLE_PORT": str(port), "WHOLE_N": str(r["n"]), "WHOLE_BODY": str(r["body"]), "WHOLE_CAP": str(r["cap"]),
                   "WHOLE_TIMEOUT": str(r["timeout"]), "WHOLE_ZSTD": str(r["zstd"]), "WHOLE_DIR": d,
                   "WHOLE_SOURCES": str(r.get("sources", 1)), "WHOLE_THP": r.get("thp", "default"),
                   "WHOLE_EVERY": str(r.get("every", 0)), **r.get("env", {})}
            unit = f"whole-{name}-{os.getpid()}".replace(".", "-") + ".scope"
            cmd = ["systemd-run", "--user", "--scope", "-q", f"--unit={unit}", "-p", f"MemoryMax={r['most']}",
                   "-p", "MemorySwapMax=0", "--", "env"]
            cmd += [f"{k}={v}" for k, v in env.items()]
            cmd += [binary, "--ignored", "--exact", "row", "--nocapture", "--test-threads=1"]
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            if r.get("stop"):
                stopper = threading.Thread(target=stopped, args=(proc, d, r["stop_at"], r["stop"]))
                stopper.start()
            cgroup = sampled(proc, unit)
            stdout, stderr = proc.communicate(timeout=600)
            got = [l[l.index("WHOLE {") + len("WHOLE "):] for l in stdout.splitlines() if "WHOLE {" in l]
            if proc.returncode or not got:
                sys.exit(f"{name}: {proc.returncode}\n{stdout[-3000:]}\n{stderr[-3000:]}")
            line = json.loads(got[0])
            memory, inflight, late, pending = journal_of(line["journal"], r["timeout"])
            lag = lags(line["journal"])
            probes = sorted(line.get("probes", []))
        finally:
            stand.terminate()
            stand.wait(timeout=10)
    phases, named = sums(memory)
    return {"row": name, **r, "need": line["need"], "edges": line["edges"], "phases": phases,
            "named": named, "inflight": inflight, "late": late, "pending": pending, "cgroup": cgroup,
            "lag": lag, "probes": {"n": len(probes), "p50": probes[len(probes) // 2] if probes else None,
                                   "max": probes[-1] if probes else None}}


def window(reading, edge):
    """An edge's window: its counted peak past the base's heap."""
    base = reading["edges"][0]["now"]
    e = next(x for x in reading["edges"] if x["edge"] == edge)
    return e["peak"] - base


def compare(path):
    """The predictions' slopes and readings, from the rows OUT.jsonl holds, each
    bound read from the rows' own journals (the terms), never a constant."""
    rows = {}
    for l in open(path):
        r = json.loads(l)
        rows[r["row"]] = r

    def e(name, edge):
        return next(x for x in rows[name]["edges"] if x["edge"] == edge)

    def ran(name):
        return window(rows[name], "ran")

    def cost(name, part):
        count, each, rest, _ = rows[name]["named"][part][0]
        return each

    if {"L1-125", "L1-250"} <= rows.keys():
        slope = (ran("L1-250") - ran("L1-125")) / 125
        bound = cost("L1-250", "answers")
        print(f"P2: {slope:.0f} B an answer, its term's cost {bound}: {'held' if 1_048_576 <= slope <= bound else 'REFUTED'}")
    if "L1c-250" in rows:
        rise = e("L1c-250", "ran")["hwm"] - e("L1c-250", "started")["hwm"]
        print(f"P3: resident rise {rise} of counted {ran('L1c-250')} ({rise / ran('L1c-250'):.3f})")
    if {"L2-200-1k", "L2-400-1k"} <= rows.keys():
        slope = (ran("L2-400-1k") - ran("L2-200-1k")) / 200
        priced = (rows["L2-400-1k"]["need"] - rows["L2-200-1k"]["need"]) / 200
        connection = cost("L2-400-1k", "connections")
        print(f"P4: {slope:.0f} B an attempt in flight, priced {priced:.0f} by the needs' slope, "
              f"{priced + connection:.0f} with a connection's {connection}")
    if {"L4-1-100", "L4-4-100"} <= rows.keys() or {"L4-1-1000", "L4-4-1000"} <= rows.keys():
        for cap in (100, 1000):
            one, four = f"L4-1-{cap}", f"L4-4-{cap}"
            if {one, four} <= rows.keys():
                idle = (e(four, "started")["now"] - e(one, "started")["now"]) / 3
                own = sum(int(t[3]) for part in ("runtime", "carrier_source", "keeping") for t in rows[one]["named"][part])
                print(f"P6: a source's own at idle, cap {cap}: {idle:.0f} B counted, priced {own}")
    if "L6" in rows:
        c = rows["L6"]["cgroup"]
        print(f"P7: the kernel's sockets {c['sock']} B at most, 250 bodies of 1 MiB in flight; anon {c['anon']}, "
              f"kernel stacks {c['kernel_stack']}, the scope's peak {c['peak']}")
    for name in ("L1-250-thp-off", "L1-250-thp-on"):
        if name in rows:
            r = e(name, "ran")
            print(f"P8: {name}: anon huge {max(x['anon_huge'] for x in rows[name]['edges'])}, high-water rise "
                  f"{r['hwm'] - e(name, 'started')['hwm']} of counted {ran(name)}")
    if {"L1-4x-250", "L1-4x-250-arena1"} <= rows.keys():
        for name in ("L1-4x-250", "L1-4x-250-arena1"):
            r = e(name, "ran")
            print(f"P9: {name}: high-water {r['hwm']}, counted {ran(name)}, glibc's arena {r['arena']}, free {r['fordblks']}")
    for name in rows:
        r = e(name, "ran")
        if "stacks" in r:
            print(f"P10: {name}: stacks {r['stacks']} B over {r['threads']} threads ({r['stacks'] // max(r['threads'], 1)} B each)")
    stalls = sorted((rows[n]["stop"], n) for n in rows if n.startswith("S3-") and n[3:].replace(".", "").isdigit())
    for stop, name in stalls:
        print(f"P11: stop {stop} s: pending at most {rows[name]['pending']}, in flight {rows[name]['inflight']}, "
              f"counted {ran(name)}; 200 a second over the stop is {200 * stop:.0f}")
    if {"S3-late", "S3-late-0"} <= rows.keys():
        late = sum(int(t[3]) for p in ("records", "shell_attempts", "carrier_attempts") for t in rows["S3-late"]["named"][p])
        print(f"P12: the stop past the deadlines holds {ran('S3-late') - ran('S3-late-0')} B more, "
              f"the late terms price {late}")
    if {"L0", "L5"} <= rows.keys():
        d = lambda n: e(n, "opened")["uordblks"] - e(n, "opened")["now"]
        print(f"P5: zstd's outside the counter {d('L5') - d('L0')} B, its term {cost('L5', 'decoder')}")


def main():
    if sys.argv[1] == "--compare":
        compare(sys.argv[2])
        return
    binary, out, names = sys.argv[1], sys.argv[2], sys.argv[3:] or list(ROWS)
    for name in names:
        reading = row(binary, name)
        with open(out, "a") as f:
            f.write(json.dumps(reading) + "\n")
        p = reading["phases"]
        fixed = p["fixed"]
        print(f"{name}: need {reading['need']}, in flight {reading['inflight']}, late {reading['late']}")
        print(f"  lag {reading['lag']}, probes {reading['probes']}, outside {reading['cgroup']}")
        for edge, phase in (("stage 2", "stages"), ("stage 3", "gates"), ("ran", "run")):
            sum_ = fixed + p[phase] + (p["pool"] if phase == "run" else 0)
            got = window(reading, edge)
            print(f"  {edge}: counted {got} of {sum_} ({got / sum_:.3f})")


if __name__ == "__main__":
    main()
