#!/usr/bin/env python3
"""Measure jongodb against MongoDB Testcontainers with the same Spring Boot test code.

Every sample is a fresh `java` process started by this script, so wall time, peak RSS and CPU time
are read from the operating system (wait4), not estimated. Standard library only.

    python3 run.py                 # full run, writes results/latest.{json,md}
    python3 run.py --quick         # few samples, for checking that everything works
    python3 run.py --backends jongodb   # no Docker needed
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
HARNESS = "org.jongodb.benchmark.harness."
OPERATIONS = [
    ("insertOne", "insertOne"),
    ("findById", "find by `_id`"),
    ("findByIndexedField", "find by indexed field"),
    ("findByUnindexedFieldSortLimit", "find by unindexed field + sort + limit 20"),
    ("updateOne", "updateOne (`$set` + `$inc`)"),
    ("aggregateMatchGroup", "aggregate (`$match` + `$group` + `$sort` + `$limit`)"),
    ("deleteOne", "deleteOne"),
]


# ---------------------------------------------------------------------------------------------------
# process helpers


def sh(cmd: list[str], **kwargs) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kwargs).stdout.strip()


def try_sh(cmd: list[str]) -> str | None:
    try:
        return sh(cmd)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def spawn_java(classpath: str, main: str, props: dict, xmx: str, log_dir: Path):
    result_file = tempfile.NamedTemporaryFile(prefix="bench-", suffix=".json", delete=False)
    result_file.close()
    cmd = ["java", f"-Xmx{xmx}", "-XX:+EnableDynamicAgentLoading"]
    cmd += [f"-D{key}={value}" for key, value in props.items()]
    cmd += [f"-Dbench.resultFile={result_file.name}", "-cp", classpath, HARNESS + main]
    log = open(log_dir / f"{main}-{props['bench.backend']}.log", "ab")
    started = time.perf_counter()
    process = subprocess.Popen(cmd, stdout=log, stderr=log, cwd=HERE)
    return process, started, result_file.name, log


def reap_java(spawned) -> dict:
    process, started, result_path, log = spawned
    _, status, usage = os.wait4(process.pid, 0)
    wall_millis = (time.perf_counter() - started) * 1000.0
    process.returncode = os.waitstatus_to_exitcode(status)
    log.close()
    try:
        if process.returncode != 0:
            raise RuntimeError(f"probe exited with {process.returncode}; see {log.name}")
        with open(result_path) as handle:
            result = json.load(handle)
    finally:
        os.unlink(result_path)
    # ru_maxrss is bytes on macOS and kilobytes on Linux.
    rss_unit = 1 if sys.platform == "darwin" else 1024
    result["processWallMillis"] = wall_millis
    result["processPeakRssBytes"] = usage.ru_maxrss * rss_unit
    result["processCpuSeconds"] = usage.ru_utime + usage.ru_stime
    return result


def run_java(classpath, main, props, xmx, log_dir) -> dict:
    return reap_java(spawn_java(classpath, main, props, xmx, log_dir))


def stats(values: list) -> dict | None:
    values = [value for value in values if value is not None]
    if not values:
        return None
    return {
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
        "n": len(values),
    }


def summarize(samples: list[dict], keys: list[str]) -> dict:
    return {key: stats([sample.get(key) for sample in samples]) for key in keys if stats([s.get(key) for s in samples])}


# ---------------------------------------------------------------------------------------------------
# environment


def host_environment() -> dict:
    env = {"os": platform.platform(), "arch": platform.machine()}
    if sys.platform == "darwin":
        env["cpu"] = try_sh(["sysctl", "-n", "machdep.cpu.brand_string"])
        env["logicalCpus"] = int(try_sh(["sysctl", "-n", "hw.ncpu"]) or 0)
        env["memoryBytes"] = int(try_sh(["sysctl", "-n", "hw.memsize"]) or 0)
        env["osVersion"] = f"macOS {try_sh(['sw_vers', '-productVersion'])}"
    else:
        cpuinfo = Path("/proc/cpuinfo").read_text() if Path("/proc/cpuinfo").exists() else ""
        models = [line.split(":", 1)[1].strip() for line in cpuinfo.splitlines() if line.startswith("model name")]
        env["cpu"] = models[0] if models else platform.processor()
        env["logicalCpus"] = os.cpu_count()
        meminfo = Path("/proc/meminfo").read_text() if Path("/proc/meminfo").exists() else ""
        for line in meminfo.splitlines():
            if line.startswith("MemTotal:"):
                env["memoryBytes"] = int(line.split()[1]) * 1024
        release = try_sh(["sh", "-c", ". /etc/os-release && echo \"$PRETTY_NAME\""])
        env["osVersion"] = release or platform.platform()
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.strip().splitlines()
    env["jdk"] = java[1].strip() if len(java) > 1 else (java[0] if java else "unknown")
    return env


def docker_environment(image: str) -> dict | None:
    raw = try_sh(["docker", "info", "--format", "{{json .}}"])
    if not raw:
        return None
    info = json.loads(raw)
    if not info.get("ServerVersion"):
        return None
    env = {
        "serverVersion": info.get("ServerVersion"),
        "operatingSystem": info.get("OperatingSystem"),
        "kernel": info.get("KernelVersion"),
        "cpus": info.get("NCPU"),
        "memoryBytes": info.get("MemTotal"),
        # Docker Desktop, colima and similar run the engine inside a Linux VM on macOS/Windows.
        "runsInVm": sys.platform != "linux",
    }
    return env


def image_size(image: str) -> int | None:
    out = try_sh(["docker", "image", "inspect", image, "--format", "{{.Size}}"])
    return int(out) if out else None


def ensure_image(image: str) -> float | None:
    """Pulls the image if it is missing and returns how long the pull took."""
    if image_size(image) is not None:
        return None
    started = time.perf_counter()
    subprocess.run(["docker", "pull", "--quiet", image], check=True, stdout=subprocess.DEVNULL)
    return time.perf_counter() - started


def configure_docker_host() -> None:
    """Testcontainers does not read the docker CLI context, so pass the socket along explicitly."""
    if os.environ.get("DOCKER_HOST"):
        return
    host = try_sh(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"])
    if host and host != "unix:///var/run/docker.sock":
        os.environ["DOCKER_HOST"] = host
        os.environ.setdefault("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")


# ---------------------------------------------------------------------------------------------------
# phases


def host_cpu_busy_percent(seconds: float = 1.0) -> float | None:
    """Share of all host CPUs in use over `seconds`, measured while no benchmark JVM is running."""
    try:
        if sys.platform == "darwin":
            output = sh(["top", "-l", "2", "-n", "0", "-s", str(max(1, int(seconds)))])
            idle = [line for line in output.splitlines() if line.startswith("CPU usage:")][-1]
            return round(100.0 - float(idle.split(",")[-1].strip().split("%")[0]), 1)

        def read() -> tuple[int, int]:
            fields = [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
            return sum(fields), fields[3] + fields[4]

        total_before, idle_before = read()
        time.sleep(seconds)
        total_after, idle_after = read()
        return round(100.0 * (1 - (idle_after - idle_before) / max(1, total_after - total_before)), 1)
    except (subprocess.CalledProcessError, FileNotFoundError, OSError, IndexError, ValueError):
        return None


def note_load(ctx, phase: str) -> None:
    """Records how busy the host is before a round (our JVMs have exited), so a run made on a busy machine shows it.

    With --max-busy the round waits until the host is below that share; the round is never chosen by its result.
    """
    busy = host_cpu_busy_percent()
    waited = 0
    while busy is not None and ctx.max_busy is not None and busy > ctx.max_busy:
        if waited >= 1800:
            raise SystemExit(f"host CPU stayed above {ctx.max_busy}% for 30 minutes before a {phase} round")
        print(f"  host CPU {busy}% busy, above {ctx.max_busy}%: waiting before the next {phase} round", flush=True)
        ctx.load_waits.append({"phase": phase, "busy": busy})
        time.sleep(10)
        waited += 10
        busy = host_cpu_busy_percent()
    if busy is not None:
        ctx.load.setdefault(phase, []).append(busy)


def interleaved(backends: list[str], rounds: int):
    """Alternates the backend order every round so slow drift does not favour one side."""
    for index in range(rounds):
        yield index, (backends if index % 2 == 0 else list(reversed(backends)))


def measure(ctx, name: str, main: str, rounds: int, extra: dict, keys: list[str], warmup: int | None = None) -> dict:
    warmup = ctx.warmup if warmup is None else warmup
    samples = {backend: [] for backend in ctx.backends}
    for index, order in interleaved(ctx.backends, warmup + rounds):
        note_load(ctx, name)
        for backend in order:
            props = {"bench.backend": backend, "bench.mongoImage": ctx.image, **extra}
            result = run_java(ctx.classpath, main, props, ctx.xmx, ctx.log_dir)
            if index >= warmup:
                samples[backend].append(result)
        print(f"  {name}: round {index + 1}/{warmup + rounds}", flush=True)
    summary = {}
    for backend, items in samples.items():
        summary[backend] = summarize(items, keys)
        summary[backend]["serverVersion"] = items[0].get("serverVersion")
        for key in ("testsFound", "testsSucceeded", "containers"):
            if key in items[0]:
                summary[backend][key] = items[0][key]
    return summary


def measure_parallel(ctx, forks: int, rounds: int, sample: bool) -> dict:
    """Starts `forks` suite JVMs at once, like Gradle `maxParallelForks` or parallel CI jobs on one host."""
    samples = {backend: [] for backend in ctx.backends}
    for index, order in interleaved(ctx.backends, ctx.warmup + rounds):
        note_load(ctx, f"parallel x{forks}{' resources' if sample else ''}")
        for backend in order:
            props = {"bench.backend": backend, "bench.mongoImage": ctx.image}
            if sample:
                props["bench.sampleResources"] = "true"
            started = time.perf_counter()
            spawned = [spawn_java(ctx.classpath, "SuiteProbe", props, ctx.xmx, ctx.log_dir) for _ in range(forks)]
            results = [reap_java(item) for item in spawned]
            wall = (time.perf_counter() - started) * 1000.0
            combined = {"allForksWallMillis": wall}
            for key in (
                "processPeakRssBytes",
                "processCpuSeconds",
                "mongoContainerMemoryPeakBytes",
                "mongoContainerMemoryCurrentBytes",
                "ryukContainerMemoryBytes",
                "mongoContainerCpuMicros",
            ):
                values = [result.get(key) for result in results]
                if all(value is not None for value in values):
                    combined["sum" + key[0].upper() + key[1:]] = sum(values)
            if index >= ctx.warmup:
                samples[backend].append(combined)
        print(f"  parallel x{forks}{' resources' if sample else ''}: round {index + 1}/{ctx.warmup + rounds}", flush=True)
    keys = sorted({key for items in samples.values() for item in items for key in item})
    return {backend: summarize(items, keys) for backend, items in samples.items()}


def measure_operations(ctx, size: int, forks: int, warmup_ops: int, measured_ops: int) -> dict:
    extra = {
        "bench.collectionSize": size,
        "bench.warmupOps": warmup_ops,
        "bench.measuredOps": measured_ops,
        "bench.sampleResources": "true",
    }
    samples = {backend: [] for backend in ctx.backends}
    for index, order in interleaved(ctx.backends, forks):
        note_load(ctx, f"operations @ {size}")
        for backend in order:
            props = {"bench.backend": backend, "bench.mongoImage": ctx.image, **extra}
            samples[backend].append(run_java(ctx.classpath, "OperationProbe", props, ctx.xmx, ctx.log_dir))
        print(f"  operations @ {size} docs: fork {index + 1}/{forks}", flush=True)
    summary = {}
    for backend, items in samples.items():
        operations = {}
        for key, _ in OPERATIONS:
            operations[key] = {
                # Median across forks of each fork's own percentile.
                "p50Micros": statistics.median(item["operations"][key]["p50Micros"] for item in items),
                "p95Micros": statistics.median(item["operations"][key]["p95Micros"] for item in items),
            }
        summary[backend] = {
            "operations": operations,
            **summarize(items, ["seedMillis", "heapAddedBySeedBytes", "mongoContainerMemoryAddedBySeedBytes"]),
        }
    return summary


# ---------------------------------------------------------------------------------------------------
# report


def med(block: dict | None, key: str):
    if not block or not block.get(key):
        return None
    return block[key]["median"]


def micros(block: dict | None, key: str):
    value = med(block, key)
    return None if value is None else value / 1e6


def fmt_ms(value) -> str:
    if value is None:
        return "–"
    return f"{value / 1000:.2f} s" if value >= 1000 else f"{value:.0f} ms"


def fmt_mb(value) -> str:
    return "–" if value is None else f"{value / (1024 * 1024):.0f} MiB"


def fmt_us(value) -> str:
    if value is None:
        return "–"
    return f"{value / 1000:.2f} ms" if value >= 1000 else f"{value:.0f} µs"


def fmt_s(value) -> str:
    return "–" if value is None else f"{value:.2f} s"


def ratio(slow, fast) -> str:
    if not slow or not fast:
        return "–"
    if slow >= fast:
        return f"{slow / fast:.1f}× less"
    return f"{fast / slow:.1f}× more"


def add(*values):
    return None if any(value is None for value in values) else sum(values)


def render(report: dict) -> str:
    env, cfg = report["environment"], report["config"]
    backends = cfg["backends"]
    both = len(backends) == 2
    j = "jongodb"
    t = "testcontainers"
    lines = [f"# jongodb vs MongoDB Testcontainers — {report['date']}", ""]
    host = env["host"]
    lines += [
        "## Environment",
        "",
        "| | |",
        "| --- | --- |",
        f"| CPU | {host.get('cpu')} ({host.get('logicalCpus')} logical CPUs) |",
        f"| RAM | {host.get('memoryBytes', 0) / 1024 ** 3:.0f} GiB |",
        f"| OS | {host.get('osVersion')} ({host.get('arch')}) |",
        f"| JDK | {host.get('jdk')} |",
        f"| Test JVM flags | `-Xmx{cfg['xmx']}` |",
        f"| jongodb | commit `{env['jongodbCommit']}`"
        + (f" (`{env['jongodbDescribe']}`)" if env.get("jongodbDescribe") else "")
        + (", with uncommitted engine changes" if env.get("jongodbSourceModified") else "")
        + " |",
        f"| Spring Boot / Spring Data MongoDB / driver | {env['versions'].get('springBoot')} / {env['versions'].get('springDataMongodb')} / {env['versions'].get('mongoDriver')} |",
    ]
    docker = env.get("docker")
    if docker:
        where = "Linux VM" if docker["runsInVm"] else "native"
        lines += [
            f"| Testcontainers | {env['versions'].get('testcontainers')} |",
            f"| MongoDB | `{cfg['image']}` (server {report['startup'][t].get('serverVersion')}) |",
            f"| Docker | {docker['serverVersion']}, {where}: {docker['operatingSystem']}, {docker['cpus']} CPUs, {docker['memoryBytes'] / 1024 ** 3:.1f} GiB |",
        ]
    load = report.get("load")
    if load:
        rounds = [value for values in load.get("cpuBusyBeforeRound", {}).values() for value in values]
        if rounds:
            lines.append(
                f"| Host CPU busy before each round, benchmark idle | median {statistics.median(rounds):.0f}%, "
                f"max {max(rounds):.0f}% of all CPUs"
                + (f"; rounds wait while it is above {load['maxBusyPercent']:.0f}%" if load.get("maxBusyPercent") else "")
                + " |"
            )
    lines.append("")

    def table(title: str, header: list[str], rows: list[list[str]], note: str | None = None):
        lines.extend([f"## {title}", ""])
        if note:
            lines.extend([note, ""])
        lines.append("| " + " | ".join(header) + " |")
        lines.append("| " + " | ".join(["---"] + ["---:"] * (len(header) - 1)) + " |")
        for row in rows:
            lines.append("| " + " | ".join(row) + " |")
        lines.append("")

    def columns(metric: str, values: dict, fmt) -> list[str]:
        row = [metric] + [fmt(values.get(backend)) for backend in backends]
        if both:
            row.append(ratio(values.get(t), values.get(j)))
        return row

    header = ["Metric"] + [f"`{backend}`" for backend in backends] + (["jongodb uses"] if both else [])

    startup, sres = report["startup"], report["startupResources"]
    rows = [
        columns("Backend start → first `ping` reply", {b: med(startup[b], "startToFirstPingMillis") for b in backends}, fmt_ms),
        columns("Whole process (JVM start → exit)", {b: med(startup[b], "processWallMillis") for b in backends}, fmt_ms),
        columns("Test JVM CPU time (user + sys)", {b: med(startup[b], "processCpuSeconds") for b in backends}, fmt_s),
        columns("mongod container CPU time", {b: micros(sres[b], "mongoContainerCpuMicros") for b in backends}, fmt_s),
        columns("Test JVM peak RSS", {b: med(startup[b], "processPeakRssBytes") for b in backends}, fmt_mb),
        columns("Heap retained by the started backend", {b: med(sres[b], "heapAddedByStartupBytes") for b in backends}, fmt_mb),
        columns("Classes loaded to start it", {b: med(sres[b], "classesLoadedByStartup") for b in backends}, lambda v: "–" if v is None else f"{v:.0f}"),
        columns("mongod container memory, peak while starting", {b: med(sres[b], "mongoContainerMemoryPeakBytes") for b in backends}, fmt_mb),
        columns("mongod container memory, idle after start", {b: med(sres[b], "mongoContainerMemoryCurrentBytes") for b in backends}, fmt_mb),
        columns("Ryuk sidecar container memory", {b: med(sres[b], "ryukContainerMemoryBytes") for b in backends}, fmt_mb),
    ]
    totals = {
        b: add(med(startup[b], "processPeakRssBytes"), med(sres[b], "mongoContainerMemoryPeakBytes") or 0, med(sres[b], "ryukContainerMemoryBytes") or 0)
        for b in backends
    }
    rows.append(columns("**Total peak memory to get an empty database (JVM + containers)**", totals, fmt_mb))
    table(
        "Bringing the backend up",
        header,
        rows,
        f"Fresh JVM per sample, {cfg['startupSamples']} timing samples and {cfg['resourceSamples']} resource samples per backend (medians), image already pulled. "
        "Container memory is what the cgroup is charged, page cache included.",
    )

    suite, ures = report["suite"], report["suiteResources"]
    tests = suite[backends[0]].get("testsFound")
    classes = (suite[backends[0]].get("containers") or 2) - 2
    rows = [
        columns("Whole process (JVM start → exit)", {b: med(suite[b], "processWallMillis") for b in backends}, fmt_ms),
        columns("Test JVM CPU time (user + sys)", {b: med(suite[b], "processCpuSeconds") for b in backends}, fmt_s),
        columns("mongod container CPU time", {b: micros(ures[b], "mongoContainerCpuMicros") for b in backends}, fmt_s),
        columns("Test JVM peak RSS", {b: med(suite[b], "processPeakRssBytes") for b in backends}, fmt_mb),
        columns("Test JVM heap peak", {b: med(ures[b], "heapPeakBytes") for b in backends}, fmt_mb),
        columns("Test JVM heap after final GC", {b: med(ures[b], "heapUsedAfterGcBytes") for b in backends}, fmt_mb),
        columns("mongod container memory peak", {b: med(ures[b], "mongoContainerMemoryPeakBytes") for b in backends}, fmt_mb),
        columns("Ryuk sidecar container memory", {b: med(ures[b], "ryukContainerMemoryBytes") for b in backends}, fmt_mb),
    ]
    totals = {
        b: add(med(suite[b], "processPeakRssBytes"), med(ures[b], "mongoContainerMemoryPeakBytes") or 0, med(ures[b], "ryukContainerMemoryBytes") or 0)
        for b in backends
    }
    rows.append(columns("**Total peak memory (JVM + containers)**", totals, fmt_mb))
    table(
        f"Running the suite ({tests} tests in {classes} classes, one Spring context)",
        header,
        rows,
        f"{cfg['suiteRuns']} timing runs and {cfg['resourceSamples']} resource runs per backend (medians), after {cfg['warmup']} discarded warm-up run.",
    )

    if report.get("parallel"):
        par, pres, forks = report["parallel"], report["parallelResources"], cfg["parallelForks"]
        rows = [
            columns(f"All {forks} JVMs finished", {b: med(par[b], "allForksWallMillis") for b in backends}, fmt_ms),
            columns("Test JVM CPU time, summed", {b: med(par[b], "sumProcessCpuSeconds") for b in backends}, fmt_s),
            columns("mongod container CPU time, summed", {b: micros(pres[b], "sumMongoContainerCpuMicros") for b in backends}, fmt_s),
            columns("Test JVM peak RSS, summed", {b: med(par[b], "sumProcessPeakRssBytes") for b in backends}, fmt_mb),
            columns("mongod container memory peak, summed", {b: med(pres[b], "sumMongoContainerMemoryPeakBytes") for b in backends}, fmt_mb),
            columns("Ryuk sidecar memory, summed", {b: med(pres[b], "sumRyukContainerMemoryBytes") for b in backends}, fmt_mb),
        ]
        totals = {
            b: add(med(par[b], "sumProcessPeakRssBytes"), med(pres[b], "sumMongoContainerMemoryPeakBytes") or 0, med(pres[b], "sumRyukContainerMemoryBytes") or 0)
            for b in backends
        }
        rows.append(columns("**Total peak memory (JVMs + containers)**", totals, fmt_mb))
        containers = {j: "0", t: str(forks * 2)}
        rows.append(["Containers started"] + [containers[b] for b in backends] + ([""] if both else []))
        table(
            f"{forks} test JVMs at once",
            header,
            rows,
            f"The same suite in {forks} concurrent JVMs, as with Gradle `maxParallelForks = {forks}`. Each Testcontainers JVM starts its own mongod and Ryuk.",
        )

    for size, block in report["operations"].items():
        rows = []
        for key, label in OPERATIONS:
            row = [label]
            for backend in backends:
                op = block[backend]["operations"][key]
                row.append(f"{fmt_us(op['p50Micros'])} / {fmt_us(op['p95Micros'])}")
            if both:
                jv, tv = block[j]["operations"][key]["p50Micros"], block[t]["operations"][key]["p50Micros"]
                row.append(f"{tv / jv:.1f}× faster" if tv >= jv else f"{jv / tv:.1f}× slower")
            rows.append(row)
        op_header = ["Operation (p50 / p95)"] + [f"`{backend}`" for backend in backends] + (["jongodb is"] if both else [])
        table(
            f"Single-operation latency, {int(size):,} documents in the collection",
            op_header,
            rows,
            f"Sync driver, one thread, {cfg['warmupOps']} warm-up + {cfg['measuredOps']} measured calls per operation, {cfg['operationForks']} JVM forks (median of per-fork percentiles).",
        )

    rows = []
    for size, block in report["operations"].items():
        row = [f"{int(size):,} documents"]
        for backend in backends:
            heap = med(block[backend], "heapAddedBySeedBytes")
            container = med(block[backend], "mongoContainerMemoryAddedBySeedBytes")
            where = f"{fmt_mb(heap)} JVM heap" if backend == j else f"{fmt_mb(container)} container"
            row.append(f"{where}, loaded in {fmt_ms(med(block[backend], 'seedMillis'))}")
        rows.append(row)
    lines += ["## Where the data lives", "", "Memory added by loading the collection, and how long the load took.", ""]
    lines.append("| Collection | " + " | ".join(f"`{backend}`" for backend in backends) + " |")
    lines.append("| --- | " + " | ".join("---" for _ in backends) + " |")
    for row in rows:
        lines.append("| " + " | ".join(row) + " |")
    lines.append("")

    disk = report["disk"]
    lines += ["## What has to be on the machine", "", "| | Size |", "| --- | ---: |"]
    lines.append(f"| jongodb jar + its only runtime dependency (`org.mongodb:bson`) | {disk['jongodbJarBytes'] / 1024:.0f} KiB + {disk['bsonJarBytes'] / 1024:.0f} KiB |")
    if disk.get("mongoImageBytes"):
        on_disk = f", {disk['mongoImageDiskUsage']} unpacked" if disk.get("mongoImageDiskUsage") else ""
        lines.append(f"| `{cfg['image']}` image | {fmt_mb(disk['mongoImageBytes'])}{on_disk} |")
    if disk.get("ryukImageBytes"):
        lines.append(f"| `{disk['ryukImage']}` image | {fmt_mb(disk['ryukImageBytes'])} |")
    if disk.get("testcontainersJarsBytes"):
        lines.append(f"| Testcontainers client jars on the test classpath ({disk['testcontainersJarsCount']} jars) | {fmt_mb(disk['testcontainersJarsBytes'])} |")
    if report.get("imagePullSeconds") is not None:
        lines.append(f"| Time to `docker pull {cfg['image']}` on this machine (image was not cached) | {report['imagePullSeconds']:.1f} s |")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------------------------------


class Context:
    pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backends", default="jongodb,testcontainers")
    parser.add_argument("--mongo-image", default="mongo:7.0")
    parser.add_argument("--xmx", default="512m", help="max heap of every test JVM (Gradle's test worker default is 512m)")
    parser.add_argument("--startup-samples", type=int, default=15)
    parser.add_argument("--suite-runs", type=int, default=11)
    parser.add_argument("--resource-samples", type=int, default=5)
    parser.add_argument("--parallel-forks", type=int, default=4)
    parser.add_argument("--parallel-runs", type=int, default=5)
    parser.add_argument("--operation-forks", type=int, default=5)
    parser.add_argument("--collection-sizes", default="100,1000,20000")
    parser.add_argument("--warmup-ops", type=int, default=300)
    parser.add_argument("--measured-ops", type=int, default=1000)
    parser.add_argument("--max-busy", type=float, help="wait before a round while the host CPU is busier than this percentage")
    parser.add_argument("--warmup", type=int, default=1, help="discarded rounds before each phase")
    parser.add_argument("--quick", action="store_true", help="tiny sample counts, for a smoke test")
    parser.add_argument("--gradle", default=os.environ.get("GRADLE", "gradle"))
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--out", default=str(HERE / "results" / "latest"))
    parser.add_argument("--render", metavar="JSON", help="only re-render the Markdown report of a recorded run")
    args = parser.parse_args()
    if args.render:
        source = Path(args.render)
        source.with_suffix(".md").write_text(render(json.loads(source.read_text())) + "\n")
        print(f"wrote {source.with_suffix('.md')}")
        return 0
    if args.quick:
        args.startup_samples = args.suite_runs = args.parallel_runs = args.operation_forks = 2
        args.resource_samples = 1
        args.warmup_ops, args.measured_ops, args.collection_sizes = 100, 200, "100,1000"

    ctx = Context()
    ctx.load = {}
    ctx.load_waits = []
    ctx.max_busy = args.max_busy
    ctx.backends = [name.strip() for name in args.backends.split(",") if name.strip()]
    ctx.image, ctx.xmx, ctx.warmup = args.mongo_image, args.xmx, args.warmup
    ctx.log_dir = HERE / "build" / "bench" / "logs"

    if not args.skip_build:
        print("building...", flush=True)
        subprocess.run([args.gradle, "-q", "benchClasspath"], check=True, cwd=HERE)
    shutil.rmtree(ctx.log_dir, ignore_errors=True)
    ctx.log_dir.mkdir(parents=True, exist_ok=True)
    ctx.classpath = (HERE / "build" / "bench" / "classpath.txt").read_text()
    versions = dict(
        line.split("=", 1) for line in (HERE / "build" / "bench" / "versions.properties").read_text().splitlines() if "=" in line
    )

    report: dict = {
        "date": datetime.date.today().isoformat(),
        "config": {
            "backends": ctx.backends,
            "image": ctx.image,
            "xmx": ctx.xmx,
            "warmup": ctx.warmup,
            "startupSamples": args.startup_samples,
            "suiteRuns": args.suite_runs,
            "resourceSamples": args.resource_samples,
            "parallelForks": args.parallel_forks,
            "parallelRuns": args.parallel_runs,
            "operationForks": args.operation_forks,
            "warmupOps": args.warmup_ops,
            "measuredOps": args.measured_ops,
        },
        "environment": {
            "host": host_environment(),
            "versions": versions,
            "jongodbCommit": try_sh(["git", "-C", str(REPO), "rev-parse", "--short", "HEAD"]),
            "jongodbDescribe": try_sh(["git", "-C", str(REPO), "describe", "--tags", "--always"]),
            "jongodbSourceModified": bool(
                try_sh(["git", "-C", str(REPO), "status", "--porcelain", "--", "src", "build.gradle.kts", "settings.gradle.kts"])
            ),
        },
    }

    jars = [Path(entry) for entry in ctx.classpath.split(os.pathsep) if entry.endswith(".jar")]
    tc_jars = [
        jar
        for jar in jars
        if any(part in str(jar) for part in ("org.testcontainers", "com.github.docker-java", "net.java.dev.jna", "org.rnorth", "commons-compress"))
    ]
    report["disk"] = {
        "jongodbJarBytes": next(jar.stat().st_size for jar in jars if jar.name.startswith("jongodb-")),
        "bsonJarBytes": next(jar.stat().st_size for jar in jars if jar.name.startswith("bson-") and "record-codec" not in jar.name),
        "testcontainersJarsBytes": sum(jar.stat().st_size for jar in tc_jars),
        "testcontainersJarsCount": len(tc_jars),
    }

    if "testcontainers" in ctx.backends:
        configure_docker_host()
        docker = docker_environment(ctx.image)
        if docker is None:
            print("Docker is not reachable; rerun with --backends jongodb", file=sys.stderr)
            return 2
        report["environment"]["docker"] = docker
        report["imagePullSeconds"] = ensure_image(ctx.image)

    timing = ["processWallMillis", "processCpuSeconds", "processPeakRssBytes"]
    external = ["mongoContainerMemoryCurrentBytes", "mongoContainerMemoryPeakBytes", "mongoContainerCpuMicros", "ryukContainerMemoryBytes"]
    sample = {"bench.sampleResources": "true"}

    print("startup", flush=True)
    report["startup"] = measure(ctx, "startup", "StartupProbe", args.startup_samples, {}, timing + ["backendStartMillis", "startToFirstPingMillis", "jvmStartToFirstPingMillis"])
    report["startupResources"] = measure(
        ctx, "startup resources", "StartupProbe", args.resource_samples, sample,
        timing + external + ["heapAddedByStartupBytes", "classesLoadedByStartup", "threadsAddedByStartup"], warmup=0,
    )
    print("suite", flush=True)
    report["suite"] = measure(ctx, "suite", "SuiteProbe", args.suite_runs, {}, timing + ["suiteExecutionMillis", "jvmStartToSuiteEndMillis", "heapPeakBytes"])
    report["suiteResources"] = measure(
        ctx, "suite resources", "SuiteProbe", args.resource_samples, sample,
        timing + external + ["heapPeakBytes", "heapUsedAfterGcBytes", "loadedClasses"], warmup=0,
    )
    if args.parallel_forks > 1:
        print("parallel", flush=True)
        report["parallel"] = measure_parallel(ctx, args.parallel_forks, args.parallel_runs, sample=False)
        report["parallelResources"] = measure_parallel(ctx, args.parallel_forks, max(1, args.resource_samples // 2 + 1), sample=True)
    print("operations", flush=True)
    report["operations"] = {}
    for size in [int(value) for value in args.collection_sizes.split(",")]:
        report["operations"][str(size)] = measure_operations(ctx, size, args.operation_forks, args.warmup_ops, args.measured_ops)

    if "testcontainers" in ctx.backends:
        report["disk"]["mongoImageBytes"] = image_size(ctx.image)
        try:
            usage = try_sh(["docker", "system", "df", "-v", "--format", "{{json .Images}}"])
            for entry in json.loads(usage) if usage else []:
                if f"{entry.get('Repository')}:{entry.get('Tag')}" == ctx.image:
                    report["disk"]["mongoImageDiskUsage"] = entry.get("Size")
        except (ValueError, AttributeError):
            pass
        ryuk = try_sh(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}", "testcontainers/ryuk"])
        if ryuk:
            report["disk"]["ryukImage"] = ryuk.splitlines()[0]
            report["disk"]["ryukImageBytes"] = image_size(report["disk"]["ryukImage"])

    report["load"] = {
        "cpuBusyBeforeRound": ctx.load,
        "maxBusyPercent": ctx.max_busy,
        "waitsForLoad": ctx.load_waits,
        "summary": {phase: stats(values) for phase, values in ctx.load.items()},
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.with_suffix(".json").write_text(json.dumps(report, indent=2) + "\n")
    markdown = render(report)
    out.with_suffix(".md").write_text(markdown + "\n")
    print()
    print(markdown)
    print(f"\nwrote {out.with_suffix('.json')} and {out.with_suffix('.md')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
