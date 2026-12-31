"""Shared harness for the experiment scripts.

Each run: reset the stack with a given configuration (env overrides on top of
.env), publish chunks, wait until every pipeline stage has drained, and collect
measurements. Everything runs against the Docker Compose stack from the host:
Kafka on localhost:9094, Neo4j on localhost:7687, mock LLM on localhost:8000.

Configuration is passed as environment variables to `docker compose`, which
take precedence over .env (e.g. {"EXTRACTOR_REPLICAS": "4", "MOCK_LATENCY_MS": "500"}).
"""
from __future__ import annotations

import csv
import json
import os
import platform
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Optional

import requests
from confluent_kafka import Consumer, TopicPartition
from neo4j import GraphDatabase

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results"

KAFKA = "localhost:9094"
NEO4J_URI = "bolt://localhost:7687"
MOCK = "http://localhost:8000"

# consumer group -> topic it reads
STAGES = {"extractors": "chunks", "validators": "candidate-facts", "writers": "facts"}
TOPICS = ["chunks", "candidate-facts", "facts", "dlq"]


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def dotenv_value(key: str, default: str = "") -> str:
    """Value from the environment or .env (same precedence as docker compose)."""
    if key in os.environ:
        return os.environ[key]
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if line.strip().startswith(f"{key}="):
                return line.split("=", 1)[1].split(" #")[0].strip()
    return default


class Stack:
    def __init__(self, env: Optional[dict] = None):
        self.env = {k: str(v) for k, v in (env or {}).items()}
        self.neo4j_password = dotenv_value("NEO4J_PASSWORD", "pdi-password")
        self._driver = None

    # ------------------------------------------------------------ compose
    def compose(self, *args: str, capture: bool = False, check: bool = True) -> str:
        res = subprocess.run(["docker", "compose", *args], cwd=ROOT, env={**os.environ, **self.env},
                             text=True, capture_output=capture)
        if check and res.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{res.stderr if capture else ''}")
        return res.stdout if capture else ""

    def reset(self, build: bool = False) -> None:
        """Delete all data (topics, graph, stored outputs) and start with this configuration."""
        log(f"reset stack {self.env or ''}")
        self.close()
        self.compose("--profile", "tools", "down", "-v", "--remove-orphans", capture=True)  # kafka-ui too, else it keeps a dead network
        self.compose("up", "-d", "--wait", *(["--build"] if build else []), capture=True)
        self.wait_ready()

    def apply(self, *services: str) -> None:
        """Recreate services whose configuration changed (keeps data)."""
        self.compose("up", "-d", "--wait", *services, capture=True)

    def wait_ready(self, timeout: float = 120) -> None:
        t0 = time.time()
        while time.time() - t0 < timeout:
            try:
                requests.get(f"{MOCK}/health", timeout=2).raise_for_status()
                self.cypher("RETURN 1")
                # the writer applies the schema at start; wait for its consumer to exist
                return
            except Exception:
                time.sleep(1)
        raise TimeoutError("stack not ready")

    def ingest(self, *args: str) -> float:
        """Publish chunks (chunker job); returns the publishing time in seconds."""
        t0 = time.time()
        self.compose("run", "--rm", "chunker", *(args or ("--recorded",)), capture=True)
        return time.time() - t0

    def restarts(self, service: str) -> int:
        ids = self.compose("ps", "-aq", service, capture=True).split()
        if not ids:
            return 0
        out = subprocess.run(["docker", "inspect", "-f", "{{.RestartCount}}", *ids],
                             capture_output=True, text=True).stdout.split()
        return sum(int(x) for x in out)

    # ------------------------------------------------------------ mock LLM
    def mock_config(self, **kw) -> dict:
        return requests.put(f"{MOCK}/config", json=kw, timeout=5).json()

    def mock_stats(self) -> dict:
        return requests.get(f"{MOCK}/stats", timeout=5).json()

    # ------------------------------------------------------------ Kafka
    def _consumer(self, group: str) -> Consumer:
        return Consumer({"bootstrap.servers": KAFKA, "group.id": group, "enable.auto.commit": False})

    def end_offsets(self) -> dict[str, int]:
        """Messages per topic (sum of high watermarks)."""
        c = self._consumer("experiments-probe")
        try:
            out = {}
            md = c.list_topics(timeout=10)
            for t in TOPICS:
                parts = md.topics[t].partitions if t in md.topics else {}
                out[t] = sum(c.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1] for p in parts)
            return out
        finally:
            c.close()

    def lag(self) -> dict[str, int]:
        """Unprocessed messages per stage (high watermark - committed offset)."""
        out = {}
        for group, topic in STAGES.items():
            c = self._consumer(group)
            try:
                parts = c.list_topics(topic, timeout=10).topics[topic].partitions
                tps = [TopicPartition(topic, p) for p in parts]
                committed = c.committed(tps, timeout=10)
                total = 0
                for tp in committed:
                    low, high = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
                    total += high - (tp.offset if tp.offset >= 0 else low)
                out[group] = total
            finally:
                c.close()
        return out

    def wait_drained(self, timeout: float = 3600, interval: float = 1.0,
                     on_sample: Optional[Callable[[float, dict, dict], None]] = None,
                     t0: Optional[float] = None) -> float:
        """Poll until every stage has processed everything and nothing new arrives.
        Returns the time from t0 until the last stage drained."""
        t0 = t0 or time.time()
        last_ends, stable = None, 0
        while time.time() - t0 < timeout:
            lag, ends = self.lag(), self.end_offsets()
            if on_sample:
                on_sample(time.time() - t0, lag, ends)
            if sum(lag.values()) == 0 and ends == last_ends:
                stable += 1
                if stable >= 2:
                    return time.time() - t0 - stable * interval
            else:
                stable = 0
            last_ends = ends
            time.sleep(interval)
        raise TimeoutError(f"pipeline not drained after {timeout}s: {self.lag()}")

    def read_topic(self, topic: str) -> list[dict]:
        """All messages of a topic (JSON values), read by a throw-away consumer."""
        expected = self.end_offsets().get(topic, 0)
        c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"experiments-read-{time.time()}",
                      "auto.offset.reset": "earliest", "enable.auto.commit": False})
        c.subscribe([topic])
        out, idle = [], 0
        try:
            while len(out) < expected and idle < 10:
                msg = c.poll(1.0)
                if msg is None:
                    idle += 1
                    continue
                if not msg.error():
                    out.append(json.loads(msg.value()))
                    idle = 0
        finally:
            c.close()
        return out

    def dlq(self) -> list[dict]:
        return self.read_topic("dlq")

    # ------------------------------------------------------------ Neo4j
    @property
    def driver(self):
        if self._driver is None:
            self._driver = GraphDatabase.driver(NEO4J_URI, auth=("neo4j", self.neo4j_password))
        return self._driver

    def cypher(self, query: str, **params) -> list[dict]:
        with self.driver.session() as s:
            return [r.data() for r in s.run(query, **params)]

    def cypher_file(self, path: Path) -> list[dict]:
        """Run a file of ';'-separated statements; returns all rows."""
        rows = []
        code = "\n".join(l for l in path.read_text().splitlines() if not l.strip().startswith("//"))
        for stmt in code.split(";"):
            if stmt.strip():
                rows += self.cypher(stmt.strip())
        return rows

    def graph_counts(self) -> dict:
        q = """
        CALL () { MATCH (e:Entity) RETURN count(e) AS entities }
        CALL () { MATCH (f:Fact) RETURN count(f) AS facts }
        CALL () { MATCH ()-[a:ASSERTS]->() RETURN count(a) AS assertions }
        CALL () { MATCH (:Entity)-[r]->(:Entity) RETURN count(r) AS direct_edges }
        CALL () { MATCH (r:Report) RETURN count(r) AS report_nodes }
        RETURN entities, facts, assertions, direct_edges, report_nodes"""
        return self.cypher(q)[0]

    def duplicate_checks(self) -> dict:
        return {r["check"]: r["extra"] for r in self.cypher_file(ROOT / "queries/duplicates.cypher")}

    def consistency_checks(self) -> dict:
        return {r["check"]: r["n"] for r in self.cypher_file(ROOT / "queries/consistency.cypher")
                if "n" in r and r["check"] != "assertions_by_validator_version"}

    def fact_ids(self) -> set[str]:
        return {r["id"] for r in self.cypher("MATCH (f:Fact) RETURN f.fact_id AS id")}

    def close(self) -> None:
        if self._driver is not None:
            self._driver.close()
            self._driver = None


# ------------------------------------------------------------ results
def out_dir(experiment: str) -> Path:
    d = RESULTS / experiment
    d.mkdir(parents=True, exist_ok=True)
    return d


def write_csv(path: Path, rows: Iterable[dict]) -> None:
    rows = list(rows)
    if not rows:
        return
    fields = list(dict.fromkeys(k for r in rows for k in r))
    new = not path.exists()
    if not new:   # keep the header of an existing file, append the rows
        with path.open() as f:
            header = next(csv.reader(f), fields)
        fields = header + [k for k in fields if k not in header]
    with path.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)


def write_meta(experiment: str, **extra) -> None:
    """Hardware and configuration of the run, stored next to the results."""
    def sh(*cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT).stdout.strip()
        except OSError:
            return ""
    meta = {
        "experiment": experiment,
        "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": {"platform": platform.platform(), "machine": platform.machine(),
                 "cpu": sh("sysctl", "-n", "machdep.cpu.brand_string") or platform.processor(),
                 "memory_bytes": sh("sysctl", "-n", "hw.memsize")},
        "docker": {"version": sh("docker", "version", "-f", "{{.Server.Version}}"),
                   "cpus": sh("docker", "info", "-f", "{{.NCPU}}"),
                   "memory_bytes": sh("docker", "info", "-f", "{{.MemTotal}}")},
        "git_commit": sh("git", "rev-parse", "--short", "HEAD"),
        "llm_model": dotenv_value("LLM_MODEL", "gemini-3.5-flash-lite"),
        **extra,
    }
    (out_dir(experiment) / "meta.json").write_text(json.dumps(meta, indent=2))
