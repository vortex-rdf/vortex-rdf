"""Tests for the Java suite's driver, `java/bench/run.py`.

Run from python/ (whose environment has pytest):
    cd python && uv run --no-sync pytest ../java/bench/test_run.py -q
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

BENCH_DIR = Path(__file__).resolve().parent
FIXTURE = BENCH_DIR / "harness" / "src" / "test" / "resources" / "fixture"

# Loaded by path: python/bench/run.py, which the driver's imports put on
# sys.path, has the same module name. Registered before it runs, because a
# dataclass resolves its annotations through sys.modules.
_spec = importlib.util.spec_from_file_location("java_bench_run", BENCH_DIR / "run.py")
run = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = run
_spec.loader.exec_module(run)


def test_worker_inputs_are_keyed_by_dataset(tmp_path):
    from suite import prepare_dataset

    ds = prepare_dataset(tmp_path, 64, 8)

    inputs = run.write_worker_inputs(tmp_path, ds)

    assert inputs.probes == tmp_path / f"probes_{ds.key}.tsv"
    # One line per probe: the triple patterns, the graph ones and the full scan.
    probes = [line.split("\t") for line in inputs.probes.read_text(encoding="utf-8").splitlines()]
    assert [(p[0], p[-1]) for p in probes] == [
        ("S", "triples"), ("P", "triples"), ("O", "triples"), ("SP", "triples"), ("PO", "triples"),
        ("SPO", "triples"), ("G", "quads"), ("SPOG", "quads"), ("full", "full"),
    ]


def test_fixture_reproduces_the_committed_files(tmp_path):
    run.write_fixture(tmp_path)

    for name in ("quads.nq", "triples.nt", "probes.tsv"):
        assert (tmp_path / name).read_bytes() == (FIXTURE / name).read_bytes(), name


# ─── Running the workers ────────────────────────────────────────────────────


def stub(out, payload):
    """A command standing in for a JVM worker: it writes `payload` to `out`."""
    script = "import json, sys; json.dump(json.loads(sys.argv[2]), open(sys.argv[1], 'w'))"
    return [sys.executable, "-c", script, str(out), json.dumps(payload)]


def result(**overrides):
    """A worker result with every key the Java worker writes."""
    base = {
        "slug": "x", "label": "X", "role": "query", "rows": [{"id": "ingest::x"}], "counts": {"S": 1},
        "iters": {"query": 10, "queryWarmup": 5, "heavy": 3, "fullScan": 3}, "artifact": None, "failures": [],
        "supportsQuads": True, "jdk": "25.0.4.1 (Ubuntu)",
    }
    return {**base, **overrides}


@pytest.fixture
def driver(tmp_path, monkeypatch):
    """The driver with its data directory and crash list private to one test."""
    monkeypatch.setattr(run, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(run, "CRASHES", [])
    return run


def test_peak_rss_includes_reaped_grandchildren():
    # The grandchild touches every page of 300 MB; its parent only waits for it.
    grandchild = "b = bytearray(300 << 20); b[::4096] = b'x' * len(b[::4096])"
    child = f"import subprocess, sys; subprocess.run([sys.executable, '-c', {grandchild!r}], check=True)"

    code, mb = run.run_measured([sys.executable, "-c", child])

    assert code == 0
    assert mb >= 300


def test_allocated_bytes_counts_blocks_not_apparent_size(tmp_path):
    sparse = tmp_path / "sparse"
    with open(sparse, "wb") as f:
        f.truncate(100 << 20)
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "dense").write_bytes(os.urandom(1 << 20))

    assert run.allocated_bytes(sparse) < 1 << 20
    assert run.allocated_bytes(tree) >= 1 << 20


def test_a_crashed_worker_is_reported_and_the_run_continues(driver, monkeypatch):
    def command(slug, role, out, files):
        if slug == "a":
            return [sys.executable, "-c", "import sys; sys.exit(3)"]
        return stub(out, result(slug="b", label="B", role=role, rows=[{"id": f"{role}::b"}]))

    monkeypatch.setattr(driver, "worker_command", command)

    from suite import run_roles

    outcome = run_roles(["a", "b"], driver.run_java_worker)

    assert [(c["slug"], c["role"], c["error"]) for c in driver.CRASHES] == [("a", "query", "worker exited with 3")]
    assert all(c["label"] == "a" and c["phase"] == "worker" and c["keys"] == [] for c in driver.CRASHES)
    assert [r["id"] for r in outcome.rows] == ["query::b"]


def test_artifact_size_comes_from_the_store_location(driver, tmp_path, monkeypatch):
    store = tmp_path / "store"
    store.mkdir()
    (store / "data").write_bytes(os.urandom(1 << 20))
    monkeypatch.setattr(driver, "worker_command", lambda slug, role, out, files: stub(out, result(artifact=str(store))))

    res = driver.run_java_worker("x", "query")

    assert res["artifact_bytes"] >= 1 << 20
    assert isinstance(res["peak_rss_mb"], int) and res["peak_rss_mb"] > 0


MEMORY = {"slug": "x", "label": "X", "role": "memory", "obtained": "mapped", "counts": {"S": 1},
          "storeBytes": 17_196_646, "peakAnonBytes": 42_152_755, "peakFileBytes": 0, "jdk": "25.0.4.1 (Ubuntu)"}


def test_a_memory_run_returns_the_workers_own_readings(driver, monkeypatch):
    monkeypatch.setattr(driver, "worker_command", lambda slug, role, out, files: stub(out, MEMORY))

    assert driver.run_java_worker("x", "memory") == MEMORY  # no wait4 peak, size or failures added


def test_memory_runs_join_the_suite_as_one_entry_per_adapter(driver, monkeypatch):
    monkeypatch.setattr(driver, "worker_command", lambda slug, role, out, files:
                        stub(out, MEMORY if role == "memory" else result(role=role)))

    from suite import run_roles

    outcome = run_roles(["x"], driver.run_java_worker, memory_runs=2)

    assert set(outcome.memory[0]) == {"slug", "label", "role", "peakRssMb"}  # no retained figure
    assert outcome.memory[-1] == {"slug": "x", "label": "X", "role": "memory", "obtained": "mapped",
                                  "runs": [{"storeMb": 16.4, "peakAnonMb": 40.2, "peakFileMb": 0.0}] * 2}


def test_worker_failures_carry_their_slug_label_and_role(driver, monkeypatch):
    failure = {"phase": "O", "keys": ["x::O", "x::O::count"], "error": "boom"}
    monkeypatch.setattr(driver, "worker_command", lambda slug, role, out, files: stub(out, result(failures=[failure])))

    res = driver.run_java_worker("x", "query")

    assert res["failures"] == [{**failure, "slug": "x", "label": "X", "role": "query"}]
    assert res["artifact_bytes"] is None


def test_a_worker_runs_on_its_own_library_classpath(driver, tmp_path):
    files = driver.RunFiles(tmp_path / "q.nq", tmp_path / "t.nt", driver.WorkerInputs(tmp_path / "p.tsv"))

    cmd = driver.worker_command("jena_tdb2", "query", tmp_path / "out.json", files)

    assert cmd[cmd.index("-cp") + 1] == driver.classpath("jena")
    # The Store figure reads the JVM's own native allocations from its tracking.
    assert "-XX:NativeMemoryTracking=summary" in cmd
    # Every flag the worker reads, after its class name.
    assert cmd[cmd.index(driver.WORKER) + 1:] == [
        "--slug", "jena_tdb2", "--role", "query",
        "--quads", str(tmp_path / "q.nq"), "--triples", str(tmp_path / "t.nt"),
        "--probes", str(tmp_path / "p.tsv"),
        "--workdir", str(tmp_path / "data" / "work" / "jena_tdb2"),
        "--out", str(tmp_path / "out.json"),
    ]
    baseline = driver.worker_command("", "baseline", tmp_path / "b.json", None)
    assert baseline[baseline.index("-cp") + 1].endswith("harness/target/harness.jar")
