#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import time
import json
import math
import argparse
import subprocess
import statistics
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional, Dict, Any, List, Tuple
from neo4j import GraphDatabase

# =========================
# CẤU HÌNH MẶC ĐỊNH
# =========================
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))

# Có thể override bằng biến môi trường hoặc --args
DEFAULT_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
DEFAULT_USER = os.getenv("NEO4J_USER", "neo4j")
DEFAULT_PASS = os.getenv("NEO4J_PASS", "password")

DEFAULT_DB = os.getenv("NEO4J_DB", "neo4j")
DEFAULT_NODE_LABEL = os.getenv("NEO4J_NODE_LABEL", "Product")
DEFAULT_ID_FIELD = os.getenv("NEO4J_ID_FIELD", "productId")
DEFAULT_REL_TYPE = os.getenv("NEO4J_REL_TYPE", "BOUGHT_TOGETHER")

DEFAULT_NUM_RUNS = int(os.getenv("NUM_RUNS", "5"))
DEFAULT_WARMUP = int(os.getenv("WARMUP_RUNS", "1"))
DEFAULT_CONCURRENCY = int(os.getenv("CONCURRENCY", "1"))  # 1 = tuần tự
DEFAULT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT_SEC", "60"))

# Nếu cung cấp CONTAINER_NAME thì script sẽ cố đọc docker stats; nếu không -> bỏ qua
DEFAULT_CONTAINER_NAME = os.getenv("CONTAINER_NAME", "")

# =========================
# TIỆN ÍCH
# =========================

def now_ms() -> int:
    return int(time.perf_counter() * 1000)

def percentiles(values: List[float], ps=(50, 90, 95, 99)) -> Dict[str, float]:
    if not values:
        return {f"p{p}": 0.0 for p in ps}
    vals = sorted(values)
    out = {}
    for p in ps:
        k = (len(vals)-1) * (p/100.0)
        f = math.floor(k)
        c = math.ceil(k)
        if f == c:
            out[f"p{p}"] = vals[int(k)]
        else:
            d0 = vals[f] * (c-k)
            d1 = vals[c] * (k-f)
            out[f"p{p}"] = d0 + d1
    return out

def run_command(command: List[str]) -> Tuple[bool, str]:
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding='utf-8')
        return True, result.stdout
    except subprocess.CalledProcessError as e:
        return False, str(e)

def docker_stats_snapshot(container_name: str) -> Optional[Dict[str, Any]]:
    if not container_name:
        return None
    ok, out = run_command(['docker', 'stats', '--no-stream', '--format', '{{json .}}', container_name])
    if not ok or not out.strip():
        return None
    try:
        s = json.loads(out.strip())
        mem_field = s.get('MemUsage', 'N/A')
        mem_used = None
        if isinstance(mem_field, str) and '/' in mem_field:
            used = mem_field.split('/')[0].strip()
            if used.endswith('MiB'):
                mem_used = float(used.replace('MiB', '').strip()) * 1.048576
            elif used.endswith('GiB'):
                mem_used = float(used.replace('GiB', '').strip()) * 1024
        cpu = s.get('CPUPerc', '0').replace('%', '').strip()
        return {
            "cpu_percent": float(cpu) if cpu else 0.0,
            "mem_usage_mb": float(mem_used) if mem_used is not None else None
        }
    except Exception:
        return None

def wait_for_neo4j(uri: str, user: str, password: str, timeout: int = 60) -> float:
    start = time.perf_counter()
    while time.perf_counter() - start < timeout:
        try:
            with GraphDatabase.driver(uri, auth=(user, password)) as driver:
                driver.verify_connectivity()
                return time.perf_counter() - start
        except Exception:
            time.sleep(1)
    raise TimeoutError("Không thể kết nối Neo4j trong thời gian chờ")

def check_gds_version(session) -> Optional[str]:
    # tương thích các schema trả về khác nhau
    q1 = "CALL gds.version() YIELD version RETURN version"
    q2 = "CALL gds.version() YIELD gdsVersion RETURN gdsVersion AS version"
    for q in (q1, q2):
        try:
            rec = session.run(q).single()
            if rec and rec.get("version"):
                return rec["version"]
        except Exception:
            pass
    return None

def ensure_index(session, node_label: str, id_field: str):
    session.run(f"CREATE INDEX IF NOT EXISTS FOR (n:{node_label}) ON (n.{id_field})")

def pick_random_id(session, node_label: str, id_field: str) -> Optional[Any]:
    rec = session.run(f"""
        MATCH (n:{node_label})
        WITH n, rand() AS r
        RETURN n.{id_field} AS id
        ORDER BY r LIMIT 1
    """).single()
    return rec["id"] if rec else None

def with_stats(container_name: str, fn, *args, **kwargs):
    """
    Execute fn while sampling docker stats periodically, then return:
    (result, duration_seconds, before_snapshot, after_snapshot)

    To maintain backward compatibility, average CPU% and memory usage across
    samples are injected into the 'after_snapshot' dict under keys:
      - 'avg_cpu_percent'
      - 'avg_mem_usage_mb'
      - 'samples_count'
    """
    before = docker_stats_snapshot(container_name)

    samples: List[Dict[str, Any]] = []
    stop = threading.Event()

    def sampler():
        # sample at ~5 Hz while the function is running
        while not stop.is_set():
            s = docker_stats_snapshot(container_name)
            if s:
                samples.append(s)
            time.sleep(0.2)

    t = None
    if container_name:
        t = threading.Thread(target=sampler, daemon=True)
        t.start()

    t0 = time.perf_counter()
    res = fn(*args, **kwargs)
    dt = time.perf_counter() - t0

    if t is not None:
        stop.set()
        t.join(timeout=2.0)

    after = docker_stats_snapshot(container_name)

    # compute averages from samples
    def _mean(nums: List[float]) -> Optional[float]:
        return float(sum(nums) / len(nums)) if nums else None

    avg_cpu = _mean([s.get("cpu_percent") for s in samples if isinstance(s.get("cpu_percent"), (int, float))])
    avg_mem = _mean([s.get("mem_usage_mb") for s in samples if isinstance(s.get("mem_usage_mb"), (int, float))])

    # inject into 'after' snapshot
    if after is None:
        after = {}
    after["avg_cpu_percent"] = avg_cpu
    after["avg_mem_usage_mb"] = avg_mem
    after["samples_count"] = len(samples)

    return res, dt, before, after

# =========================
# BENCHMARK CÁC TRUY VẤN
# =========================

def q1_lookup(session, node_label, id_field, _id):
    rec = session.run(f"MATCH (n:{node_label} {{{id_field}: $id}}) RETURN n.{id_field} AS id", id=_id).single()
    return rec["id"] if rec else None

def q2_neighbors_1hop(session, node_label, id_field, rel_type, _id) -> List[Any]:
    res = session.run(f"""
        MATCH (n:{node_label} {{{id_field}: $id}})-[:{rel_type}]->(m:{node_label})
        RETURN m.{id_field} AS id
    """, id=_id)
    return [r["id"] for r in res]

def q3_neighbors_2hop(session, node_label, id_field, rel_type, _id) -> List[Any]:
    res = session.run(f"""
        MATCH (n:{node_label} {{{id_field}: $id}})-[:{rel_type}]->(:{node_label})-[:{rel_type}]->(m:{node_label})
        WHERE m.{id_field} <> $id
        RETURN DISTINCT m.{id_field} AS id
    """, id=_id)
    return [r["id"] for r in res]

def q4_shortest_path(session, db, node_label, id_field, gname, id1, id2):
    rec = session.run(f"""
        MATCH (a:{node_label} {{{id_field}: $id1}}), (b:{node_label} {{{id_field}: $id2}})
        CALL gds.shortestPath.dijkstra.stream($g, {{
            sourceNode: a,
            targetNode: b
        }})
        YIELD path
        RETURN [n IN nodes(path) | n.{id_field}] AS path, length(path) AS plen
    """, id1=id1, id2=id2, g=gname).single()
    if not rec:
        return [], 0
    return rec["path"], rec["plen"]

def q5_pagerank_top(session, gname, id_field, limit=5) -> List[Tuple[Any, float]]:
    res = session.run(f"""
        CALL gds.pageRank.stream($g)
        YIELD nodeId, score
        RETURN gds.util.asNode(nodeId).{id_field} AS id, score
        ORDER BY score DESC
        LIMIT $limit
    """, g=gname, limit=limit)
    return [(r["id"], r["score"]) for r in res]

# =========================
# CHẠY & THỐNG KÊ
# =========================

def run_benchmark(
    uri: str,
    user: str,
    password: str,
    database: str,
    node_label: str,
    id_field: str,
    rel_type: str,
    runs: int,
    warmup: int,
    concurrency: int,
    container_name: str
) -> Dict[str, Any]:

    print("[INFO] Kiểm tra kết nối Neo4j...")
    wait_for_neo4j(uri, user, password, timeout=DEFAULT_TIMEOUT)

    results: Dict[str, Any] = {"meta": {
        "uri": uri, "database": database, "node_label": node_label,
        "id_field": id_field, "rel_type": rel_type,
        "runs": runs, "warmup": warmup, "concurrency": concurrency,
        "container_name": container_name or None,
        "ts_start": int(time.time())
    }}

    driver = GraphDatabase.driver(
        uri, auth=(user, password),
        # Một số tinh chỉnh pool cho online workload
        max_connection_pool_size=max(10, concurrency * 2),
        connection_timeout=DEFAULT_TIMEOUT
    )

    with driver, driver.session(database=database) as session:
        # Index để lookup nhanh
        print("[INFO] Tạo/đảm bảo index...")
        ensure_index(session, node_label, id_field)

        # Lấy 2 id ngẫu nhiên khác nhau
        id1 = pick_random_id(session, node_label, id_field)
        id2 = pick_random_id(session, node_label, id_field)
        if id1 is None:
            raise RuntimeError("Không chọn được id ngẫu nhiên (q1)")
        while id2 == id1 or id2 is None:
            id2 = pick_random_id(session, node_label, id_field)

        # Kiểm tra GDS
        gds_version = check_gds_version(session)
        results["gds_version"] = gds_version
        gds_available = gds_version is not None

        # -----------------------
        # Helper để chạy nhiều lần (có warm-up, concurrency)
        # -----------------------
        def bench(fn, *fargs, **fkwargs):
            # warm-up (tuần tự)
            for _ in range(warmup):
                fn(*fargs, **fkwargs)

            times: List[float] = []
            stats: List[Dict[str, Any]] = []
            # chạy theo batch concurrency
            remaining = runs
            while remaining > 0:
                batch = min(concurrency, remaining)
                futures = []
                with ThreadPoolExecutor(max_workers=concurrency) as ex:
                    for _ in range(batch):
                        futures.append(ex.submit(with_stats, container_name, fn, *fargs, **fkwargs))
                    for fu in as_completed(futures):
                        res, dt, before, after = fu.result()
                        times.append(dt)
                        stats.append({
                            "before": before,
                            "after": after
                        })
                remaining -= batch
            return times, stats

        # -----------------------
        # Query 1: Single node lookup
        # -----------------------
        print("[BENCH] Query 1: Lookup")
        q1_times, q1_stats = bench(lambda _id: session.read_transaction(q1_lookup, node_label, id_field, _id), id1)
        q1_ok = session.read_transaction(q1_lookup, node_label, id_field, id1) == id1

        # Query 2: 1-hop neighbors
        print("[BENCH] Query 2: 1-hop Neighbors")
        q2_times, q2_stats = bench(lambda _id: session.read_transaction(q2_neighbors_1hop, node_label, id_field, rel_type, _id), id1)
        neighbors_1 = session.read_transaction(q2_neighbors_1hop, node_label, id_field, rel_type, id1)
        q2_ok = id1 not in neighbors_1 and len(neighbors_1) == len(set(neighbors_1))

        # Query 3: 2-hop neighbors
        print("[BENCH] Query 3: 2-hop Neighbors")
        q3_times, q3_stats = bench(lambda _id: session.read_transaction(q3_neighbors_2hop, node_label, id_field, rel_type, _id), id1)
        neighbors_2 = session.read_transaction(q3_neighbors_2hop, node_label, id_field, rel_type, id1)
        q3_ok = id1 not in neighbors_2 and len(neighbors_2) == len(set(neighbors_2))

        def _avg_from_stats(stats_list: List[Dict[str, Any]], field: str) -> Optional[float]:
            vals: List[float] = []
            for s in stats_list:
                after = s.get("after") or {}
                # prefer sampled averages, fallback to instant value
                v = after.get(f"avg_{field}")
                if not isinstance(v, (int, float)):
                    v = after.get(field)
                if isinstance(v, (int, float)) and not math.isnan(v):
                    vals.append(float(v))
            return (sum(vals)/len(vals)) if vals else None

        results["q1"] = {
            "ok": q1_ok,
            "samples": 1,
            "avg": statistics.mean(q1_times) if q1_times else 0.0,
            "std": statistics.stdev(q1_times) if len(q1_times) > 1 else 0.0,
            **percentiles(q1_times),
            "runs": len(q1_times),
            "stats": q1_stats,
            "avg_cpu_percent": _avg_from_stats(q1_stats, "cpu_percent"),
            "avg_mem_usage_mb": _avg_from_stats(q1_stats, "mem_usage_mb")
        }
        results["q2"] = {
            "ok": q2_ok,
            "avg_neighbors": float(len(neighbors_1)),
            "avg": statistics.mean(q2_times) if q2_times else 0.0,
            "std": statistics.stdev(q2_times) if len(q2_times) > 1 else 0.0,
            **percentiles(q2_times),
            "runs": len(q2_times),
            "stats": q2_stats,
            "avg_cpu_percent": _avg_from_stats(q2_stats, "cpu_percent"),
            "avg_mem_usage_mb": _avg_from_stats(q2_stats, "mem_usage_mb"),
            "sample_neighbors": neighbors_1[:10]
        }
        results["q3"] = {
            "ok": q3_ok,
            "avg_neighbors_2hop": float(len(neighbors_2)),
            "avg": statistics.mean(q3_times) if q3_times else 0.0,
            "std": statistics.stdev(q3_times) if len(q3_times) > 1 else 0.0,
            **percentiles(q3_times),
            "runs": len(q3_times),
            "stats": q3_stats,
            "avg_cpu_percent": _avg_from_stats(q3_stats, "cpu_percent"),
            "avg_mem_usage_mb": _avg_from_stats(q3_stats, "mem_usage_mb"),
            "sample_neighbors_2hop": neighbors_2[:10]
        }

        # -----------------------
        # Query 4 & 5 (GDS)
        # -----------------------
        if gds_available:
            print("[INFO] GDS khả dụng → project graph tạm...")
            gname = f"benchGraph_{int(time.time())}"

            # Project
            t0 = time.perf_counter()
            session.run(f"""
                CALL gds.graph.project($gname, $node_label, $rel_type, {{relationshipProperties: null}})
            """, gname=gname, node_label=node_label, rel_type=rel_type).consume()
            project_time = time.perf_counter() - t0

            # Q4: shortest path
            print("[BENCH] Query 4: Shortest Path (GDS)")
            q4_times, q4_stats = bench(lambda a, b: session.read_transaction(q4_shortest_path, database, node_label, id_field, gname, a, b), id1, id2)
            path_sample, path_len = session.read_transaction(q4_shortest_path, database, node_label, id_field, gname, id1, id2)
            q4_ok = (not path_sample) or (path_sample[0] == id1 and path_sample[-1] == id2 and len(path_sample) == len(set(path_sample)))

            results["q4"] = {
                "ok": q4_ok,
                "project_time": project_time,
                "avg_path_length": float(path_len),
                "avg": statistics.mean(q4_times) if q4_times else 0.0,
                "std": statistics.stdev(q4_times) if len(q4_times) > 1 else 0.0,
                **percentiles(q4_times),
                "runs": len(q4_times),
                "stats": q4_stats,
                "avg_cpu_percent": _avg_from_stats(q4_stats, "cpu_percent"),
                "avg_mem_usage_mb": _avg_from_stats(q4_stats, "mem_usage_mb"),
                "sample_path": path_sample
            }

            # Q5: PageRank
            print("[BENCH] Query 5: PageRank (GDS)")
            q5_times, q5_stats = bench(lambda: session.read_transaction(q5_pagerank_top, gname, id_field, 5))
            pr_top = session.read_transaction(q5_pagerank_top, gname, id_field, 5)
            q5_ok = (len(pr_top) == 5 and all(pid is not None and isinstance(score, (int, float)) and not math.isnan(score) for pid, score in pr_top))

            results["q5"] = {
                "ok": q5_ok,
                "avg": statistics.mean(q5_times) if q5_times else 0.0,
                "std": statistics.stdev(q5_times) if len(q5_times) > 1 else 0.0,
                **percentiles(q5_times),
                "runs": len(q5_times),
                "stats": q5_stats,
                "avg_cpu_percent": _avg_from_stats(q5_stats, "cpu_percent"),
                "avg_mem_usage_mb": _avg_from_stats(q5_stats, "mem_usage_mb"),
                "top5": pr_top
            }

            print("[INFO] Drop graph tạm...")
            session.run("CALL gds.graph.drop($g, false)", g=gname).consume()
        else:
            results["q4"] = {"skipped": "GDS not available"}
            results["q5"] = {"skipped": "GDS not available"}

    results["ts_end"] = int(time.time())

    # Overall averages across all queries
    all_stats: List[Dict[str, Any]] = []
    for key in ("q1", "q2", "q3", "q4", "q5"):
        if isinstance(results.get(key), dict):
            s = results[key].get("stats")
            if isinstance(s, list):
                all_stats.extend(s)
    def _overall_avg(field: str) -> Optional[float]:
        vals: List[float] = []
        for s in all_stats:
            after = s.get("after") or {}
            v = after.get(f"avg_{field}")
            if not isinstance(v, (int, float)):
                v = after.get(field)
            if isinstance(v, (int, float)) and not math.isnan(v):
                vals.append(float(v))
        return (sum(vals)/len(vals)) if vals else None

    results["overall_resources"] = {
        "avg_cpu_percent": _overall_avg("cpu_percent"),
        "avg_mem_usage_mb": _overall_avg("mem_usage_mb"),
        "total_runs": len(all_stats)
    }
    return results

# =========================
# MAIN
# =========================

def main():
    parser = argparse.ArgumentParser(description="Neo4j Online Query Benchmark")
    parser.add_argument("--uri", default=DEFAULT_URI)
    parser.add_argument("--user", default=DEFAULT_USER)
    parser.add_argument("--password", default=DEFAULT_PASS)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--label", default=DEFAULT_NODE_LABEL)
    parser.add_argument("--id-field", default=DEFAULT_ID_FIELD)
    parser.add_argument("--rel", default=DEFAULT_REL_TYPE)
    parser.add_argument("--runs", type=int, default=DEFAULT_NUM_RUNS)
    parser.add_argument("--warmup", type=int, default=DEFAULT_WARMUP)
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument("--container-name", default=DEFAULT_CONTAINER_NAME)
    parser.add_argument("--out", default=os.path.join(PROJECT_ROOT, f"neo4j_online_benchmark_{time.strftime('%Y%m%d_%H%M%S')}.json"))
    args = parser.parse_args()

    print("Bắt đầu đo hiệu năng truy vấn (online)...")
    results = run_benchmark(
        uri=args.uri,
        user=args.user,
        password=args.password,
        database=args.db,
        node_label=args.label,
        id_field=args.id_field,
        rel_type=args.rel,
        runs=args.runs,
        warmup=args.warmup,
        concurrency=args.concurrency,
        container_name=args.container_name
    )

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    print(f"[DONE] Đã lưu kết quả: {args.out}")

    # Tóm tắt nhanh trên console
    print("\n===== TÓM TẮT HIỆU NĂNG (console) =====")
    order = [
        ("q1", "Lookup"),
        ("q2", "1-hop Neighbors"),
        ("q3", "2-hop Neighbors"),
        ("q4", "Shortest Path (GDS)"),
        ("q5", "PageRank (GDS)")
    ]
    for key, label in order:
        if key not in results:
            continue
        r = results[key]
        if isinstance(r, dict) and "avg" in r:
            avg = r.get("avg", 0.0)
            p95 = r.get("p95", 0.0)
            runs = r.get("runs", 0)
            ok = r.get("ok", r.get("skipped", ""))
            cpu_avg = r.get("avg_cpu_percent")
            mem_avg = r.get("avg_mem_usage_mb")
            cpu_str = f", cpu_avg={cpu_avg:.2f}%" if isinstance(cpu_avg, (int, float)) else ""
            mem_str = f", mem_avg={mem_avg:.2f}MB" if isinstance(mem_avg, (int, float)) else ""
            print(f"- {label}: avg={avg:.5f}s, p95={p95:.5f}s, runs={runs}, ok={ok}{cpu_str}{mem_str}")
        elif isinstance(r, dict) and "skipped" in r:
            print(f"- {label}: {r['skipped']}")
    or_all = results.get("overall_resources", {})
    if or_all:
        ocpu = or_all.get("avg_cpu_percent")
        omem = or_all.get("avg_mem_usage_mb")
        truns = or_all.get("total_runs")
        ocpu_str = f"{ocpu:.2f}%" if isinstance(ocpu, (int, float)) else "N/A"
        omem_str = f"{omem:.2f}MB" if isinstance(omem, (int, float)) else "N/A"
        print(f"\n- Overall resources: CPU avg={ocpu_str}, MEM avg={omem_str}, total runs={truns}")
    print("=======================================\n")

if __name__ == "__main__":
    main()
