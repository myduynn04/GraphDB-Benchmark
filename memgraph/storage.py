import subprocess
import json
import time

def run(cmd):
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip())
    return r.stdout.strip()

def get_storage_mb(container):
    out = run([
        "docker", "exec", container,
        "sh", "-c", "du -sb /var/lib/memgraph 2>/dev/null | cut -f1"
    ])
    size_b = int(out or "0")
    return round(size_b / (1024*1024), 2)

def get_cpu_mem(container):
    out = run(["docker", "stats", "--no-stream", "--format", "{{json .}}", container])
    s = json.loads(out)
    return s.get("CPUPerc", "N/A"), s.get("MemUsage", "N/A")

def measure(container="memgraph"):
    # Kiểm tra trạng thái container
    try:
        status = run(['docker', 'inspect', '-f', '{{.State.Status}}', container])
        if status != 'running':
            raise RuntimeError(f"Container {container} không chạy, trạng thái: {status}")
    except RuntimeError as e:
        raise RuntimeError(f"Không tìm thấy container {container} hoặc lỗi trạng thái: {e}")

    storage = get_storage_mb(container)
    cpu, mem = get_cpu_mem(container)
    print(f"Storage: {storage} MB")
    print(f"CPU: {cpu}")
    print(f"Memory: {mem}")
    return storage, cpu, mem

if __name__ == "__main__":
    try:
        measure("memgraph")
    except RuntimeError as e:
        print(f"Lỗi: {e}")