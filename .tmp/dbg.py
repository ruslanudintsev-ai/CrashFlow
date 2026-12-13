import json, os, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tests.helpers import REPO_ROOT, spawn_worker
tmp = Path(".tmp/dbg1"); tmp.mkdir(parents=True, exist_ok=True)
db = tmp / "cf.db"
if db.exists(): db.unlink()
env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
specs = [{"id": f"t{n}", "type": "sleep", "payload": {"ms": 400}} for n in range(12)]
p = subprocess.run([sys.executable, "-m", "crashflow", "--db", str(db), "submit", "--file", "-"],
                   env=env, cwd=str(REPO_ROOT), input="\n".join(json.dumps(s) for s in specs),
                   capture_output=True, text=True)
print("submit", p.returncode, p.stdout, p.stderr)
w = spawn_worker(db, worker_id="doomed", extra=["--threads", "2", "--lease-ms", "1000"],
                 stderr_path=tmp / "w.err")
time.sleep(3)
print("poll", w.poll())
print((tmp / "w.err").read_text()[:3000])
from crashflow.db import Database
from crashflow.store import TaskStore
d = Database(db); d.initialize(); print(TaskStore(d).counts()); d.close()
w.kill()
