import json, os, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tests.helpers import REPO_ROOT, spawn_worker
from crashflow.db import Database
from crashflow.store import TaskStore
from crashflow.external import ExternalService
tmp = Path(".tmp/dbg2"); tmp.mkdir(parents=True, exist_ok=True)
db = tmp / "cf.db"; ext = tmp / "ext.db"
for f in (db, ext):
    if f.exists(): f.unlink()
env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
s = ExternalService(ext); s.set_fault("debit", "crash_before_apply", remaining=1); s.close()
spec = {"id": "pay", "type": "external", "payload": {"operation": "debit", "params": {"account": "a", "amount": 4}}}
subprocess.run([sys.executable, "-m", "crashflow", "--db", str(db), "submit", "--file", "-"],
               env=env, cwd=str(REPO_ROOT), input=json.dumps(spec), text=True, check=True, capture_output=True)
w = spawn_worker(db, worker_id="doomed", external=str(ext), extra=["--once", "--lease-ms", "1000"],
                 stderr_path=tmp / "d.err")
print("doomed rc", w.wait(120))
print("doomed stderr:", (tmp/"d.err").read_text()[:2000])
time.sleep(1.2)
p = subprocess.run([sys.executable, "-m", "crashflow", "--db", str(db), "run", "--once",
                    "--worker-id", "rescuer", "--external", str(ext), "--log-level", "DEBUG"],
                   env=env, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=180)
print("rescuer rc", p.returncode)
print("rescuer out", p.stdout[:2000])
print("rescuer err", p.stderr[:4000])
d = Database(db); d.initialize(); st = TaskStore(d)
print(st.counts())
print(st.get_task("pay").to_dict())
for e in st.events(limit=50): print(e["seq"], e["event"], e["worker_id"], e["detail"])
d.close()
