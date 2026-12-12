"""Linux shared-group permission regression, inside a disposable root container."""
import os
from pathlib import Path
import subprocess
import sys

root = Path('/tmp/shared-de')
root.mkdir(mode=0o2775)
os.chown(root, 1000, 1000)
root.chmod(0o2775)

program = """import sys,json
from pathlib import Path
sys.path.insert(0,'/usr/app')
from state_store import StateStore
store=StateStore('/tmp/shared-de/runs',lambda:None);store.prepare()
if sys.argv[1]=='start':
 record=store.start('silver',{}, {},'FULL')
else:
 state=store.peek();rid=state['silver']['active_run']['run_id']
 record=store.resume('silver',rid,True)
 store.finish(record,proof={'snapshots':{},'checks':{}})
print('PASS UID',__import__('os').getuid())
"""

for uid, mode in [(1000, 'start'), (50000, 'finish')]:
    def identity():
        os.setgroups([1000])
        os.setgid(1000)
        os.setuid(uid)

    subprocess.run(
        [sys.executable, '-B', '-c', program, mode],
        check=True,
        preexec_fn=identity,
    )

state = root / 'runs/state.json'
assert state.stat().st_mode & 0o777 == 0o664
assert state.stat().st_gid == 1000
print('PASS host/Airflow-like different UIDs with shared GID, atomic JSON and retry')
