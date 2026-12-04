"""Persist systemd backup outcome without recording archive contents or credentials."""
import json
import os
from pathlib import Path
import re
import tempfile
from datetime import datetime, timezone

STATE=Path('/var/lib/dingtodo/backup')


def record(state, result):
    path=state/'backup-failure.json'
    if result == 'success':
        path.unlink(missing_ok=True)
        return
    result=result if re.fullmatch(r'[a-z-]{1,40}',result) else 'unknown'
    fd,tmp=tempfile.mkstemp(prefix='.backup-failure-',dir=state)
    try:
        os.fchmod(fd,0o600)
        with os.fdopen(fd,'w') as f:
            json.dump({'version':1,'service_result':result,'at':datetime.now(timezone.utc).isoformat()},f)
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)


if __name__ == '__main__':
    record(STATE,os.environ.get('SERVICE_RESULT','unknown'))
