"""Remove only sandbox containers created by this systemd invocation."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

STATE=Path('/var/lib/dingtodo/backup')


def cleanup():
    invocation=os.environ.get('INVOCATION_ID','')
    if not re.fullmatch(r'[a-f0-9]{32}',invocation): raise ValueError('invocation_invalid')
    query=['/usr/bin/docker','ps','-aq','--filter','label=org.dingtodo.restore-invocation='+invocation]
    def ids():
        result=subprocess.run(query,check=True,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,timeout=30).stdout.splitlines()
        if any(not re.fullmatch(r'[a-f0-9]{12,64}',item) for item in result): raise ValueError('container_id_invalid')
        return result
    found=ids()
    if found: subprocess.run(['/usr/bin/docker','rm','-f',*found],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=30)
    if ids(): raise ValueError('sandbox_cleanup_unverified')


def set_result(state, service_result, cleanup_ok):
    failure=state/'restore-failure.json'
    if service_result == 'success' and cleanup_ok:
        failure.unlink(missing_ok=True)
        return
    record={'version':1,'service_result':service_result if re.fullmatch(r'[a-z-]{1,40}',service_result) else 'unknown',
            'cleanup_ok':cleanup_ok,'at':datetime.now(timezone.utc).isoformat()}
    fd,tmp=tempfile.mkstemp(prefix='.restore-failure-',dir=state)
    try:
        os.fchmod(fd,0o600)
        with os.fdopen(fd,'w') as f: json.dump(record,f); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,failure)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)


if __name__ == '__main__':
    try:
        cleanup()
        set_result(STATE,os.environ.get('SERVICE_RESULT','unknown'),True)
    except Exception as error:
        try: set_result(STATE,os.environ.get('SERVICE_RESULT','unknown'),False)
        except Exception: pass
        print('restore_cleanup_failed stage='+type(error).__name__,flush=True)
        sys.exit(1)
