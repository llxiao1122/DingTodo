"""Restore one verified encrypted backup to an isolated, networkless MySQL tmpfs."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time
import uuid
from datetime import datetime, timezone

STATE = Path('/var/lib/dingtodo/backup')
IMAGE = 'sha256:6cd09145362dfe6831b14545de3d5fd6cc75c37cfd6ef8561429c1fc73518b39'
DOCKER = '/usr/bin/docker'


def checked(command, **kwargs):
    return subprocess.run(command, check=True, stderr=subprocess.DEVNULL, timeout=180, **kwargs)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def newest_verified(state):
    receipts = sorted(p for p in state.glob('????-??-??.verified') if re.fullmatch(r'\d{4}-\d{2}-\d{2}\.verified', p.name))
    if not receipts:
        raise RuntimeError('backup_receipt_missing')
    receipt = receipts[-1]
    lines = receipt.read_text().splitlines()
    if len(lines) != 2 or lines[0] != f'dingtodo-agentic_local-{receipt.stem}.sql.gz.gpg' or not re.fullmatch(r'[a-f0-9]{64}', lines[1]):
        raise RuntimeError('backup_receipt_invalid')
    archive = state / lines[0]
    if not archive.is_file() or archive.is_symlink() or digest(archive) != lines[1]:
        raise RuntimeError('backup_digest_mismatch')
    return archive, lines[1]


def drill(state=STATE):
    archive, archive_digest = newest_verified(state)
    credential_dir = Path(os.environ['CREDENTIALS_DIRECTORY'])
    name = 'dingtodo-restore-drill-' + uuid.uuid4().hex
    invocation = os.environ.get('INVOCATION_ID') or uuid.uuid4().hex
    if not re.fullmatch(r'[a-f0-9]{32}',invocation): raise RuntimeError('sandbox_invocation_invalid')
    container = None
    with tempfile.TemporaryDirectory(prefix='dingtodo-restore-', dir='/dev/shm') as temp:
        scratch = Path(temp)
        plain = scratch / 'snapshot.sql.gz'
        checked(['/usr/bin/gpg','--no-options','--homedir',str(scratch),'--batch','--pinentry-mode','loopback',
                 '--passphrase-file',str(credential_dir/'recovery-key'),'--yes','--output',str(plain),'--decrypt',str(archive)])
        if digest(archive) != archive_digest: raise RuntimeError('backup_changed_during_decryption')
        flags=set(); expected=set(); size=0
        sql = scratch / 'snapshot.sql'
        with gzip.open(plain, 'rb') as data, sql.open('wb') as out:
            line_start=True
            while True:
                line=data.readline(1024 * 1024)
                if not line: break
                size += len(line)
                if size > 256 * 1024 * 1024: raise RuntimeError('dump_size_limit')
                out.write(line)
                if line_start:
                    if line.startswith(b'USE `agentic_local`;'): flags.add('database')
                    if line.startswith(b'-- Dump completed on '): flags.add('complete')
                    match=re.match(rb'^CREATE TABLE `([^`]+)`',line)
                    if match: expected.add(match.group(1).decode('ascii'))
                line_start=line.endswith(b'\n')
        if flags != {'database','complete'} or not expected or not {'message_action','message_inbox'}.issubset(expected):
            raise RuntimeError('dump_structure_incomplete')
        try:
            container = checked([DOCKER,'run','--detach','--rm','--name',name,'--label','org.dingtodo.restore-invocation='+invocation,'--network','none','--read-only',
                                 '--tmpfs','/var/lib/mysql:rw,nosuid,size=512m',
                                 '--tmpfs','/tmp:rw,nosuid,size=256m','--tmpfs','/var/run/mysqld:rw,nosuid,size=16m','--memory','700m',
                                 '--env','MYSQL_ALLOW_EMPTY_PASSWORD=1',IMAGE,'--skip-networking'],
                                stdout=subprocess.PIPE,text=True).stdout.strip()
            if not re.fullmatch(r'[a-f0-9]{64}',container): raise RuntimeError('sandbox_identity_invalid')
            config=json.loads(checked([DOCKER,'inspect',container],stdout=subprocess.PIPE,text=True).stdout)[0]
            host=config['HostConfig']
            if (host['NetworkMode'] != 'none' or host['Privileged'] or not host['ReadonlyRootfs']
                    or host['Binds'] or config['Mounts'] or config['Image'] != IMAGE
                    or config['Config']['Cmd'] != ['--skip-networking']
                    or set(host['Tmpfs']) != {'/var/lib/mysql','/tmp','/var/run/mysqld'}):
                raise RuntimeError('sandbox_isolation_unverified')
            ready=0
            for _ in range(90):
                check=subprocess.run([DOCKER,'exec',container,'mysqladmin','-uroot','ping','--silent'], stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
                ready = ready + 1 if check.returncode == 0 else 0
                if ready >= 3: break
                time.sleep(1)
            else: raise RuntimeError('sandbox_mysql_start_failed')
            with sql.open('rb') as data:
                checked([DOCKER,'exec','-i',container,'mysql','-uroot','--binary-mode'],stdin=data,stdout=subprocess.DEVNULL)
            query="SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA='agentic_local' AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME"
            output=checked([DOCKER,'exec',container,'mysql','-uroot','--batch','--skip-column-names','-e',query],stdout=subprocess.PIPE,text=True).stdout
            actual=set(output.splitlines())
            if actual != expected: raise RuntimeError('restored_table_set_mismatch')
            query='SELECT (SELECT COUNT(*) FROM agentic_local.message_action),(SELECT COUNT(*) FROM agentic_local.message_inbox)'
            counts=checked([DOCKER,'exec',container,'mysql','-uroot','--batch','--skip-column-names','-e',query],stdout=subprocess.PIPE,text=True).stdout.strip().split('\t')
            if len(counts)!=2 or not all(s.isdigit() for s in counts): raise RuntimeError('restored_counts_invalid')
            result={'version':1,'archive':archive.name,'sha256':archive_digest,'table_count':len(actual),
                    'message_action_rows':int(counts[0]),'message_inbox_rows':int(counts[1]),
                    'verified_at':datetime.now(timezone.utc).isoformat(),'sandbox':'network-none-tmpfs'}
        finally:
            subprocess.run([DOCKER,'rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=30)
            checked([DOCKER,'info','--format','{{.ID}}'],stdout=subprocess.DEVNULL)
            probe=subprocess.run([DOCKER,'inspect',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=30)
            if probe.returncode == 0: raise RuntimeError('sandbox_cleanup_unverified')
        fd,tmp=tempfile.mkstemp(prefix='.restore-verified-',dir=state)
        try:
            os.fchmod(fd,0o600)
            with os.fdopen(fd,'w') as f: json.dump(result,f); f.flush(); os.fsync(f.fileno())
            os.replace(tmp,state/'restore-verified.json')
            d=os.open(state,os.O_DIRECTORY); os.fsync(d); os.close(d)
        finally:
            if os.path.exists(tmp): os.unlink(tmp)
        print(json.dumps(result,sort_keys=True))


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(SystemExit(1)))
    try:
        drill()
    except Exception as error:
        detail=str(error) if isinstance(error,RuntimeError) and re.fullmatch(r'[a-z_]+',str(error)) else type(error).__name__
        print('restore_drill_failed stage='+detail,flush=True)
        raise SystemExit(1) from None
