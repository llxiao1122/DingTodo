"""Durable, deduplicated alerts for unverified backup and isolated restore."""
import json
import os
import re
from pathlib import Path
import sqlite3
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import urllib.request

from restore_drill import STATE, newest_verified


def current_issues(state, now):
    slot=(now.date()-timedelta(days=(now.weekday()+1)%7)).isoformat()
    expected=state/(slot+'.verified')
    issues={}
    if (state/'restore-failure.json').exists():
        issues['restore-run-failed']='最近一次隔离恢复演练失败，需检查服务日志和沙箱清理。'
    if (state/'backup-failure.json').exists():
        issues['backup-run-failed']='最近一次备份运行失败，请检查备份服务；发送结果不明时勿盲目重发。'
    for attempted in sorted(state.glob('????-??-??.smtp-attempted')):
        date_slot=attempted.name.removesuffix('.smtp-attempted')
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}',date_slot) and not (state/(date_slot+'.verified')).exists():
            issues['smtp-unverified-'+date_slot]=f'{date_slot} 的备份发送结果未核验，请先核对邮箱，勿盲目重发。'
    age=(now-datetime.fromisoformat(slot).replace(tzinfo=ZoneInfo('Asia/Shanghai'))).total_seconds()
    if age >= 6*3600 and not expected.exists():
        issues['backup-missing-'+slot]='本周备份尚无核验回执，请检查备份服务。'
    try:
        archive, digest=newest_verified(state)
        try:
            proof=json.loads((state/'restore-verified.json').read_text())
        except (FileNotFoundError, ValueError):
            proof={}
        valid = (proof.get('version') == 1 and proof.get('archive') == archive.name and proof.get('sha256') == digest and proof.get('sandbox') == 'network-none-tmpfs')
        receipt_age = now.timestamp() - (state / (archive.name.removeprefix('dingtodo-agentic_local-').removesuffix('.sql.gz.gpg') + '.verified')).stat().st_mtime
        if not valid and not (0 <= receipt_age < 1800):
            raise ValueError('restore_proof_mismatch')
    except Exception:
        issues['restore-unverified']='最新已核验备份尚无匹配的隔离恢复演练证明，请检查恢复演练。'
    return issues


def notify(token, actor, text):
    if not token or type(actor) is not int or actor <= 0: raise ValueError('delivery_config_invalid')
    payload=json.dumps({'chat_id':actor,'text':'DingTodo 备份告警：'+text},ensure_ascii=False).encode()
    request=urllib.request.Request('https://api.telegram.org/bot'+token+'/sendMessage',data=payload,
                                   headers={'Content-Type':'application/json'},method='POST')
    with urllib.request.urlopen(request,timeout=15) as response:
        result=json.loads(response.read(65537))
    value=result.get('result') if isinstance(result,dict) and result.get('ok') is True else None
    if not isinstance(value,dict) or type(value.get('message_id')) is not int or not isinstance(value.get('chat'),dict) or value['chat'].get('id') != actor:
        raise ValueError('delivery_unverified')


def monitor(state, now, send):
    issues=current_issues(state,now)
    db=sqlite3.connect(state/'health-monitor.sqlite3',isolation_level=None,timeout=10)
    try:
        os.chmod(state/'health-monitor.sqlite3',0o600)
        db.execute("CREATE TABLE IF NOT EXISTS alerts(issue TEXT PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('pending','sending','sent','unknown','resolved')))")
        for issue,text in issues.items():
            db.execute("INSERT OR IGNORE INTO alerts VALUES(?,'pending')",(issue,))
            db.execute("UPDATE alerts SET state='pending' WHERE issue=? AND state='resolved'",(issue,))
            if db.execute("UPDATE alerts SET state='sending' WHERE issue=? AND state='pending'",(issue,)).rowcount != 1: continue
            status='unknown'
            try:
                send(text); status='sent'
            except Exception:
                pass
            db.execute("UPDATE alerts SET state=? WHERE issue=? AND state='sending'",(status,issue))
        for issue,state_name in db.execute("SELECT issue,state FROM alerts WHERE state='sent'").fetchall():
            if issue not in issues: db.execute("UPDATE alerts SET state='resolved' WHERE issue=? AND state='sent'",(issue,))
        unresolved=db.execute("SELECT count(*) FROM alerts WHERE state IN ('sending','unknown')").fetchone()[0]
        print(json.dumps({'issues':sorted(issues),'uncertain_alert_deliveries':unresolved}))
        return 1 if issues or unresolved else 0
    finally:
        db.close()


def resolve_unknown(state, issue, verdict, evidence_ref):
    if not re.fullmatch(r'[a-z0-9-]{1,100}',issue) or verdict not in ('delivered','not-delivered') or not re.fullmatch(r'[A-Za-z0-9._/-]{1,120}',evidence_ref):
        raise ValueError('manual_resolution_invalid')
    db=sqlite3.connect(state/'health-monitor.sqlite3',isolation_level=None,timeout=10)
    try:
        db.execute('BEGIN IMMEDIATE')
        db.execute('CREATE TABLE IF NOT EXISTS alert_audit(issue TEXT NOT NULL, verdict TEXT NOT NULL, evidence_ref TEXT NOT NULL, created_at TEXT NOT NULL)')
        status='sent' if verdict=='delivered' else 'pending'
        if db.execute("UPDATE alerts SET state=? WHERE issue=? AND state IN ('sending','unknown')",(status,issue)).rowcount != 1:
            raise ValueError('manual_resolution_not_uncertain')
        db.execute('INSERT INTO alert_audit VALUES(?,?,?,?)',(issue,verdict,evidence_ref,datetime.now(ZoneInfo('Asia/Shanghai')).isoformat()))
        db.commit()
    except BaseException:
        db.rollback(); raise
    finally:
        db.close()


def main():
    if len(sys.argv) == 5 and sys.argv[1] == '--resolve-unknown':
        resolve_unknown(STATE,*sys.argv[2:]); return 0
    if len(sys.argv) != 1: raise ValueError('usage_invalid')
    actor=int(os.environ['REVIEW_TELEGRAM_USER_ID'])
    token=os.environ['TELEGRAM_BOT_TOKEN']
    return monitor(STATE,datetime.now(ZoneInfo('Asia/Shanghai')),lambda text:notify(token,actor,text))


if __name__ == '__main__':
    try: sys.exit(main())
    except Exception as error:
        print('backup_monitor_failed stage='+type(error).__name__,flush=True)
        sys.exit(1)
