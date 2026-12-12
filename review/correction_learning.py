"""Produce traceable lexical hypotheses; they are never executable rules.

Candidates contain supporting and contrary human decisions plus a chronological
holdout. No candidate is approved or promoted by this module.
"""
import hashlib
import json
import re
import sqlite3
from collections import defaultdict
from datetime import datetime


def _encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _terms(text):
    text = re.sub(r'\s+', '', text[:300])
    terms = set()
    for part in re.findall(r'[\u4e00-\u9fff]{3,}', text):
        for width in (3, 4):
            for offset in range(len(part) - width + 1):
                terms.add(part[offset:offset + width])
    return terms


def derive(book_path):
    db = sqlite3.connect(book_path)
    try:
        db.executescript('''
        CREATE TABLE IF NOT EXISTS learning_candidates (
          version TEXT PRIMARY KEY, evidence TEXT NOT NULL
        );
        CREATE TRIGGER IF NOT EXISTS learning_candidates_no_update BEFORE UPDATE ON learning_candidates
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        CREATE TRIGGER IF NOT EXISTS learning_candidates_no_delete BEFORE DELETE ON learning_candidates
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        CREATE TABLE IF NOT EXISTS learning_input_cache (
          fingerprint TEXT PRIMARY KEY, cards INTEGER NOT NULL, candidates INTEGER NOT NULL
        );
        ''')
        inputs = db.execute("SELECT record,digest FROM correction_cards ORDER BY json_extract(record,'$.decided_at') DESC, CAST(decision_id AS INTEGER) DESC LIMIT 500").fetchall()
        for record, digest in inputs:
            if hashlib.sha256(record.encode()).hexdigest() != digest:
                raise ValueError('card_digest_mismatch')
        fingerprint = hashlib.sha256(_encode(['lexical_hypothesis_v1', inputs]).encode()).hexdigest()
        cached = db.execute('SELECT cards,candidates FROM learning_input_cache WHERE fingerprint=?', (fingerprint,)).fetchone()
        if cached:
            return {'cards': cached[0], 'candidates': cached[1], 'active_rules': 0}
        records = []
        for record, _digest in inputs:
            item = json.loads(record)
            stamp = datetime.fromisoformat(item['decided_at'])
            source = item.get('context', {}).get('source_text')
            if (stamp.utcoffset() is None or item.get('decision') not in ('create', 'ignore')
                    or not isinstance(source, str) or not source):
                continue
            records.append((stamp, item['decision_id'], item['action_id'], item['decision'], _terms(source)))
        records.sort(key=lambda row: (row[0], row[1]))
        by_term = defaultdict(list)
        for record in records:
            for term in record[4]:
                by_term[term].append(record)
        proposals = []
        for term, rows in by_term.items():
            if len({row[2] for row in rows}) != len(rows) or len(rows) < 3:
                continue
            split = max(2, (len(rows) * 2) // 3)
            training, holdout = rows[:split], rows[split:]
            if len(holdout) < 1 or training[-1][0] >= holdout[0][0]:
                continue
            for decision in ('create', 'ignore'):
                support = [row[1] for row in training if row[3] == decision]
                counter = [row[1] for row in training if row[3] != decision]
                if len(support) < 2:
                    continue
                correct = [row[1] for row in holdout if row[3] == decision]
                conflicting = [row[1] for row in holdout if row[3] != decision]
                proposal = {'kind': 'lexical_hypothesis', 'term': term, 'decision': decision,
                            'support': support, 'counterexamples': counter, 'holdout_correct': correct,
                            'holdout_conflicts': conflicting, 'sample_limited': True, 'enabled': False}
                proposals.append(proposal)
        proposals.sort(key=lambda p: (-len(p['support']), len(p['counterexamples']) + len(p['holdout_conflicts']), p['term'], p['decision']))
        with db:
            for proposal in proposals[:100]:
                content = _encode(proposal)
                version = hashlib.sha256(content.encode()).hexdigest()
                db.execute('INSERT OR IGNORE INTO learning_candidates(version,evidence) VALUES(?,?)', (version, content))
            db.execute('INSERT OR IGNORE INTO learning_input_cache VALUES(?,?,?)',
                       (fingerprint, len(records), min(len(proposals), 100)))
        return {'cards': len(records), 'candidates': min(len(proposals), 100), 'active_rules': 0}
    finally:
        db.close()
