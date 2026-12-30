import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class StagedUnitsTest(unittest.TestCase):
    def test_staged_service_has_overlap_guard(self):
        service = (ROOT / 'deploy' / 'dingtodo-autocreate-candidate.service').read_text(
            encoding='utf-8')
        live = (ROOT / 'deploy' / 'dingtodo-direct-readonly.service').read_text(
            encoding='utf-8')
        guard = next(line for line in live.splitlines()
                     if line.startswith('ExecCondition='))
        self.assertIn(guard, service)
        for unit in ('dingtodo-history-resident.service',
                     'dingtodo-daily-recovery.service',
                     'dingtodo-daily-recovery.timer'):
            self.assertIn(unit, guard)

    def test_staged_timer_schedule(self):
        timer = (ROOT / 'deploy' / 'dingtodo-autocreate-candidate.timer').read_text(
            encoding='utf-8')
        self.assertIn('OnCalendar=*:0/15', timer)

    def test_readme_deployed_exact_authorized_gate(self):
        readme = (ROOT / 'README.md').read_text(encoding='utf-8')
        self.assertIn('dingtodo-autocreate-candidate.timer', readme)
        self.assertIn('effect=write', readme)
        self.assertIn('confirmation=user_required', readme)
        self.assertIn('idempotency=non_idempotent', readme)
        self.assertIn('fixed `--yes`', readme)
        self.assertIn('fails closed', readme)
        self.assertIn('90000000001', readme)


if __name__ == '__main__':
    unittest.main()
