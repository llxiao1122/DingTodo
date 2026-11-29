import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import review_inbox_worker


class ReviewWorkerSchedulerEntryTests(unittest.TestCase):
    def test_configured_scheduler_does_not_fall_back_when_disabled(self):
        with tempfile.TemporaryDirectory() as directory:
            argv = ['worker', '--db', str(Path(directory) / 'inbox.db'), '--profile', 'p',
                    '--bot-open-id', 'bot', '--app-id', 'app', '--scheduler-owner-open-id', 'owner']
            output = io.StringIO()
            with patch.object(sys, 'argv', argv), \
                 patch('review_scheduler_runner.run',
                       return_value={'status': 'scheduler_not_enabled'}) as scheduler, \
                 patch.object(review_inbox_worker, 'run', return_value={'status': 'idle'}) as inbox, \
                 redirect_stdout(output):
                self.assertEqual(review_inbox_worker.main(), 2)
            scheduler.assert_called_once()
            inbox.assert_not_called()
            self.assertIn('scheduler_not_enabled', output.getvalue())

    def test_scheduler_option_requires_app_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            argv = ['worker', '--db', str(Path(directory) / 'inbox.db'), '--profile', 'p',
                    '--bot-open-id', 'bot', '--scheduler-owner-open-id', 'owner']
            output = io.StringIO()
            with patch.dict(os.environ, {'DINGTODO_REVIEW_APP_ID': ''}), \
                 patch.object(sys, 'argv', argv), \
                 patch.object(review_inbox_worker, 'run') as inbox, \
                 redirect_stderr(output):
                self.assertEqual(review_inbox_worker.main(), 2)
            inbox.assert_not_called()
            self.assertIn('cifra_app_id_not_configured', output.getvalue())


if __name__ == '__main__':
    unittest.main()
