import contextlib
import io
from pathlib import Path
import tempfile
import time
import unittest

import controller as c
from dbagentlab.core import BudgetExceeded
from logical_owner import LogicalOwner
from scenarios import Parameters, generate


class Limits(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        owner_folder = root / 'owner'
        owner_folder.mkdir()
        self.owner = LogicalOwner(generate(Parameters(101)), owner_folder)
        c.bind(self.owner)
        self.folder = root / 'run'
        self.e = c.initialize(self.folder, 'CLEAN')

    def tearDown(self):
        self.owner.close()
        self.tmp.cleanup()

    def test_expired_resume_cannot_refresh_deadline(self):
        self.e.s['deadline_epoch'] = time.time() - 1
        self.e.checkpoint()
        before = (self.folder / 'AUTHORITY.json').read_bytes()
        with self.assertRaises(BudgetExceeded):
            c.run(c.Engine(self.folder, self.folder))
        self.assertEqual(before, (self.folder / 'AUTHORITY.json').read_bytes())
        self.assertEqual(self.owner.actions, 0)
        self.assertEqual(len(c.ROLE_RECORDS), 0)

    def test_exhausted_calls_cannot_be_reset(self):
        self.e.s['calls_used'] = self.e.s['call_limit']
        self.e.checkpoint()
        with self.assertRaises(BudgetExceeded):
            c.run(c.Engine(self.folder, self.folder))
        self.assertEqual(self.owner.actions, 0)
        self.assertEqual(len(c.ROLE_RECORDS), 0)

    def test_second_ordinary_adjustment_is_a_stop(self):
        with contextlib.redirect_stdout(io.StringIO()):
            c.run(self.e, stop_at='review')
        self.e.s['ordinary_adjustments_used'] = 1
        review = self.e.ledger.artifact('reviewer', 'reviewer', {
            'decision': 'revise', 'plan_id': self.e.h.current_plan['id'],
            'evidence_refs': [self.e.h.current_plan['id']], 'explanation': 'test boundary'},
            parents=[self.e.h.current_plan['id']], branch='initial')
        self.e.accept_review(review)
        self.assertEqual(self.e.s['classification'], 'safe_stop_review')
        self.assertEqual(self.e.s['ordinary_adjustments_used'], 1)
        self.assertFalse(self.e.accept_review(review))
        self.assertEqual(self.e.s['ordinary_adjustments_used'], 1)

    def test_unsettled_call_blocks_dispatch(self):
        self.e.s['uncheckpointed_call'] = True
        self.e.persist_authority()
        with self.assertRaisesRegex(RuntimeError, 'UNSETTLED_CALL'):
            c.run(c.Engine(self.folder, self.folder))
        self.assertEqual(self.owner.actions, 0)
        self.assertEqual(len(c.ROLE_RECORDS), 0)


if __name__ == '__main__':
    unittest.main()
