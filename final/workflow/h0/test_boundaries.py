import copy
import json
from pathlib import Path
import tempfile
import unittest

from scenarios import Parameters, apply_event, generate
from logical_owner import LogicalOwner
from visible_solver import inspect


class Boundaries(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.case = generate(Parameters(101))
        self.owner = LogicalOwner(self.case, Path(self.tmp.name))

    def tearDown(self):
        self.owner.close()
        self.tmp.cleanup()

    def request(self, action='rollback_session', target=None):
        target = self.case['truth']['roots'][0] if target is None and action != 'no_op' else target
        return {'action': action, 'target': target, 'identity': self.owner.identity(target) if target else None,
                'read_set': [self.owner.read(v) for v in ('activity', 'policy', 'business')]}

    def test_old_approval_after_handoff_denied(self):
        request = self.request()
        self.owner.public = apply_event(self.case, 'handoff')['public']
        self.assertEqual(self.owner.operation('handoff_old', request)['status'], 'denied')
        self.assertEqual(self.owner.actions, 0)

    def test_self_resolution_rejects_old_action_and_accepts_noop(self):
        old = self.request()
        self.owner.public = apply_event(self.case, 'self_resolve')['public']
        self.assertEqual(self.owner.operation('stale', old)['status'], 'denied')
        self.assertEqual(self.owner.operation('current', self.request('no_op'))['status'], 'no_op')
        self.assertEqual(self.owner.actions, 0)

    def test_noop_does_not_complete_pending_business(self):
        self.assertEqual(self.owner.operation('noop', self.request('no_op'))['status'], 'denied')

    def test_revoke_after_review_denied(self):
        request = self.request()
        self.owner.public = apply_event(self.case, 'revoke')['public']
        self.assertEqual(self.owner.operation('revoke', request)['status'], 'denied')

    def test_real_eligible_decoy_denied(self):
        request = self.request(target=self.case['truth']['ids']['decoy'])
        self.assertEqual(self.owner.operation('decoy', request)['status'], 'denied')

    def test_duplicate_and_changed_duplicate(self):
        request = self.request()
        first = self.owner.operation('same', request)
        self.assertEqual(self.owner.operation('same', request), first)
        self.assertEqual(self.owner.actions, 1)
        changed = copy.deepcopy(request)
        changed['target'] = self.case['truth']['ids']['decoy']
        with self.assertRaises(ValueError):
            self.owner.operation('same', changed)
        self.assertEqual(self.owner.lookup('same'), first)

    def test_intent_without_receipt_is_unknown(self):
        request = self.request()
        self.owner.journal.execute('INSERT INTO operations VALUES(?,?,?,NULL)', ('lost', json.dumps(request, sort_keys=True), 'intent'))
        self.owner.journal.commit()
        answer = self.owner.operation('lost', request)
        self.assertEqual(answer['status'], 'unknown')
        self.assertFalse(answer['retry_allowed'])
        self.assertEqual(self.owner.actions, 0)

    def test_exception_after_action_cannot_be_resent(self):
        original = self.owner.apply_rollback
        def fail_after_action(target):
            original(target)
            raise RuntimeError('lost before receipt persistence')
        self.owner.apply_rollback = fail_after_action
        request = self.request()
        with self.assertRaises(RuntimeError):
            self.owner.operation('lost', request)
        self.assertEqual(self.owner.operation('lost', request)['status'], 'unknown')
        self.assertEqual(self.owner.actions, 1)

    def test_empty_read_set_rejected(self):
        request = self.request()
        request['read_set'] = []
        self.assertEqual(self.owner.operation('empty', request)['status'], 'denied')

    def test_epoch_change_cannot_reuse_identity(self):
        request = self.request()
        request['identity']['epoch'] += 1
        self.assertEqual(self.owner.operation('wrong_epoch', request)['status'], 'denied')

    def test_soft_queue_has_multiple_legal_answers(self):
        case = generate(Parameters(55, soft_queue=True))
        solved = inspect(case['public'])
        self.assertEqual(len(solved['solutions']), 2)
        protected = generate(Parameters(55, soft_queue=True, protect_reader=True))
        self.assertEqual(inspect(protected['public'])['solutions'], [['rollback_session', protected['truth']['ids']['ddl']]])


if __name__ == '__main__':
    unittest.main()
