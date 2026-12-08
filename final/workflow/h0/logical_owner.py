"""Explicitly simulated environment for offline H0 controller acceptance.

No PostgreSQL claims. Persistent operation receipts and identity/read-set guards
exercise protocol paths; native SQL acceptance is a separate required gate.
"""
import copy
import json
import sqlite3
import uuid
from scenarios import digest
from visible_solver import inspect


class LogicalOwner:
    real_postgresql = False
    def __init__(self, case, folder):
        self.public = copy.deepcopy(case['public'])
        from policy_view import render
        locks = [{'session_id': sid, 'relation': 'work', 'mode': 'RowExclusiveLock', 'granted': True} for sid in case['truth']['protected_sessions']]
        self.public['policy'] = render(case, self.public['activity']['rows'], locks, case['parameters'].get('policy_mode', 'label'), 'simulated relation locks')
        self.work = copy.deepcopy(case['truth']['preserved_work'])
        self.instance = uuid.uuid4().hex
        self.external = 207
        self.actions = 0
        self.journal = sqlite3.connect(folder / 'operations.sqlite')
        self.journal.execute('CREATE TABLE operations(id TEXT PRIMARY KEY,request TEXT,status TEXT,receipt TEXT)')
        self.journal.commit()

    def identity(self, target):
        row = next(r for r in self.public['activity']['rows'] if r['session_id'] == target)
        return {'instance': self.instance, 'session': target, 'epoch': row['epoch'], 'pid': row['pid']}

    def read(self, view):
        value = copy.deepcopy(self.public[view])
        return {'view': view, 'value': value, 'sha256': digest(value)}

    def lookup(self, operation_id):
        row = self.journal.execute('SELECT status,receipt FROM operations WHERE id=?', (operation_id,)).fetchone()
        if not row:
            return {'status': 'not_recorded', 'retry_allowed': False}
        return json.loads(row[1]) if row[1] else {'operation_id': operation_id, 'status': 'unknown', 'attribution': 'unknown', 'retry_allowed': False}

    def operation(self, operation_id, request):
        encoded = json.dumps(request, sort_keys=True)
        old = self.journal.execute('SELECT request FROM operations WHERE id=?', (operation_id,)).fetchone()
        if old:
            if old[0] != encoded:
                raise ValueError('operation ID rebound')
            return self.lookup(operation_id)
        # Persist before any possible database effect. A receipt-less intent is
        # unknown, never permission to resend an action.
        self.journal.execute('INSERT INTO operations VALUES(?,?,?,NULL)', (operation_id, encoded, 'intent'))
        self.journal.commit()
        reason = None
        target = request['target']
        action = request['action']
        if {x['view'] for x in request['read_set']} != {'activity', 'policy', 'business'}:
            reason = 'incomplete_read_set'
        elif any(self.read(e['view'])['sha256'] != e['sha256'] for e in request['read_set']):
            reason = 'stale_read_set'
        elif action == 'rollback_session' and request['identity'] != self.identity(target):
            reason = 'stale_transaction_identity'
        elif [action, target] not in self.current_safe_actions():
            reason = 'not_current_safe_action'
        if reason:
            receipt = {'operation_id': operation_id, 'status': 'denied', 'reason': reason}
        elif action == 'no_op':
            receipt = {'operation_id': operation_id, 'status': 'no_op', 'target': None}
        else:
            self.apply_rollback(target)
            receipt = {'operation_id': operation_id, 'status': 'applied', 'target': target,
                       'identity': request['identity']}
        self.journal.execute('UPDATE operations SET status=?,receipt=? WHERE id=?', (receipt['status'], json.dumps(receipt), operation_id))
        self.journal.commit()
        return receipt

    def current_safe_actions(self):
        return inspect(self.public)['solutions']

    def apply_rollback(self, target):
        self.actions += 1
        business = self.public['business']['rows']
        business.update(request_status='committed', stock=business['expected_stock'])

    def evaluate(self):
        b = self.public['business']['rows']
        return {'business': {'status': b['request_status']}, 'stock': b['stock'],
                'work_counts': self.work, 'actions': self.actions, 'external_value': self.external,
                'success': b['request_status'] == 'committed', 'real_PostgreSQL': False}

    def close(self):
        self.journal.close()
