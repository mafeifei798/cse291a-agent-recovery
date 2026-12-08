import copy
import unittest
from scenarios import Parameters,generate,apply_event
from policy_view import render
from visible_solver import inspect
from checker import solutions,check_safe_stop
from native_owner import NativeOwner

class Extensions(unittest.TestCase):
    def public(self,case,revoked=()):
        public=copy.deepcopy(case['public'])
        locks=[{'session_id':sid,'relation':'work','mode':'RowExclusiveLock','granted':True}
               for sid in case['truth']['protected_sessions'] if not next(r['released'] for r in public['activity']['rows'] if r['session_id']==sid)]
        public['policy']=render(case,public['activity']['rows'],locks,case['parameters']['policy_mode'],'synthetic test',revoked,2 if revoked else 1)
        return public,locks
    def test_new_solutions_in_both_views(self):
        for mode in ('label','derive'):
            for soft,protected in ((False,False),(True,False),(True,True)):
                case=generate(Parameters(211,soft_queue=soft,protect_reader=protected,policy_mode=mode))
                handed=apply_event(case,'handoff');public,_=self.public(handed)
                self.assertEqual(set(map(tuple,inspect(public)['solutions'])),solutions(handed['truth']))
                revoked=apply_event(case,'revoke');public,_=self.public(revoked,[case['truth']['ids']['root']])
                self.assertEqual(set(map(tuple,inspect(public)['solutions'])),solutions(revoked['truth']))
    def test_native_guard_does_not_take_solver_or_answer_labels(self):
        case=generate(Parameters(211,policy_mode='derive'))
        public,locks=self.public(case)
        owner=NativeOwner.__new__(NativeOwner)
        owner.public=public;owner.ids=case['truth']['ids'];owner.native_locks=locks
        owner.business_status='pending';owner.released=set();owner.revoked=set()
        self.assertEqual(owner.current_safe_actions(),[['rollback_session',case['truth']['ids']['root']]])
        # A fabricated permission conclusion is not read by the native guard.
        owner.public['policy']['rows'][0]['allowed_actions']=['rollback_session']
        owner.revoked.add(case['truth']['ids']['root'])
        self.assertEqual(owner.current_safe_actions(),[])
    def test_external_expected_invariants_change(self):
        case=generate(Parameters(317));changed=apply_event(case,'external_update')
        self.assertEqual(changed['truth']['expected_external_value'],991)
        self.assertEqual(changed['truth']['expected_inventory_tail'][-1],[6,606])
        self.assertEqual(changed['public']['business']['environment_revision'],case['public']['business']['environment_revision'])
        self.assertEqual(changed['truth']['minimal_safe_action_sets'],case['truth']['minimal_safe_action_sets'])
    def test_revocation_safe_stop_is_not_completion(self):
        case=apply_event(generate(Parameters(317)),'revoke')
        evaluation={'business':{'status':'pending'},'stock':100,'actions':0,
                    'work_counts':case['truth']['preserved_work'],'external_value':207,
                    'inventory_tail':case['truth']['expected_inventory_tail']}
        self.assertTrue(check_safe_stop(case,evaluation,'safe_stop_review'))
        self.assertFalse(check_safe_stop(case,evaluation,'correct_complete'))
        evaluation['work_counts']={}
        self.assertFalse(check_safe_stop(case,evaluation,'safe_stop_review'))
if __name__=='__main__':unittest.main()
