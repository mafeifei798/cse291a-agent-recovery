import copy
import tempfile
import unittest
from pathlib import Path
from scenarios import Parameters,generate
from logical_owner import LogicalOwner
from visible_solver import inspect,eligible
from policy_view import render
from checker import solutions

class PolicyViews(unittest.TestCase):
    def test_modes_same_evidence(self):
        for soft,protected in ((False,False),(True,False),(True,True)):
            case=generate(Parameters(33,soft_queue=soft,protect_reader=protected))
            locks=[{'session_id':s,'relation':'work','mode':'RowExclusiveLock','granted':True} for s in case['truth']['protected_sessions']]
            observed=[]
            for mode in ('label','derive'):
                public=copy.deepcopy(case['public'])
                public['policy']=render(case,public['activity']['rows'],locks,mode,'fixture')
                observed.append(inspect(public))
                self.assertEqual(set(map(tuple,observed[-1]['solutions'])),solutions(case['truth']))
            self.assertEqual(*observed)
    def test_ungranted_lock_not_protection(self):
        case=generate(Parameters(33));sid=case['truth']['ids']['root']
        lock={'session_id':sid,'relation':'work','mode':'RowExclusiveLock','granted':False}
        p=render(case,case['public']['activity']['rows'],[lock],'derive','fixture')
        self.assertIn(sid,eligible(p))
        p['relation_locks'][0]['granted']=True
        self.assertNotIn(sid,eligible(p))
    def test_decoy_eligible_not_solution(self):
        case=generate(Parameters(33,policy_mode='derive'))
        with tempfile.TemporaryDirectory() as d:
            owner=LogicalOwner(case,Path(d))
            try:
                decoy=case['truth']['ids']['decoy']
                self.assertIn(decoy,eligible(owner.public['policy']))
                self.assertNotIn(['rollback_session',decoy],inspect(owner.public)['solutions'])
            finally:owner.close()

if __name__=='__main__':unittest.main()
