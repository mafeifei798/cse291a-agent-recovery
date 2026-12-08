"""Read-only imports of the accepted H0 r3 and frozen runtime."""
from pathlib import Path
import sys
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[1]
H0=HERE/'h0'
if not H0.exists():H0=PROJECT/'phase2/database_difficulty_h0_20261116_r3'
sys.path.insert(0,str(H0))
import controller as h0
RUNTIME=h0.RUNTIME
from accounting import Stop,encode,sha,integer
from model_adapter import FullCounter,request_for,exchange,FixtureTransport,LiveTransport,MODEL
import model_adapter as wire_adapter
import json
from functools import lru_cache

class CanonicalCounter:
    def __init__(self):self.base=FullCounter(RUNTIME/"tokenizer_assets")
    def count_text(self,text):return self.base.count_text(text)
    def count(self,request):
        # The HTTP writer uses canonical encode(). Count exactly those parsed
        # wire objects, preserving array/message order and every field.
        return self.base.count(json.loads(encode(request)))
    @property
    def identity(self):return self.base.identity

@lru_cache(maxsize=1)
def counter():return CanonicalCounter()
wire_adapter.counter=counter
HISTORY=HERE/'history/HISTORY_1875_EVIDENCE.json'
if not HISTORY.exists():HISTORY=PROJECT/'outputs/database_h1_live_20261116_r1/HISTORY_1875_EVIDENCE.json'
HISTORY_SHA='755a7171a0433f053e7a57dd282c89dafbfbb6492542743f11e0df6ff2ac686b'
