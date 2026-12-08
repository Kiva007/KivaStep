from datetime import datetime, timezone
from io import BytesIO
import json
import unittest
from unittest.mock import patch
from email.message import Message
from stepfun_adapter import Observation, StepPlan, amount, bucket_delta, is_peak, quota_snapshot, sse_data, tokens, quote

dt=datetime.fromisoformat
OFF=dt("2026-12-04T12:20:00+08:00")
PEAK=dt("2026-12-04T14:20:00+08:00")
USE={"prompt_tokens":17,"completion_tokens":45,"total_tokens":62,
     "prompt_tokens_details":{"cached_tokens":0},
     "completion_tokens_details":{"reasoning_tokens":0}}
REPLY={"model":"step-3.5-flash","id":"chatcmpl-fixture","usage":USE}
B={"type":"monthly","total":"8000000000","remaining":"7999999893","resets_at_ms":None,"expires_at_ms":None}

def quota(observed, buckets=(B,), state="known"):
    return {"schema_version":1,"scope":"personal_account","observed_at_ms":observed,
            "account":{"id":"NOT FOR EXTERNAL DELIVERY"},
            "quota":{"state":state,"allowed":True,"credit_buckets":list(buckets)}}

class Fake(BytesIO):
    def __init__(self,data,kind):
        super().__init__(data)
        self.headers=Message()
        self.headers["Content-Type"]=kind
        self.headers["X-Request-ID"]="debug-test"

A=Observation
class Tests(unittest.TestCase):
    def test_real_plain_pricing_fixture(self):
        self.assertEqual(quote("step-3.5-flash",tokens(USE),OFF,OFF),"106.40")

    def test_real_sse_pricing_fixture(self):
        v=dict(USE,completion_tokens=43,total_tokens=60)
        self.assertEqual(quote("step-3.5-flash",tokens(v),OFF,OFF),"102.20")

    def test_peak_boundaries_and_weekend(self):
        for clock,expected in [("08:59:59",False),("09:00:00",True),("11:59:59",True),
                               ("12:00:00",False),("13:59:59",False),("14:00:00",True),
                               ("17:59:59",True),("18:00:00",False)]:
            self.assertEqual(is_peak(dt("2026-12-04T"+clock+"+08:00")),expected)
        self.assertFalse(is_peak(dt("2026-12-05T09:00:00+08:00")))
        self.assertTrue(is_peak(dt("2026-12-04T01:00:00+00:00")))

    def test_step5_peak_rule_applies_only_to_eligible_models_and_accounts(self):
        cnt=dict(input=100,output=10,cached_input=20)
        self.assertEqual(quote("step-5",cnt,OFF,OFF,"standard"),"774.00")
        self.assertEqual(quote("step-5",cnt,PEAK,PEAK,"standard"),"1548.00")
        self.assertEqual(quote("step-5",cnt,PEAK,PEAK,"exempt"),"774.00")
        self.assertEqual(quote("step-5-preview",cnt,PEAK,PEAK,"standard","0.35"),"1534.00")
        self.assertIsNone(quote("step-5",cnt,OFF,PEAK,"standard"))
        self.assertIsNone(quote("step-5",cnt,PEAK,PEAK))
        self.assertEqual(quote("step-3.5-flash",cnt,PEAK,PEAK),"79.80")

    def test_missing_cache_amount_model_or_usage_is_not_zero(self):
        v=dict(USE,prompt_tokens_details={})
        self.assertIsNone(quote("step-5",tokens(v),OFF,OFF,"standard"))
        self.assertIsNone(quote("step-router-v1",tokens(USE),OFF,OFF))
        self.assertIsNone(tokens(dict(USE,prompt_tokens=True)))
        self.assertIsNone(tokens(dict(USE,prompt_tokens_details={"cached_tokens":18})))

    def test_cache_flat_and_nested_shapes(self):
        v={"prompt_tokens":591,"completion_tokens":120,"total_tokens":711,"cached_tokens":512}
        self.assertEqual(tokens(v)["cached_input"],512)
        self.assertEqual(quote("step-3.5-flash",tokens(v),OFF,OFF),"378.98")
        self.assertEqual(tokens(dict(v,prompt_tokens_details={"cached_tokens":512}))["cached_input"],512)
        self.assertIsNone(tokens(dict(v,prompt_tokens_details={"cached_tokens":0})))
        self.assertIsNone(tokens(dict(v,cached_tokens="512")))

    def test_quota_precision_zero_and_redaction(self):
        shot=quota_snapshot(quota(10))
        self.assertNotIn("account",shot)
        self.assertEqual(shot["buckets"][0]["total"],"8000000000")
        self.assertEqual(quota_snapshot(quota(10,[dict(B,remaining="0")]))["buckets"][0]["remaining"],"0")
        self.assertEqual(quota_snapshot(quota(10,state="unknown"))["state"],"unknown")
        for bad in (0.3,1,"1e9","-1"):
            with self.assertRaises(ValueError): amount(bad)

    def test_quota_decrease_does_not_survive_reset_or_expiry(self):
        prev=quota_snapshot(quota(10))
        self.assertEqual(bucket_delta(prev,quota_snapshot(quota(11,[dict(B,remaining="7999999790")]))),
                         [{"type":"monthly","decrease":"103"}])
        for cmp in [quota(9),quota(10),quota(11,[dict(B,total="9000000000")]),
                    quota(11,[dict(B,remaining="8000000000")]),quota(11,[B,B])]:
            self.assertIsNone(bucket_delta(prev,quota_snapshot(cmp)))
        before=quota_snapshot(quota(10,[dict(B,expires_at_ms=11)]))
        after=quota_snapshot(quota(11,[dict(B,expires_at_ms=11)]))
        self.assertIsNone(bucket_delta(before,after))

    def test_plain_live_protocol_shape(self):
        adapter=StepPlan("fixture-not-a-real-credential")
        obs=A("gateway-request","member","step-3.5-flash",OFF)
        with patch.object(adapter._opener,"open",return_value=Fake(json.dumps(REPLY).encode(),"application/json")) as p:
            with adapter.chat({"model":"step-3.5-flash"},obs) as payload:
                self.assertEqual(payload["usage"],USE)
            r=p.call_args.args[0]
            self.assertEqual(r.full_url,"https://api.stepfun.com/step_plan/v1/chat/completions")
        row=obs.row(OFF,complete=True)
        self.assertEqual(row["upstream_request_id"],"debug-test")
        self.assertEqual(row["billing_status"],"estimated")
        self.assertEqual(row["estimated_credits"],"106.40")
        self.assertIsNone(row["official_charge_credits"])

    def test_sse_done_and_usage_request(self):
        adapter=StepPlan("fixture-not-a-real-credential")
        obs=A("gw","m","step-3.5-flash",OFF)
        stream=b": heartbeat\r\n\r\ndata: "+json.dumps(REPLY).encode()+b"\r\n\r\ndata:[DONE]\r\n\r\n"
        with patch.object(adapter._opener,"open",return_value=Fake(stream,"text/event-stream; charset=utf-8")) as p:
            with adapter.chat({"model":"step-3.5-flash","stream":True},obs) as frames:
                self.assertEqual(list(frames)[-1],b"[DONE]")
            self.assertTrue(json.loads(p.call_args.args[0].data)["stream_options"]["include_usage"])
        self.assertEqual(obs.row(OFF,complete=True)["billing_status"],"estimated")

    def test_cut_after_usage_remains_pending(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        stream=b"data:"+json.dumps(REPLY).encode()+b"\n\n"
        self.assertEqual(len(list(sse_data(BytesIO(stream),obs))),1)
        row=obs.row(OFF,complete=False)
        self.assertEqual(row["billing_status"],"pending_reconciliation")
        self.assertEqual(row["estimated_credits"],"106.40")
        self.assertIsNone(row["official_charge_credits"])

    def test_done_without_usage_and_conflicting_response_identity(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        self.assertEqual(list(sse_data(BytesIO(b"data: [DONE]\n\n"),obs)),[b"[DONE]"])
        self.assertEqual(obs.row(OFF,complete=True)["billing_status"],"pending_reconciliation")
        obs.event(REPLY)
        obs.event(dict(REPLY,id="different"))
        self.assertIsNone(obs.row(OFF,complete=True)["usage_tokens"])

    @staticmethod
    def make_cumulative_sse(outputs, *, finished=True, prompt=17, cached=0):
        frames=[]
        for n in outputs:
            usage={"prompt_tokens":prompt,"completion_tokens":n,"total_tokens":prompt+n,
                   "prompt_tokens_details":{"cached_tokens":cached}}
            frame={"model":"step-3.5-flash","id":"chatcmpl-stream-fixture","usage":usage,
                   "choices":[{"delta":{"content":"fixture"}}]}
            frames.append(b"data: "+json.dumps(frame).encode()+b"\n\n")
        if finished:
            frames.append(b"data: [DONE]\n\n")
        return b"".join(frames)

    def test_cumulative_live_shape_uses_final_usage_not_sum(self):
        outputs=[*range(20),32,32]
        obs=A("gw","m","step-3.5-flash",OFF)
        events=list(sse_data(BytesIO(self.make_cumulative_sse(outputs)),obs))
        self.assertEqual(len(events),23)
        self.assertEqual(events[-1],b"[DONE]")
        row=obs.row(OFF,complete=True)
        self.assertEqual(row["usage_tokens"],dict(input=17,output=32,cached_input=0))
        self.assertEqual(row["estimated_credits"],"79.10")
        self.assertEqual(row["billing_status"],"estimated")
        self.assertIsNone(row["official_charge_credits"])

    def test_cumulative_decrease_stays_conflict_after_recovery(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        list(sse_data(BytesIO(self.make_cumulative_sse([0,12,3,32])),obs))
        row=obs.row(OFF,complete=True)
        self.assertEqual(row["billing_status"],"pending_reconciliation")
        self.assertTrue(row["usage_conflict"])
        self.assertIsNone(row["usage_tokens"])

    def test_cumulative_cut_cannot_settle_even_if_caller_marks_complete(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        list(sse_data(BytesIO(self.make_cumulative_sse([0,1,32],finished=False)),obs))
        row=obs.row(OFF,complete=True)
        self.assertEqual(row["billing_status"],"pending_reconciliation")
        self.assertEqual(row["usage_tokens"]["output"],32)
        self.assertFalse(row["completed_upstream"])

    def test_cumulative_cache_watermark_across_an_omission(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        for n, cached in [(0,640),(1,None),(2,639),(32,640)]:
            u={"prompt_tokens":708,"completion_tokens":n,"total_tokens":708+n}
            if cached is not None:u["cached_tokens"]=cached
            obs.event(dict(REPLY,usage=u),cumulative=True)
        self.assertTrue(obs.row(OFF,complete=True)["usage_conflict"])

    def test_cumulative_invalid_frame_and_nonstream_conflict_stay_pending(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        bad=dict(REPLY,usage=dict(USE,total_tokens=70))
        frames=(self.make_cumulative_sse([0,1],finished=False)+
                b"data: "+json.dumps(bad).encode()+b"\n\n"+
                self.make_cumulative_sse([32]))
        list(sse_data(BytesIO(frames),obs))
        self.assertTrue(obs.row(OFF,complete=True)["usage_conflict"])
        plain=A("gw","m","step-3.5-flash",OFF)
        plain.event(REPLY)
        plain.event(dict(REPLY,usage=dict(USE,completion_tokens=46,total_tokens=63)))
        self.assertTrue(plain.row(OFF,complete=True)["usage_conflict"])

    def test_tool_payload_is_forwarded_but_not_logged_in_billing(self):
        obs=A("gw","m","step-3.5-flash",OFF)
        payload=dict(REPLY,choices=[{"delta":{"tool_calls":[{"function":{"arguments":"do not put in ledger"}}]}}])
        out=list(sse_data(BytesIO(b"data: "+json.dumps(payload).encode()+b"\n\n"),obs))
        self.assertEqual(json.loads(out[0]),payload)
        self.assertNotIn("do not put in ledger",json.dumps(obs.row(OFF,complete=False)))

if __name__ == "__main__":
    unittest.main()
