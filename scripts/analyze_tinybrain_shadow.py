#!/usr/bin/env python3
"""Read-only aggregate audit of Harbor TinyBrain shadow schema v2.

Never outputs request, generation, decision, provider, model, key identifiers,
or raw records. No networking, no dispatch, no model training. Scope labels are
fixed to the four current source literals. This is descriptive selected-route
evidence; unattempted alternatives have no outcome and cannot be scored.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
import math
import re
import sys
import uuid

SCOPES = ("adaptive_plan", "standard_stream_plan", "provider_batch", "generic_provider_batch")
MAX_CANDIDATES = 128
MAX_ATTEMPTS = 64
MAX_LINE_BYTES = 1024 * 1024
DEFAULT_MAX_ROWS = 50000
MAX_ROWS_CAP = 250000
DEFAULT_MAX_INPUT_BYTES = 256 * 1024 * 1024
MAX_INPUT_BYTES_CAP = DEFAULT_MAX_INPUT_BYTES
KEY_ID = re.compile(r"tb-[0-9a-f]{16}\Z")
FIELDS = {"schema_version","generation","decision_id","score_capture_us","request_id","ts","candidate_scope",
          "candidates","model_pick","model_pick_index","actual_pick","actual_route","actual_candidate_index","attempts"}
ROUTE_FIELDS = {"provider","model","key_id"}

class Invalid(Exception):
    pass

def require(ok, category):
    if not ok:
        raise Invalid(category)

def strict_pairs(pairs):
    obj = {}
    for k,v in pairs:
        if k in obj:
            raise Invalid("duplicate_json_field")
        obj[k] = v
    return obj

def invalid_constant(_):
    raise Invalid("nonfinite_json_constant")

def require_dict(o, fields, category):
    require(type(o) is dict and set(o) == fields, category)

def valid_uint(v, limit=2**64-1):
    return type(v) is int and 0 <= v <= limit

def num(v):
    return type(v) in (int,float) and math.isfinite(v)

def valid_text(s, max_bytes):
    if type(s) is not str or not s:
        return False
    try:
        return len(s.encode("utf-8")) <= max_bytes
    except UnicodeError:
        return False

def valid_uuid(v):
    if type(v) is not str or len(v)!=36:
        return False
    try:
        return str(uuid.UUID(v)) == v
    except (ValueError, AttributeError):
        return False

def identity(obj):
    require(type(obj) is dict and valid_uuid(obj.get("generation")) and valid_uuid(obj.get("decision_id")), "identity")
    return (obj["generation"], obj["decision_id"])

def route(o):
    require(valid_text(o["provider"],128) and valid_text(o["model"],512)
            and type(o["key_id"]) is str and KEY_ID.fullmatch(o["key_id"]) is not None,
            "route_identity")
    return (o["provider"],o["model"],o["key_id"])

def checked_score(v):
    require(num(v) and 0.0 <= v <= 1.0, "score")
    return float(v)

def outcome(v):
    require(v is None or type(v) is bool,"attempt_outcome")
    return "unknown" if v is None else ("observed_success" if v else "observed_failure")

def validate(o):
    require_dict(o,FIELDS,"record_fields")
    require(type(o["schema_version"]) is int and o["schema_version"]==2,"schema")
    require(o["candidate_scope"] in SCOPES, "scope")
    require(valid_uint(o["score_capture_us"]),"capture_time")
    require(valid_text(o["request_id"],2048),"request_id")
    try:
        require(type(o["ts"]) is str and len(o["ts"])<=64,"timestamp")
        stamp = datetime.fromisoformat(o["ts"].replace("Z","+00:00"))
        require(stamp.utcoffset() is not None and stamp.utcoffset().total_seconds()==0,"timestamp")
    except (ValueError,OverflowError):
        raise Invalid("timestamp")
    c = o["candidates"]; a = o["attempts"]
    require(type(c) is list and 1<=len(c)<=MAX_CANDIDATES,"candidate_cap_or_empty")
    require(type(a) is list and 1<=len(a)<=MAX_ATTEMPTS,"attempt_cap_or_empty")
    candidates=[]
    for x in c:
        require_dict(x,ROUTE_FIELDS|{"mlp_score","blend_score","cold_start"},"candidate_fields")
        checked_score(x["mlp_score"])
        require(type(x["cold_start"]) is bool,"cold_start")
        candidates.append((route(x),checked_score(x["blend_score"]),x["cold_start"]))
    selected=o["model_pick_index"]
    require(valid_uint(selected,len(candidates)-1),"model_pick_index")
    expected_best=max(range(len(candidates)),key=lambda i:candidates[i][1])
    require(selected==expected_best,"model_pick_not_first_max")
    predicted=candidates[selected][0]
    require(o["model_pick"]==predicted[2],"model_pick_key_mismatch")
    ar=o["actual_route"]
    require_dict(ar,ROUTE_FIELDS,"actual_route_fields")
    actual=route(ar)
    require(o["actual_pick"]==actual[2],"actual_pick_key_mismatch")
    matches=[i for i,x in enumerate(candidates) if x[0]==actual]
    idx=o["actual_candidate_index"]
    if len(matches)==1:
        require(valid_uint(idx,len(candidates)-1) and idx==matches[0],"actual_index_mismatch")
    else:
        require(idx is None,"ambiguous_actual_index")
    attempts=[]
    for i,x in enumerate(a):
        require_dict(x,ROUTE_FIELDS|{"attempt_index","dispatch_id","success","headers_ms","attempt_elapsed_ms"},"attempt_fields")
        require(type(x["attempt_index"]) is int and x["attempt_index"]==i
                and type(x["dispatch_id"]) is int and x["dispatch_id"]==i+1,"attempt_sequence")
        require(num(x["attempt_elapsed_ms"]) and x["attempt_elapsed_ms"]>=0,"attempt_time")
        require(x["headers_ms"] is None or (num(x["headers_ms"]) and x["headers_ms"]>=0),"headers_time")
        attempts.append((route(x),outcome(x["success"])))
    require(attempts[0][0]==actual,"first_attempt_route_mismatch")
    duplicate_pick=sum(x[0]==predicted for x in candidates)>1
    # Do not join across generations; comparison is within this record only.
    if not matches:
        relation="actual_absent"
    elif len(matches)>1:
        relation="actual_ambiguous"
    elif duplicate_pick:
        relation="model_pick_ambiguous"
    elif actual==predicted:
        relation="same_route_unique"
    else:
        relation="different_route_unique"
    record={
      "scope":o["candidate_scope"],"capture_us":o["score_capture_us"],
      "num_candidates":len(candidates),"num_attempts":len(attempts),
      "duplicate_candidate_tuple":len({x[0] for x in candidates})<len(candidates),
      "relation":relation,"first_outcome":attempts[0][1],
      "attempt_outcomes":[x[1] for x in attempts],
      "actual_score":candidates[idx][1] if len(matches)==1 else None,
      "actual_cold":candidates[idx][2] if len(matches)==1 else None,
      "model_cold":candidates[selected][2],
      "later_model_outcomes":[x[1] for x in attempts[1:] if x[0]==predicted]
          if relation=="different_route_unique" else None
    }
    # No identifiers retained in record results. Only generation/decision identity
    # stays in a separate bounded dedup map until aggregating.
    return record

def parser(line):
    return json.loads(line.decode("utf-8"),object_pairs_hook=strict_pairs,parse_constant=invalid_constant)

class Audit:
    def __init__(self,max_rows,max_bytes=DEFAULT_MAX_INPUT_BYTES,*,line_bytes=MAX_LINE_BYTES):
        require(valid_uint(max_bytes,MAX_INPUT_BYTES_CAP) and max_bytes>0,"invalid_input_byte_limit")
        # Smaller internal line_bytes is a test seam; not a public CLI setting.
        require(valid_uint(line_bytes,MAX_LINE_BYTES) and line_bytes>0,"invalid_line_limit")
        self.max_rows=max_rows
        self.max_bytes=max_bytes
        self.line_bytes=line_bytes
        self.input_bytes=0
        self.count=Counter()
        self.errors=Counter()
        self.seen={}
        self.dupes=set()
        self.gens=set()

    def line(self,raw):
        self.count["physical_lines"]+=1
        require(self.count["physical_lines"]<=self.max_rows,"input_row_limit_exceeded")
        if raw is None:
            self.errors["oversize_line"]+=1
            return
        if not raw.strip():
            self.count["blank_lines"]+=1
            return
        try:
            obj=parser(raw)
        except Invalid as e:
            self.errors[str(e)]+=1
            return
        except (ValueError,UnicodeError,RecursionError):
            self.errors["malformed_or_truncated_json"]+=1
            return
        if type(obj) is not dict or type(obj.get("schema_version")) is not int or obj.get("schema_version")!=2:
            self.errors["unsupported_schema"]+=1
            return
        self.count["schema2_rows"]+=1
        try:
            key=identity(obj)
        except Invalid as e:
            self.errors[str(e)]+=1
            return
        self.gens.add(key[0])
        repeated=key in self.seen
        if repeated:
            self.count["duplicate_identity_extra_rows"]+=1
            self.dupes.add(key)
        try:
            record=validate(obj)
            self.count["well_formed_schema2_rows"]+=1
        except Invalid as e:
            record=None
            self.errors[str(e)]+=1
        except (ValueError,TypeError,OverflowError,KeyError,RecursionError):
            record=None
            self.errors["malformed_schema2"]+=1
        # Exclude the entire duplicated identity, including an otherwise valid
        # first copy. Never dedup by bare request or key_id.
        if repeated:
            self.seen[key]=None
        else:
            self.seen[key]=record

    def read_chunk(self,stream):
        # Bound every read, including oversized-line draining and subsequent
        # files. The one-byte sentinel distinguishes exact-limit EOF from
        # additional input; any over-limit chunk aborts, never gets parsed.
        remaining=self.max_bytes-self.input_bytes
        chunk=stream.readline(min(self.line_bytes+1,remaining+1))
        self.input_bytes+=len(chunk)
        require(self.input_bytes<=self.max_bytes,"input_byte_limit_exceeded")
        return chunk

    def stream(self,stream):
        while True:
            chunk=self.read_chunk(stream)
            if not chunk:break
            if len(chunk)>self.line_bytes:
                while not chunk.endswith(b"\n"):
                    chunk=self.read_chunk(stream)
                    if not chunk:break
                self.line(None)
            elif not chunk.endswith(b"\n"):
                # Writer always appends LF; a valid-looking last JSON object
                # without LF can still be a partially flushed batch.
                self.count["physical_lines"]+=1
                require(self.count["physical_lines"]<=self.max_rows,"input_row_limit_exceeded")
                self.errors["unterminated_line"]+=1
            else:
                self.line(chunk)

    def report(self):
        rows=[x for x in self.seen.values() if x is not None]
        return {
          "status":"descriptive_shadow_only",
          "schema":2,
          "input_quality":{**dict(sorted(self.count.items())),
            "input_bytes_read":self.input_bytes,"input_byte_limit":self.max_bytes,
            "generations_seen":len(self.gens),
            "duplicate_decision_identities_excluded":len(self.dupes),
            "malformed_or_unsupported_counts":dict(sorted(self.errors.items())),
            "usable_unique_records":len(rows)},
          "scope_reports":{scope:summarize([x for x in rows if x["scope"]==scope]) for scope in SCOPES},
          "coverage_and_limits":{
            "captured_records_are_selected_not_all_requests":True,
            "coverage_denominator":None,
            "drop_totals_in_jsonl":False,
            "candidate_cap":MAX_CANDIDATES,"attempt_cap":MAX_ATTEMPTS,
            "candidate_snapshot_is_not_proof_of_later_dispatch_eligibility":True,
            "unknown_attempt_outcomes_are_not_failures":True,
            "capture_time_excludes_caller_prebuilt_vector_and_rest_of_request":True,
            "scope_snapshots_have_different_candidate_sets":True,
            "reported_input_tokens":False,"reported_output_tokens":False,
            "client_final_success_or_quality":False,"first_token_latency":False,
            "no_counterfactual_route_performance_or_cost_claim":True,
            "missing_evidence":["gateway request/observation denominator by process generation and scope",
              "TinyBrain drop warnings with final per-generation log_drops/state_drops/capture_limit_drops (absence of warnings is not proof of zero)",
              "actual per-attempt reported token usage and outcome linkage if authorized",
              "client task quality and route eligibility at actual dispatch",
              "controlled exploration/randomized comparison would be required for causal policy benefit; not performed"]
          }
        }

def counts(values):
    c=Counter(values)
    return {k:c[k] for k in ("observed_success","observed_failure","unknown")}

def distribution(xs):
    if not xs:return {"n":0,"p50":None,"p95":None,"max":None}
    y=sorted(xs)
    nearest=lambda q:y[max(0,math.ceil(q*len(y))-1)]
    return {"n":len(y),"p50":nearest(.5),"p95":nearest(.95),"max":y[-1]}

def observed_rate(values):
    c=counts(values); n=c["observed_success"]+c["observed_failure"]
    # Fraction of known selected-route outcomes only. Do not imply independent
    # Bernoulli sampling or population confidence intervals for correlated traces.
    return {**c,"known_denominator":n,
       "observed_success_fraction":c["observed_success"]/n if n else None}

def summarize(rows):
    relation_names=("same_route_unique","different_route_unique","actual_absent","actual_ambiguous","model_pick_ambiguous")
    groups={k:[r for r in rows if r["relation"]==k] for k in relation_names}
    disagreements=groups["different_route_unique"]
    later=[r["later_model_outcomes"] for r in disagreements]
    same=groups["same_route_unique"]; comparable=len(same)+len(disagreements)
    # Outcome observed on a later fallback does not answer what would have
    # happened if it had gone first. Never treat an unattempted route as success/failure.
    score_groups={}
    for warm in ("cold","warm"):
        for i in range(5):
            subset=[r for r in rows if r["actual_score"] is not None
                     and ("cold" if r["actual_cold"] else "warm")==warm
                     and min(4,int(r["actual_score"]*5))==i]
            score_groups[f"{warm}_band_{i}"]=observed_rate([r["first_outcome"] for r in subset])
    return {
      "usable_records":len(rows),
      "capture_time_us":distribution([r["capture_us"] for r in rows]),
      "candidate_count":distribution([r["num_candidates"] for r in rows]),
      "attempt_count":distribution([r["num_attempts"] for r in rows]),
      "at_candidate_cap":sum(r["num_candidates"]==MAX_CANDIDATES for r in rows),
      "at_attempt_cap":sum(r["num_attempts"]==MAX_ATTEMPTS for r in rows),
      "records_with_duplicate_candidate_tuples":sum(r["duplicate_candidate_tuple"] for r in rows),
      "relation_counts":{k:len(v) for k,v in groups.items()},
      "unique_relation_denominator":comparable,
      "unique_route_agreement_fraction":len(same)/comparable if comparable else None,
      "first_actual_attempt_outcome_by_relation":{k:observed_rate([r["first_outcome"] for r in v]) for k,v in groups.items()},
      "all_logged_attempt_outcomes":counts([x for r in rows for x in r["attempt_outcomes"]]),
      "records_with_any_logged_success":sum("observed_success" in r["attempt_outcomes"] for r in rows),
      "different_route_shadow_pick_later_observation":{
        "denominator":len(disagreements),"never_attempted":sum(not a for a in later),
        "attempted_later":sum(bool(a) for a in later),
        "first_matching_later_attempt_outcome_only":counts([a[0] for a in later if a]),
        "all_matching_later_attempt_outcomes":counts([x for a in later for x in a]),
        "not_a_first_dispatch_counterfactual":True},
      "shadow_model_pick_cold_count":sum(r["model_cold"] for r in rows),
      "actual_unique_tuple_cold_count":sum(r["actual_cold"] is True for r in rows),
      "actual_unique_tuple_warm_count":sum(r["actual_cold"] is False for r in rows),
      "actual_unique_tuple_score_missing":sum(r["actual_score"] is None for r in rows),
      "blend_score_first_actual_outcomes_by_cold_warm_band":{
        "band_definition":"0=[0,0.2), 1=[0.2,0.4), 2=[0.4,0.6), 3=[0.6,0.8), 4=[0.8,1]; score is not asserted calibrated",
        "scope":"only exact unique actual route, observed outcomes; association not model policy improvement",
        "bands":score_groups}
    }

def self_test():
    # Deliberately share masked key across two DISTINCT routes. Whole tuple,
    # never bare key equality, controls agreement and actual later observations.
    uid=lambda n:str(uuid.UUID(int=n,version=4))
    secret_a={"provider":"PRIVATE_PROVIDER","model":"PRIVATE_MODEL_A","key_id":"tb-0123456789abcdef"}
    secret_b={**secret_a,"model":"PRIVATE_MODEL_B"}
    secret_c={**secret_a,"provider":"PRIVATE_PROVIDER_OTHER","key_id":"tb-1111111111111111"}
    def record(d, routes, actual, idx, attempts, *, gen=1, scope="adaptive_plan", model_idx=0):
        return dict(schema_version=2,generation=uid(gen),decision_id=uid(d),score_capture_us=100+d,request_id="PRIVATE_REQUEST",
              ts="2026-12-23T12:00:00Z",candidate_scope=scope,
              candidates=[dict(**r,mlp_score=.5,blend_score=.8 if i==model_idx else .3,cold_start=i==0) for i,r in enumerate(routes)],
              model_pick=routes[model_idx]["key_id"],model_pick_index=model_idx,
              actual_pick=actual["key_id"],actual_route=actual,actual_candidate_index=idx,
              attempts=[dict(**r,attempt_index=i,dispatch_id=i+1,success=v,headers_ms=None,attempt_elapsed_ms=20.0)
                        for i,(r,v) in enumerate(attempts)])
    # Rust reverse iteration + max_by keeps the first candidate on equal scores.
    tie=record(40,[secret_a,secret_b],secret_a,0,[(secret_a,True)])
    tie["candidates"][1]["blend_score"]=tie["candidates"][0]["blend_score"]
    assert validate(tie)["relation"]=="same_route_unique"
    tie["model_pick_index"]=1;tie["model_pick"]=secret_b["key_id"]
    try:validate(tie)
    except Invalid as e:assert str(e)=="model_pick_not_first_max"
    else:raise AssertionError("tie rule incorrect")
    a=Audit(500)
    def add(o):a.line(json.dumps(o,ensure_ascii=True).encode()+b"\n")
    add(record(1,[secret_a,secret_b],secret_a,0,[(secret_a,True)]))
    add(record(2,[secret_a,secret_b],secret_b,1,[(secret_b,False),(secret_a,True),(secret_a,None)]))
    add(record(3,[secret_a,secret_b],secret_b,1,[(secret_b,None),(secret_c,True)]))
    add(record(4,[secret_a,secret_a],secret_a,None,[(secret_a,True)]))
    add(record(5,[secret_a],secret_b,None,[(secret_b,False)]))
    add(record(6,[secret_a,secret_a,secret_b],secret_b,2,[(secret_b,True),(secret_a,True)]))
    add(record(7,[secret_b],secret_b,0,[(secret_b,False)],scope="provider_batch"))
    # Same decision UUID in another generation is legitimate; another duplicate
    # of an identical complete identity is quarantined entirely.
    add(record(1,[secret_a],secret_a,0,[(secret_a,None)],gen=2,scope="standard_stream_plan"))
    dup=record(8,[secret_a],secret_a,0,[(secret_a,True)])
    add(dup);add(dup)
    bad=record(9,[secret_a],secret_a,0,[(secret_a,True)]);bad["actual_candidate_index"]=None;add(bad)
    bad=record(10,[secret_a],secret_a,0,[(secret_b,True)]);add(bad)
    bad=record(11,[secret_a,secret_b],secret_b,1,[(secret_b,True)]);bad["candidates"][1]["blend_score"]=.99;add(bad)
    bad=record(12,[secret_a],secret_a,0,[(secret_a,True)]);bad["attempts"][0]["success"]=1;add(bad)
    bad=record(13,[secret_a],secret_a,0,[(secret_a,True)]);bad["candidates"]*=129;add(bad)
    bad=record(14,[secret_a],secret_a,0,[(secret_a,True)]*65);add(bad)
    bad=record(15,[secret_a],secret_a,0,[(secret_a,True)]);bad["attempts"][0]["dispatch_id"]=2;add(bad)
    add({"schema_version":1})
    a.line(b'{"schema_version":2,"schema_version":2}')
    a.line(b'{"schema_version":2')
    a.line(None)
    a.line(b"\n")
    # Invalid schema2 identity duplicate must quarantine valid copy too.
    good=record(16,[secret_a],secret_a,0,[(secret_a,True)]);add(good)
    bad=dict(good);bad["actual_pick"]="wrong";add(bad)
    # A max-size but valid record is retained, not mistaken for truncation.
    add(record(17,[secret_a]+[dict(secret_b,model="m"+str(i)) for i in range(127)],secret_a,0,
               [(secret_a,False)]*63+[(secret_a,None)],scope="generic_provider_batch"))
    report=a.report();ad=report["scope_reports"]["adaptive_plan"]
    assert report["input_quality"]["usable_unique_records"]==9
    assert report["input_quality"]["duplicate_decision_identities_excluded"]==2
    assert ad["usable_records"]==6 and ad["relation_counts"]=={
        "same_route_unique":1,"different_route_unique":2,"actual_absent":1,"actual_ambiguous":1,"model_pick_ambiguous":1}
    assert ad["unique_relation_denominator"]==3 and abs(ad["unique_route_agreement_fraction"]-1/3)<1e-12
    z=ad["different_route_shadow_pick_later_observation"]
    assert z["never_attempted"]==1 and z["attempted_later"]==1
    assert z["first_matching_later_attempt_outcome_only"]=={"observed_success":1,"observed_failure":0,"unknown":0}
    assert z["all_matching_later_attempt_outcomes"]=={"observed_success":1,"observed_failure":0,"unknown":1}
    assert ad["first_actual_attempt_outcome_by_relation"]["different_route_unique"]["known_denominator"]==1
    assert report["scope_reports"]["generic_provider_batch"]["at_candidate_cap"]==1
    assert report["scope_reports"]["generic_provider_batch"]["at_attempt_cap"]==1
    assert report["scope_reports"]["standard_stream_plan"]["all_logged_attempt_outcomes"]["unknown"]==1
    err=report["input_quality"]["malformed_or_unsupported_counts"]
    for k in ("actual_index_mismatch","first_attempt_route_mismatch","model_pick_not_first_max","attempt_outcome",
              "candidate_cap_or_empty","attempt_cap_or_empty","attempt_sequence","unsupported_schema",
              "duplicate_json_field","malformed_or_truncated_json","oversize_line","actual_pick_key_mismatch"):
        assert err[k]==1,k
    msg=json.dumps(report,sort_keys=True)
    for private in ("PRIVATE_PROVIDER","PRIVATE_MODEL","PRIVATE_REQUEST",secret_a["key_id"],uid(1),uid(2)):
        assert private not in msg
    # Real bounded stream framing: oversized line consumes to newline, then
    # correct next line; input budget fails closed, not a misleading partial report.
    import io
    b=Audit(3);b.stream(io.BytesIO(b"x"*(MAX_LINE_BYTES+3)+b"\n"+json.dumps(record(1,[secret_a],secret_a,0,[(secret_a,True)])).encode()+b"\n"))
    assert b.report()["input_quality"]["usable_unique_records"]==1 and b.errors["oversize_line"]==1
    c=Audit(2);c.stream(io.BytesIO(json.dumps(record(1,[secret_a],secret_a,0,[(secret_a,True)])).encode()))
    assert c.errors["unterminated_line"]==1 and c.report()["input_quality"]["usable_unique_records"]==0
    c=Audit(1);c.line(b"\n")
    try:c.line(b"\n")
    except Invalid as e:assert str(e)=="input_row_limit_exceeded"
    else:raise AssertionError("row limit did not fail closed")
    # Cumulative cap covers ordinary rows, oversized-line draining, and all
    # selected files. Tiny internal line cap avoids allocating huge fixtures.
    bounded=Audit(10,12,line_bytes=4)
    try:bounded.stream(io.BytesIO(b"x"*13))
    except Invalid as e:assert str(e)=="input_byte_limit_exceeded" and bounded.input_bytes==13
    else:raise AssertionError("oversized-line drain bypassed byte cap")
    bounded=Audit(10,3)
    bounded.stream(io.BytesIO(b"\n\n"))
    bounded.stream(io.BytesIO(b"\n"))
    assert bounded.input_bytes==3 and bounded.report()["input_quality"]["input_bytes_read"]==3
    bounded.stream(io.BytesIO(b"")) # exact limit plus EOF succeeds
    try:bounded.stream(io.BytesIO(b"\n"))
    except Invalid as e:assert str(e)=="input_byte_limit_exceeded" and bounded.input_bytes==4
    else:raise AssertionError("additional file bypassed byte cap")
    bounded=Audit(10,5,line_bytes=4)
    bounded.stream(io.BytesIO(b"xxxxx"))
    assert bounded.errors["oversize_line"]==1 and bounded.input_bytes==5
    print(json.dumps({"self_test":"PASS","usable_unique_records":9,"adaptive_unique_comparable":3,
                      "different_route_never_attempted":1,"different_route_attempted_later":1,
                      "duplicate_identities_quarantined":2,"reject_categories":len(err),
                      "bounded_framing_and_privacy":"PASS","cumulative_input_byte_cap":"PASS"},sort_keys=True))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--self-test",action="store_true")
    p.add_argument("--max-rows",type=int,default=DEFAULT_MAX_ROWS)
    p.add_argument("--max-bytes",type=int,default=DEFAULT_MAX_INPUT_BYTES,
                   help="cumulative input limit across selected files (maximum 256 MiB)")
    p.add_argument("files",nargs="*")
    args=p.parse_args()
    if args.self_test:
        if args.files: p.error("self-test requires no files")
        self_test();return 0
    if not(args.files and 1<=args.max_rows<=MAX_ROWS_CAP and 1<=args.max_bytes<=MAX_INPUT_BYTES_CAP):
        p.error("provide explicitly selected JSONL file(s), and row/byte limits within bounds")
    audit=Audit(args.max_rows,args.max_bytes)
    try:
        for fn in args.files:
            with open(fn,"rb") as stream:
                audit.stream(stream)
    except Invalid as e:
        print(json.dumps({"status":"aborted","reason":str(e),"no_partial_report":True}))
        return 2
    except OSError:
        print(json.dumps({"status":"aborted","reason":"input_read_error","no_partial_report":True}))
        return 2
    print(json.dumps(audit.report(),sort_keys=True,indent=2))
    return 0

if __name__=="__main__":
    sys.exit(main())
