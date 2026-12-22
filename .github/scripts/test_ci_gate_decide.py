import importlib.util
import json
import pathlib
import tempfile
import unittest
import sys
from unittest.mock import patch

FILE=pathlib.Path(__file__).with_name("ci_gate_decide.py")
spec=importlib.util.spec_from_file_location("ci_gate_decide",FILE); gate=importlib.util.module_from_spec(spec); spec.loader.exec_module(gate)
SHA="a"*40
MODULE=gate.MODULE
GOOD={"plan":"success","checks":"success"}
FULL_PACKAGES=[MODULE+"/internal/agent",MODULE+"/internal/agent/tools/hooks",MODULE+"/internal/store/db"]

class DecideTests(unittest.TestCase):
    def args(self,**kw):
        d=dict(event_name="pull_request",base_ref="feature",labels=[],mode="tier1",needed_job_results=dict(GOOD),validated_sha=SHA,current_sha=SHA,validated_base_sha=SHA,current_base_sha=SHA,expected_jobs=list(GOOD)); d.update(kw); return d
    def test_transition_table(self):
        # Revert-check (exact-full contract): ci_gate_decide.py decide() — the
        # removed `main_push requires full` rule (block between the main_pr
        # label check and the PR SHA checks before the cipolicy2 edit). A
        # plain push to main with a tier1 plan now passes; re-adding the
        # main-push force-full rule ("push main tier1" -> fail) or breaking
        # the PR-label rule fails this table.
        cases=[("task tier1",{},"pass"),("main unlabeled tier1",dict(base_ref="main"),"pass"),("main labeled full",dict(base_ref="main",labels=["full-ci"],mode="full"),"pass"),("main labeled tier1",dict(base_ref="main",labels=["full-ci"]),"fail"),("push main tier1",dict(event_name="push",base_ref="main",mode="tier1"),"pass"),("push main full",dict(event_name="push",base_ref="main",mode="full"),"pass"),("stale head",dict(current_sha="b"*40),"fail"),("stale base",dict(current_base_sha="b"*40),"fail"),("empty expected",dict(expected_jobs=[]),"fail"),("bad mode",dict(mode="invalid"),"fail"),("needed job skipped",dict(needed_job_results={"plan":"success","checks":"skipped"}),"fail"),("draft labeled full",dict(base_ref="main",labels=["full-ci"],mode="full",draft=True),"pass"),("draft without label",dict(base_ref="main",draft=True),"pass"),("unrelated label event",dict(base_ref="main",event_action="labeled",event_label="bug",expected_jobs=[]),"pass")]
        for name,changes,want in cases:
            with self.subTest(name=name): self.assertEqual(gate.decide(**self.args(**changes))["verdict"],want)
    def test_exact_red_reason_and_stale_revision(self):
        self.assertEqual(gate.decide(**self.args(base_ref="main",labels=["full-ci"]))["reason"],gate.NO_FULL)
        self.assertEqual(gate.decide(**self.args(base_ref="main"))["reason"],"Tier 1 validation passed.")
        self.assertEqual(gate.decide(**self.args(base_ref="main",mode="full"))["reason"],"Full validation passed.")
        self.assertIn("stale revision",gate.decide(**self.args(current_sha="b"*40))["reason"])
    def test_unrelated_label_ignored_even_with_invalid_plan(self):
        r=gate.decide("pull_request","main",[],"bad",{},None,None,expected_jobs=[],plan_valid=False,event_action="unlabeled",event_label="bug")
        self.assertEqual(r["verdict"],"pass"); self.assertIn("Ignored unrelated",r["reason"])

class ExplicitFullTriggerTests(unittest.TestCase):
    # Revert-check (exact-full contract): the explicit triggers live in
    # ci.yml's `choose validation lane` step (full-ci label on main-bound PRs
    # and workflow_dispatch full=true -> --force-full) and in
    # ci_gate_decide.py promote_plan(force_full=True), which expands the plan
    # to the full per-OS inventory with native_required=true. Positive:
    # force_full promotes a tier1 plan to full with full coverage flags.
    # Negative: without force_full and with a tier1 plan, no promotion --
    # explicit triggers only.
    def test_force_full_promotes_tier1_plan_to_full_inventory(self):
        import tomllib
        policy_path=pathlib.Path(__file__).resolve().parents[1]/"ci-policy.toml"
        with open(policy_path,"rb") as f: policy=tomllib.load(f)
        plan={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":False},"head":SHA,"base":SHA}
        graphs={}
        for os_name in gate.OS_NAMES:
            graphs[os_name]=type("G",(),{"packages":{p:{"owner":p} for p in FULL_PACKAGES}})()
        out=gate.promote_plan(plan,graphs,policy,True)
        self.assertEqual(out["mode"],"full")
        self.assertTrue(out["native_required"]["required"])
        for os_name in gate.OS_NAMES:
            self.assertEqual([x["package"] for x in out["per_os"][os_name]],FULL_PACKAGES)
        plan2={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":False},"head":SHA,"base":SHA}
        out2=gate.promote_plan(plan2,graphs,policy,False)
        self.assertEqual(out2["mode"],"tier1")

    # Revert-check (exact-full contract): ci.yml's `choose validation lane`
    # step (id: lane) — the workflow_dispatch arm of the force_full
    # condition. Removing the `{ [ "$EVENT" = workflow_dispatch ] &&
    # [ "$DISPATCH_FULL" = true ]; }` arm (or the DISPATCH_FULL: inputs.full
    # env wiring that feeds it) fails here; force_full would then never be
    # true on a manual run with full=true, so promote_plan(force_full=True)
    # becomes unreachable from the workflow.
    def test_workflow_dispatch_full_true_sets_force_full_in_lane_step(self):
        ci=(pathlib.Path(__file__).resolve().parents[1]/"workflows"/"ci.yml").read_text(encoding="utf-8")
        self.assertIn("- name: choose validation lane",ci)
        self.assertIn("DISPATCH_FULL: ${{ inputs.full }}",ci)
        self.assertIn('{ [ "$EVENT" = workflow_dispatch ] && [ "$DISPATCH_FULL" = true ]; }',ci)

    # Revert-check (exact-full contract): ci_gate_decide.py decide() retains
    # the PR full-ci label rule (`main_pr and FULL_LABEL in labels and mode
    # != "full"` -> NO_FULL). A main PR claiming full without the label
    # still fails with the exact NO_FULL reason; deleting the rule fails
    # this test. The workflow_dispatch full trigger is exercised in ci.yml's
    # lane step; the CI: full commit directive route was REMOVED (the
    # commit_requests_full helper no longer exists in ci_gate_decide.py).
    def test_full_ci_label_remains_required_for_full_main_pr(self):
        args=dict(event_name="pull_request",base_ref="main",labels=["full-ci"],mode="tier1",needed_job_results=dict(GOOD),validated_sha=SHA,current_sha=SHA,validated_base_sha=SHA,current_base_sha=SHA,expected_jobs=list(GOOD))
        r=gate.decide(**args)
        self.assertEqual(r["verdict"],"fail"); self.assertEqual(r["reason"],gate.NO_FULL)
        args["mode"]="full"
        r=gate.decide(**args)
        self.assertEqual(r["verdict"],"pass")

    def test_commit_directive_helpers_are_gone(self):
        self.assertFalse(hasattr(gate,"commit_requests_full"))
        self.assertFalse(hasattr(gate,"full_directive_cli"))


class JobPlanTests(unittest.TestCase):
    def test_exact_full_leaf_inventory(self):
        p={"mode":"full"}; outputs={k:True for k in ("ubuntu_needed","macos_needed","windows_needed","agent_selected","race_needed","web_changed","security_full","security_actions","security_deps")}
        jobs,not_run=gate.expected_jobs(p,outputs)
        expected=["plan","checks","web","web-e2e","tests / test-ubuntu","tests / agent-ubuntu","tests / race-ubuntu","tests / test-native (macos-latest)","tests / windows-full-shards / plan-shards",*[f"tests / windows-full-shards / windows-shard ({x})" for x in "ABCD"],"tests / windows-full-shards / windows-agent","tests / windows-full-shards / shards-summary","security / codeql-go","security / codeql-actions","security / govulncheck","security / grype"]
        self.assertEqual(jobs,expected); self.assertFalse(any("windows-latest" in x["job"] for x in not_run))
    def test_native_required_prepare_cli_exports_both_lanes(self):
        plan={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":True},"head":SHA,"base":SHA}
        with tempfile.TemporaryDirectory() as td:
            pp=pathlib.Path(td)/"p.json"; out=pathlib.Path(td)/"out.json"; pp.write_text(json.dumps(plan)); args=type("A",(),{"plan":str(pp),"graph_dir":td,"force_full":False,"policy":str(pathlib.Path(td)/"policy"),"base":SHA,"head":SHA,"output":str(out)})()
            with patch.object(gate.subprocess,"run",return_value=type("R",(),{"stdout":b""})()),patch.dict("os.environ",{},clear=True),patch.object(gate,"MACOS_LANE_ENABLED",True): gate.prepare_cli(args)
            result=json.loads(out.read_text())
            self.assertEqual(result["expected_outputs"]["mode"],"tier1"); self.assertTrue(result["expected_outputs"]["macos_needed"]); self.assertTrue(result["expected_outputs"]["windows_needed"])
    def test_macos_lane_is_off_by_default(self):
        self.assertFalse(gate.MACOS_LANE_ENABLED)
    def test_prepare_cli_skips_macos_when_lane_off(self):
        for plan_mode,native in (("tier1",True),("tier1",False)):
            plan={"schema_version":1,"mode":plan_mode,"per_os":{"linux":[],"darwin":[{"package":MODULE+"/internal/store/db"}],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":native},"head":SHA,"base":SHA}
            with tempfile.TemporaryDirectory() as td:
                pp=pathlib.Path(td)/"p.json"; out=pathlib.Path(td)/"out.json"; pp.write_text(json.dumps(plan)); args=type("A",(),{"plan":str(pp),"graph_dir":td,"force_full":False,"policy":str(pathlib.Path(td)/"policy"),"base":SHA,"head":SHA,"output":str(out)})()
                with patch.object(gate.subprocess,"run",return_value=type("R",(),{"stdout":b""})()),patch.dict("os.environ",{},clear=True),patch.object(gate,"MACOS_LANE_ENABLED",False): gate.prepare_cli(args)
                result=json.loads(out.read_text())
                self.assertFalse(result["expected_outputs"]["macos_needed"],native)
                self.assertEqual(result["expected_outputs"]["windows_needed"],native or bool(plan["per_os"]["windows"]))
    def test_full_mode_without_macos_lane_expects_no_macos_job(self):
        outputs={k:True for k in ("ubuntu_needed","windows_needed","agent_selected","race_needed","web_changed","security_full","security_actions","security_deps")}; outputs["macos_needed"]=False
        with patch.object(gate,"MACOS_LANE_ENABLED",False):
            jobs,not_run=gate.expected_jobs({"mode":"full"},outputs)
        self.assertNotIn("tests / test-native (macos-latest)",jobs)
        self.assertTrue(any(x["job"]=="tests / test-native (macos-latest)" for x in not_run))
        with patch.object(gate,"MACOS_LANE_ENABLED",True),self.assertRaises(ValueError): gate.expected_jobs({"mode":"full"},outputs)
    def test_workflows_do_not_hardcode_macos_while_lane_off(self):
        root=pathlib.Path(__file__).resolve().parents[1]/"workflows"
        for name,needle in (("ci.yml","os: [macos-latest"),("ktav-purity.yml","macos-latest, windows-latest"),("ktav-purity.yml","- os: macos-latest")):
            self.assertNotIn(needle,(root/name).read_text(encoding="utf-8"),name)
        self.assertIn("needs.plan.outputs.macos_needed",(root/"ci.yml").read_text(encoding="utf-8"))

    def test_prepare_cli_never_disables_heavy_work(self):
        plan={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":False},"heavy_allowed":False,"cheap_only":True,"head":SHA,"base":SHA}
        with tempfile.TemporaryDirectory() as td:
            pp=pathlib.Path(td)/"p.json"; out=pathlib.Path(td)/"out.json"; pp.write_text(json.dumps(plan)); args=type("A",(),{"plan":str(pp),"graph_dir":td,"force_full":False,"policy":str(pathlib.Path(td)/"policy"),"base":SHA,"head":SHA,"output":str(out)})()
            with patch.object(gate.subprocess,"run",return_value=type("R",(),{"stdout":b""})()),patch.dict("os.environ",{},clear=True): gate.prepare_cli(args)
            result=json.loads(out.read_text())
            self.assertTrue(result["expected_outputs"]["heavy_allowed"])

        # Revert-check: ci_gate_decide.py prepare_cli web_changed computation
    # (`any(x.startswith("web/") for x in changed)`, OR-ed with full).
    # Web changes set web_changed=true even in tier1 so the ci.yml `web` job
    # (ci.yml web job `needs.plan.outputs.web_changed == 'true'`) runs;
    # non-web changes keep it false. Breaking the prefix check or the OR
    # fails this test.
    def test_web_changes_set_web_changed(self):
        for changed,want in ((b"web/src/app.ts\0other.txt","true"),(b"internal/agent/x.go\0README.md","false")):
            with self.subTest(changed=changed,want=want):
                plan={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":False},"head":SHA,"base":SHA}
                with tempfile.TemporaryDirectory() as td:
                    pp=pathlib.Path(td)/"p.json"; out=pathlib.Path(td)/"out.json"; pp.write_text(json.dumps(plan)); args=type("A",(),{"plan":str(pp),"graph_dir":td,"force_full":False,"policy":str(pathlib.Path(td)/"policy"),"base":"basesha","head":"headsha","output":str(out)})()
                    with patch.object(gate.subprocess,"run",return_value=type("R",(),{"stdout":changed})()),patch.dict("os.environ",{},clear=True): gate.prepare_cli(args)
                    result=json.loads(out.read_text())
                    self.assertEqual(str(result["expected_outputs"]["web_changed"]).lower(),want)

    # Revert-check: ci_gate_decide.py prepare_cli changed-parsing block —
    # the NUL-separated `git diff --name-only -z` invocation plus UTF-8
    # decoding of the raw bytes (ci_gate_decide.py, the `raw.decode(...)
    # .split("\\0")` line inside `if args.base and args.head:`). A non-ASCII
    # web path must set web_changed=true verbatim: the old plain
    # `--name-only` output applies core.quotePath, emitting the quoted form
    # "web/src/caf\\303\\251.ts" which still startswith("web/") only by luck
    # of the prefix, but a text=True locale decode (cp1252 on Windows
    # runners) mangles or errors on the bytes; dropping "-z"+split or
    # reverting to text=True makes this test fail (mocked stdout is raw
    # UTF-8 bytes exactly as git emits them under -z).
    def test_web_changed_non_ascii_path_nul_separated(self):
        plan={"schema_version":1,"mode":"tier1","per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"not_run":[],"native_required":{"required":False},"head":SHA,"base":SHA}
        with tempfile.TemporaryDirectory() as td:
            pp=pathlib.Path(td)/"p.json"; out=pathlib.Path(td)/"out.json"; pp.write_text(json.dumps(plan)); args=type("A",(),{"plan":str(pp),"graph_dir":td,"force_full":False,"policy":str(pathlib.Path(td)/"policy"),"base":"basesha","head":"headsha","output":str(out)})()
            with patch.object(gate.subprocess,"run",return_value=type("R",(),{"stdout":"other.txt\0web/src/café.ts".encode("utf-8")})()) as run,patch.dict("os.environ",{},clear=True): gate.prepare_cli(args)
            # The mocked stdout only parses correctly because prepare_cli asks
            # git for NUL-separated names: assert the exact "-z" flag is in
            # the diff argv, not just that the bytes decode (removing "-z"
            # from ci_gate_decide.py's prepare_cli git invocation fails here).
            self.assertIn("-z",run.call_args.args[0])
            self.assertEqual(run.call_args.args[0][:3],["git","diff","--name-only"])
            result=json.loads(out.read_text())
            self.assertTrue(result["expected_outputs"]["web_changed"])

    def assignment(self,packages=None):
        packages=FULL_PACKAGES if packages is None else packages
        shards={x:{"groups":[]} for x in "ABCD"}; shards["A"]["groups"]=[{"name":"a","packages":packages[1:]}]
        return {"module":MODULE,"agent":[MODULE+"/internal/agent"],"shards":shards,"unassigned":[],"parts":["A","B","C","D"],"counts":{"agent":1,"A":len(packages)-1,"B":0,"C":0,"D":0,"total":len(packages)}}
    def test_assignment_requires_exact_inventory_and_consistent_counts(self):
        a=self.assignment(); self.assertTrue(gate.validate_assignment(a,FULL_PACKAGES))
        cases=[]
        missing=self.assignment(FULL_PACKAGES[:-1]); cases.append(("missing package",missing))
        duplicate=self.assignment(); duplicate["shards"]["B"]["groups"]=[{"packages":[FULL_PACKAGES[1]]}]; duplicate["counts"]["B"]=1; duplicate["counts"]["total"]+=1; cases.append(("duplicate package",duplicate))
        empty=self.assignment([]); cases.append(("empty fake",empty))
        wrong_total=self.assignment(); wrong_total["counts"]["total"]+=1; cases.append(("wrong total",wrong_total))
        wrong_agent=self.assignment(); wrong_agent["agent"]=[MODULE+"/internal/other"]; cases.append(("wrong agent",wrong_agent))
        no_parts=self.assignment(); no_parts.pop("parts"); cases.append(("missing parts",no_parts))
        unfilled_part=self.assignment(); unfilled_part["shards"]["C"]["groups"]=[{"packages":[FULL_PACKAGES[1]]}]; unfilled_part["counts"]["C"]=1; unfilled_part["counts"]["total"]+=1; unfilled_part["parts"]=["A","B","D"]; cases.append(("filled shard not in parts",unfilled_part))
        dup_part=self.assignment(); dup_part["parts"]=["A","A","B","C","D"]; cases.append(("duplicate shard letter",dup_part))
        unknown_part=self.assignment(); unknown_part["parts"]=["A","B","C","D","Z"]; cases.append(("unknown shard letter",unknown_part))
        missing_shard=self.assignment(); del missing_shard["shards"]["D"]; missing_shard["parts"]=["A","B","C"]; del missing_shard["counts"]["D"]; cases.append(("missing shard",missing_shard))
        for name,bad in cases:
            with self.subTest(name=name),self.assertRaises(ValueError): gate.validate_assignment(bad,FULL_PACKAGES)

class AdapterTests(unittest.TestCase):
    def assignment(self):
        packages=FULL_PACKAGES
        shards={x:{"groups":[]} for x in "ABCD"}; shards["A"]["groups"]=[{"name":"a","packages":packages[1:]}]
        return {"module":MODULE,"agent":[MODULE+"/internal/agent"],"shards":shards,"unassigned":[],"parts":["A","B","C","D"],"counts":{"agent":1,"A":len(packages)-1,"B":0,"C":0,"D":0,"total":len(packages)}}
    def setup_contract(self,td,base_ref="feature"):
        outputs={"mode":"tier1","ubuntu_needed":False,"macos_needed":False,"windows_needed":False,"linux_packages":"","darwin_packages":"","windows_packages":"","race_packages":"","race_needed":False,"agent_selected":False,"web_changed":False,"security_full":False,"security_actions":False,"security_deps":False,"heavy_allowed":True,"native_required":False,"validated_head":SHA,"validated_base":SHA}
        plan={"schema_version":1,"mode":"tier1","head":SHA,"base":SHA,"not_run":[{"os":"linux","package_or_suite":"docs","reason":"not selected"}],"per_os":{"linux":[],"darwin":[],"windows":[]},"race_packages":[],"native_required":{"required":False},"expected_outputs":outputs}
        pp=pathlib.Path(td)/"plan.json"; pp.write_text(json.dumps(plan)); out=pathlib.Path(td)/"out.json"
        args=type("A",(),{"plan":str(pp),"output":str(out),"base_ref":base_ref,"assignment":None})()
        env={"GITHUB_EVENT_NAME":"pull_request","GITHUB_EVENT_ACTION":"synchronize","GITHUB_EVENT_LABEL":"","GITHUB_BASE_REF":base_ref,"GITHUB_REPOSITORY":"org/repo","GITHUB_RUN_ID":"9","GITHUB_RUN_ATTEMPT":"2","PR_NUMBER":"12","PLAN_OUTPUTS_JSON":json.dumps(outputs),"NEEDS_JSON":json.dumps({"plan":"success","checks":"success","tests":"success","web":"skipped","security":"skipped"}),"VALIDATED_HEAD":SHA,"VALIDATED_BASE":SHA,"PR_DRAFT":"false"}
        return plan,outputs,args,env
    def jobs_api(self,plan=None,outputs=None):
        jobs=[{"name":"plan","conclusion":"success","run_attempt":2},{"name":"checks","conclusion":"success","run_attempt":2}]
        if outputs and outputs.get("web_changed"): jobs.append({"name":"web","conclusion":"success","run_attempt":2})
        return [{"jobs":jobs}]
    def pr(self,labels=(),head=SHA,base=SHA,ref="feature"):
        return {"head":{"sha":head},"base":{"sha":base,"ref":ref},"labels":[{"name":x} for x in labels]}
    def test_mock_api_passes_current_attempt_and_notrun(self):
        with tempfile.TemporaryDirectory() as td:
            plan,outputs,args,env=self.setup_contract(td); responses=[self.pr(),self.jobs_api()]
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=responses) as api:
                result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"pass",result["reason"]); self.assertEqual(result["not_run"][0]["package_or_suite"],"docs"); self.assertEqual(api.call_count,2)
    def test_dependency_failure_still_fetches_live_pr_first(self):
        with tempfile.TemporaryDirectory() as td:
            _,_,args,env=self.setup_contract(td); env["NEEDS_JSON"]="{}"
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",return_value=self.pr()) as api:
                result=gate.gate_cli(args)
            self.assertEqual(api.call_count,1); self.assertIn("dependency did not succeed",result["reason"])
    def test_live_label_removed_selector_plan_still_requires_heavy_receipts(self):
        with tempfile.TemporaryDirectory() as td:
            plan,outputs,args,env=self.setup_contract(td,"main"); plan["not_run"]=[{"os":"all","package_or_suite":"selected heavy work","reason":"not selected"}]; pathlib.Path(args.plan).write_text(json.dumps(plan)); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"; env["NEEDS_JSON"]=json.dumps({"plan":"success","checks":"success","tests":"success","web":"skipped","security":"skipped"}); summary=pathlib.Path(td)/"summary.md"; env["GITHUB_STEP_SUMMARY"]=str(summary)
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(labels=(),ref="main"),self.jobs_api()]): result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"pass",result["reason"]); self.assertEqual(result["reason"],"Tier 1 validation passed.")
            summary_text=summary.read_text()
            self.assertIn("## ci-gate: PASS",summary_text); self.assertIn("Tier 1 validation passed.",summary_text); self.assertIn("| Job | Result |",summary_text); self.assertIn("| plan | success |",summary_text); self.assertIn("| all/selected heavy work | not selected |",summary_text)
    def test_live_label_removed_with_missing_plan_fails(self):
        with tempfile.TemporaryDirectory() as td:
            _,_,args,env=self.setup_contract(td,"main"); args.plan=str(pathlib.Path(td)/"absent.json"); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",return_value=self.pr(labels=(),ref="main")) as api:
                result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"fail"); self.assertIn("No such file",result["reason"]); self.assertEqual(api.call_count,1)
    def test_live_readded_label_with_tier1_mode_returns_no_full(self):
        with tempfile.TemporaryDirectory() as td:
            _,_,args,env=self.setup_contract(td,"main"); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(labels=["full-ci"],ref="main"),self.jobs_api()]):
                result=gate.gate_cli(args)
            self.assertEqual(result["reason"],gate.NO_FULL); self.assertEqual(result["verdict"],"fail")
    def test_stale_sha_fails_after_live_state_query(self):
        with tempfile.TemporaryDirectory() as td:
            _,_,args,env=self.setup_contract(td,"main"); env["PR_BASE_REF"]="main"; env["GITHUB_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(head="b"*40,labels=(),ref="main"),self.jobs_api()]): result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"fail"); self.assertIn("stale revision",result["reason"])
    def test_unrelated_unlabeled_event_uses_no_api(self):
        with tempfile.TemporaryDirectory() as td:
            _,_,args,env=self.setup_contract(td,"main"); env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="bug"
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json") as api: result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"pass"); self.assertEqual(api.call_count,0)
    def test_missing_full_windows_assignment_fails_after_mocked_api(self):
        with tempfile.TemporaryDirectory() as td:
            plan,outputs,args,env=self.setup_contract(td,"main"); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"; outputs.update(mode="full",ubuntu_needed=True,macos_needed=True,windows_needed=True,agent_selected=True,race_needed=True,web_changed=True,security_full=True,security_actions=True,security_deps=True,linux_packages=" ".join(FULL_PACKAGES),darwin_packages=" ".join(FULL_PACKAGES),windows_packages=" ".join(FULL_PACKAGES),race_packages=MODULE+"/internal/agent/tools/hooks",native_required=True); plan.update(mode="full",per_os={o:[{"package":p} for p in FULL_PACKAGES] for o in ("linux","darwin","windows")},race_packages=[MODULE+"/internal/agent/tools/hooks"]); plan["expected_outputs"]=outputs; pathlib.Path(args.plan).write_text(json.dumps(plan)); env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs); env["NEEDS_JSON"]=json.dumps({"plan":"success","checks":"success","tests":"success","web":"success","security":"success"}); env["VALIDATED_HEAD"]=SHA; env["VALIDATED_BASE"]=SHA
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(),self.jobs_api()]):
                result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"fail"); self.assertIn("missing assignment",result["reason"])
    def test_unlabeled_main_full_assignment_pass_end_to_end(self):
        with tempfile.TemporaryDirectory() as td:
            plan,outputs,args,env=self.setup_contract(td,"main"); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"; outputs.update(mode="full",ubuntu_needed=True,macos_needed=True,windows_needed=True,agent_selected=True,race_needed=True,web_changed=True,security_full=True,security_actions=True,security_deps=True,linux_packages=" ".join(FULL_PACKAGES),darwin_packages=" ".join(FULL_PACKAGES),windows_packages=" ".join(FULL_PACKAGES),race_packages=MODULE+"/internal/agent/tools/hooks",native_required=True); plan.update(mode="full",per_os={o:[{"package":p} for p in FULL_PACKAGES] for o in ("linux","darwin","windows")},race_packages=[MODULE+"/internal/agent/tools/hooks"]); plan["expected_outputs"]=outputs
            needed,_=gate.expected_jobs(plan,outputs); api_jobs=[{"name":n,"conclusion":"success","run_attempt":2} for n in needed]; assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(self.assignment())); args.assignment=str(assignment); pathlib.Path(args.plan).write_text(json.dumps(plan)); env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs); env["NEEDS_JSON"]=json.dumps({"plan":"success","checks":"success","tests":"success","web":"success","security":"success"})
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(labels=(),ref="main"),[{"jobs":api_jobs}]]): result=gate.gate_cli(args)
            self.assertEqual(result["verdict"],"pass",result["reason"]); self.assertEqual(result["reason"],"Full validation passed.")
    def test_unlabeled_main_full_receipt_missing_or_failed_fails(self):
        for failure in ("missing", "failed"):
            with self.subTest(failure=failure),tempfile.TemporaryDirectory() as td:
                plan,outputs,args,env=self.setup_contract(td,"main"); env["GITHUB_BASE_REF"]="main"; env["PR_BASE_REF"]="main"; env["GITHUB_EVENT_ACTION"]="unlabeled"; env["GITHUB_EVENT_LABEL"]="full-ci"; outputs.update(mode="full",ubuntu_needed=True,macos_needed=True,windows_needed=True,agent_selected=True,race_needed=True,web_changed=True,security_full=True,security_actions=True,security_deps=True,linux_packages=" ".join(FULL_PACKAGES),darwin_packages=" ".join(FULL_PACKAGES),windows_packages=" ".join(FULL_PACKAGES),race_packages=MODULE+"/internal/agent/tools/hooks",native_required=True); plan.update(mode="full",per_os={o:[{"package":p} for p in FULL_PACKAGES] for o in ("linux","darwin","windows")},race_packages=[MODULE+"/internal/agent/tools/hooks"]); plan["expected_outputs"]=outputs
                needed,_=gate.expected_jobs(plan,outputs); api_jobs=[{"name":n,"conclusion":"success","run_attempt":2} for n in needed]
                if failure == "missing":
                    missing_job=needed[-1]
                    api_jobs.pop()
                else:
                    failed_job=needed[-1]
                    api_jobs[-1]["conclusion"]="failure"
                assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(self.assignment())); args.assignment=str(assignment); pathlib.Path(args.plan).write_text(json.dumps(plan)); env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs); env["NEEDS_JSON"]=json.dumps({"plan":"success","checks":"success","tests":"success","web":"success","security":"success"})
                with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(labels=(),ref="main"),[{"jobs":api_jobs}]]): result=gate.gate_cli(args)
                self.assertEqual(result["verdict"],"fail")
                self.assertNotEqual(result["reason"],gate.NO_FULL)
                if failure == "missing": self.assertEqual(result["reason"],f"missing jobs: {missing_job}")
                else: self.assertEqual(result["reason"],f"required jobs not successful: {failed_job} (failure)")

    def test_missing_empty_string_outputs_pass_and_nonempty_contracts_still_fail(self):
        package = MODULE + "/internal/serve/server"

        def run_case(omitted=(), actual_changes=None, empty_key=None):
            with tempfile.TemporaryDirectory() as td:
                plan, outputs, args, env = self.setup_contract(td)
                package = MODULE + "/internal/serve/server"
                outputs.update(ubuntu_needed=True, macos_needed=True, windows_needed=True,
                               linux_packages=package, darwin_packages=package,
                               windows_packages=package, race_packages="", native_required=True)
                plan["native_required"] = {"required": True}
                plan["per_os"] = {"linux": [{"package": package}],
                                  "darwin": [{"package": package}],
                                  "windows": [{"package": package}]}
                plan["race_packages"] = []
                if empty_key in ("linux_packages", "darwin_packages", "windows_packages"):
                    os_name = {"linux_packages": "linux", "darwin_packages": "darwin",
                               "windows_packages": "windows"}[empty_key]
                    needed_key = {"linux": "ubuntu_needed", "darwin": "macos_needed",
                                  "windows": "windows_needed"}[os_name]
                    outputs[needed_key] = False
                    plan["per_os"][os_name] = []
                    outputs[empty_key] = ""
                expected = dict(outputs)
                if actual_changes:
                    if "race_packages" in actual_changes and "race_packages" in omitted:
                        expected["race_packages"] = actual_changes["race_packages"]
                        plan["race_packages"] = actual_changes["race_packages"].split()
                    plan["expected_outputs"] = expected
                    outputs.update(actual_changes)
                else:
                    plan["expected_outputs"] = expected
                for key in omitted: outputs.pop(key, None)
                pathlib.Path(args.plan).write_text(json.dumps(plan))
                env["PLAN_OUTPUTS_JSON"] = json.dumps(outputs)
                needs, skipped = gate.expected_jobs(plan, outputs)
                if str(outputs.get("windows_needed")).lower() == "true":
                    assignment = pathlib.Path(td) / "assignment.json"
                    assignment.write_text(json.dumps(gate.windows_selection_assignment(
                        [x["package"] for x in plan["per_os"]["windows"]])))
                    args.assignment = str(assignment)
                else:
                    args.assignment = None
                env["NEEDS_JSON"] = json.dumps({
                    "plan": "success", "checks": "success",
                    "tests": "success" if any(x.startswith("tests /") for x in needs) else "skipped",
                    "web": "success" if "web" in needs else "skipped",
                    "security": "success" if any(x.startswith("security /") for x in needs) else "skipped",
                })
                job_rows = [{"name": name, "conclusion": "success", "run_attempt": 2}
                            for name in needs]
                job_rows.extend({"name": item["job"], "conclusion": "skipped", "run_attempt": 2}
                                for item in skipped)
                with patch.dict("os.environ", env, clear=True), patch.object(
                        gate, "run_json", side_effect=[self.pr(), [{"jobs": job_rows}]]):
                    return gate.gate_cli(args)

        for empty_key in ("race_packages", "linux_packages", "darwin_packages", "windows_packages"):
            with self.subTest(empty_key=empty_key):
                result = run_case((empty_key,), empty_key=empty_key)
                self.assertEqual(result["verdict"], "pass", result["reason"])

        for key, value in (("race_packages", "internal/x"), ("mode", ""),
                           ("validated_head", ""), ("validated_base", "")):
            with self.subTest(missing=key):
                result = run_case((key,), {key: value})
                self.assertEqual(result["verdict"], "fail")
                self.assertIn("plan output drift", result["reason"])
        with self.subTest(name="different nonempty actual"):
            result = run_case((), {"race_packages": "internal/x"})
            self.assertEqual(result["verdict"], "fail")
            self.assertIn("plan output drift: race_packages", result["reason"])

    def quick_windows_case(self, td, windows_packages):
        outputs={"mode":"tier1","ubuntu_needed":False,"macos_needed":False,"windows_needed":True,"linux_packages":"","darwin_packages":"","windows_packages":" ".join(windows_packages),"race_packages":"","race_needed":False,"agent_selected":False,"web_changed":False,"security_full":False,"security_actions":False,"security_deps":False,"heavy_allowed":True,"native_required":False,"validated_head":SHA,"validated_base":SHA}
        plan={"schema_version":1,"mode":"tier1","head":SHA,"base":SHA,"not_run":[],"per_os":{"linux":[],"darwin":[],"windows":[{"package":p} for p in windows_packages]},"race_packages":[],"native_required":{"required":False},"expected_outputs":outputs}
        pp=pathlib.Path(td)/"plan.json"; pp.write_text(json.dumps(plan)); out=pathlib.Path(td)/"out.json"
        args=type("A",(),{"plan":str(pp),"output":str(out),"base_ref":"feature","assignment":None})()
        env={"GITHUB_EVENT_NAME":"pull_request","GITHUB_EVENT_ACTION":"synchronize","GITHUB_EVENT_LABEL":"","GITHUB_BASE_REF":"feature","GITHUB_REPOSITORY":"org/repo","GITHUB_RUN_ID":"9","GITHUB_RUN_ATTEMPT":"2","PR_NUMBER":"12","PLAN_OUTPUTS_JSON":json.dumps(outputs),"NEEDS_JSON":json.dumps({"plan":"success","checks":"success","tests":"success","web":"skipped","security":"skipped"}),"VALIDATED_HEAD":SHA,"VALIDATED_BASE":SHA,"PR_DRAFT":"false"}
        return plan,outputs,args,env

    def test_quick_windows_selection_expects_one_job_per_filled_shard(self):
        windows=[MODULE+"/internal/agent",MODULE+"/internal/serve/server",MODULE+"/internal/store/db"]
        jobs,not_run=gate.expected_jobs({"mode":"tier1","per_os":{"windows":windows}},{"windows_needed":True})
        self.assertEqual(jobs,["plan","checks","tests / windows-quick-shards / plan-shards","tests / windows-quick-shards / windows-shard (C)","tests / windows-quick-shards / windows-shard (D)","tests / windows-quick-shards / shards-summary"])
        self.assertFalse(any("windows-latest" in (x["job"] if isinstance(x, dict) else x) for x in not_run+jobs))

    def test_small_windows_selection_is_one_part(self):
        jobs,_=gate.expected_jobs({"mode":"tier1","per_os":{"windows":[MODULE+"/internal/serve/server"]}},{"windows_needed":True})
        self.assertEqual([x for x in jobs if "windows-shard (" in x],["tests / windows-quick-shards / windows-shard (C)"])

    def test_unknown_windows_package_still_lands_in_a_required_part(self):
        jobs,_=gate.expected_jobs({"mode":"tier1","per_os":{"windows":[MODULE+"/internal/zzz/unknown"]}},{"windows_needed":True})
        self.assertIn("tests / windows-quick-shards / windows-shard (D)",jobs)

    def test_missing_or_skipped_windows_part_fails_gate(self):
        windows=[MODULE+"/internal/agent",MODULE+"/internal/serve/server",MODULE+"/internal/store/db"]
        for scenario in ("pass","missing","skipped","failure"):
            with self.subTest(scenario=scenario),tempfile.TemporaryDirectory() as td:
                plan,outputs,args,env=self.quick_windows_case(td,windows)
                needed,skipped=gate.expected_jobs(plan,outputs)
                assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(gate.windows_selection_assignment(windows))); args.assignment=str(assignment)
                api_jobs=[{"name":n,"conclusion":"success","run_attempt":2} for n in needed]
                part_job="tests / windows-quick-shards / windows-shard (D)"
                if scenario=="missing": api_jobs=[j for j in api_jobs if j["name"]!=part_job]
                elif scenario in ("skipped","failure"): [j for j in api_jobs if j["name"]==part_job][0]["conclusion"]=scenario
                with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(),[{"jobs":api_jobs}]]): result=gate.gate_cli(args)
                if scenario=="pass": self.assertEqual(result["verdict"],"pass",result["reason"])
                elif scenario=="missing": self.assertEqual(result["verdict"],"fail"); self.assertEqual(result["reason"],f"missing jobs: {part_job}")
                else: self.assertEqual(result["verdict"],"fail"); self.assertEqual(result["reason"],f"required jobs not successful: {part_job} ({scenario})")

    def test_quick_gate_requires_assignment_covering_selection(self):
        windows=[MODULE+"/internal/serve/server",MODULE+"/internal/store/db"]
        for scenario in ("missing","partial","valid"):
            with self.subTest(scenario=scenario),tempfile.TemporaryDirectory() as td:
                plan,outputs,args,env=self.quick_windows_case(td,windows)
                needed,skipped=gate.expected_jobs(plan,outputs)
                api_jobs=[{"name":n,"conclusion":"success","run_attempt":2} for n in needed]
                if scenario=="valid":
                    assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(gate.windows_selection_assignment(windows))); args.assignment=str(assignment)
                elif scenario=="partial":
                    a=gate.windows_selection_assignment(windows[:1]); assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(a)); args.assignment=str(assignment)
                with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(),[{"jobs":api_jobs}]]): result=gate.gate_cli(args)
                if scenario=="valid": self.assertEqual(result["verdict"],"pass",result["reason"])
                else:
                    self.assertEqual(result["verdict"],"fail")
                    self.assertIn("missing assignment" if scenario=="missing" else "does not cover the Windows selection",result["reason"])

    def test_string_outputs_need_the_assignment_only_with_windows(self):
        # Actions job outputs are strings: "false" is truthy in Python.
        windows=[MODULE+"/internal/serve/server"]
        for needed_flag in (False,True):
            with self.subTest(windows=needed_flag),tempfile.TemporaryDirectory() as td:
                plan,outputs,args,env=self.quick_windows_case(td,windows if needed_flag else [])
                outputs["windows_needed"]=needed_flag; plan["expected_outputs"]=outputs
                pathlib.Path(args.plan).write_text(json.dumps(plan))
                strings={k:str(v).lower() if isinstance(v,bool) else v for k,v in outputs.items()}
                env["PLAN_OUTPUTS_JSON"]=json.dumps(strings)
                if not needed_flag: env["NEEDS_JSON"]=json.dumps({"plan":"success","checks":"success","tests":"skipped","web":"skipped","security":"skipped"})
                assignment=pathlib.Path(td)/"assignment.json"; args.assignment=str(assignment)
                if needed_flag: assignment.write_text(json.dumps(gate.windows_selection_assignment(windows)))
                needed,_=gate.expected_jobs(plan,strings)
                api_jobs=[{"name":n,"conclusion":"success","run_attempt":2} for n in needed]
                with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[self.pr(),[{"jobs":api_jobs}]]): result=gate.gate_cli(args)
                self.assertEqual(result["verdict"],"pass",result["reason"])

    def test_validate_assignment_selection_mode_allows_no_agent_and_requires_parts(self):
        sel=[MODULE+"/internal/serve/server",MODULE+"/internal/store/db"]
        a=gate.windows_selection_assignment(sel)
        self.assertEqual(a["agent"],[])
        self.assertTrue(gate.validate_assignment(a,sel,selection=True))
        misplaced=json.loads(json.dumps(a)); misplaced["shards"]["B"]["groups"]=[{"packages":[MODULE+"/internal/store/db"]}]; misplaced["counts"]["B"]=1; misplaced["counts"]["D"]=misplaced["counts"]["D"]-1
        with self.assertRaises(ValueError): gate.validate_assignment(misplaced,sel,selection=True)
        omits=json.loads(json.dumps(a)); omits["parts"]=omits["parts"][:-1]
        with self.assertRaises(ValueError): gate.validate_assignment(omits,sel,selection=True)
        extra=json.loads(json.dumps(a)); extra["parts"]=["A","B","C","D"]
        with self.assertRaises(ValueError): gate.validate_assignment(extra,sel,selection=True)

    def test_output_drift_and_missing_plan_fail(self):
        with tempfile.TemporaryDirectory() as td:
            _,outputs,args,env=self.setup_contract(td); outputs["web_changed"]=True; env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs)
            with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",return_value=self.pr()): self.assertEqual(gate.gate_cli(args)["verdict"],"fail")
    def test_cancel_only_pr_associated_full_runs(self):
        env={"GITHUB_EVENT_NAME":"pull_request","GITHUB_EVENT_ACTION":"unlabeled","GITHUB_EVENT_LABEL":"full-ci","GITHUB_REPOSITORY":"o/r","PR_NUMBER":"4","GITHUB_RUN_ID":"10","CI_WORKFLOW_ID":"5"}
        runs={"workflow_runs":[{"id":10,"status":"in_progress","display_title":"ci [full]","workflow_id":5,"pull_requests":[{"number":4}]},{"id":11,"status":"in_progress","display_title":"ci [full]","workflow_id":5,"pull_requests":[]}]}
        with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[{"labels":[]},runs]),patch.object(gate.subprocess,"run") as cancel:
            msg=gate.cancel_full_cli(); self.assertIn("WARNING",msg); cancel.assert_not_called()

class BrowserTestTierTests(unittest.TestCase):
    def full_case(self, td):
        adapter=AdapterTests()
        plan,outputs,args,env=adapter.setup_contract(td)
        outputs.update(mode="full",ubuntu_needed=True,windows_needed=True,agent_selected=True,race_needed=True,web_changed=True,security_full=True,security_actions=True,security_deps=True,native_required=True,
                       linux_packages=" ".join(FULL_PACKAGES),darwin_packages=" ".join(FULL_PACKAGES),windows_packages=" ".join(FULL_PACKAGES),race_packages=MODULE+"/internal/agent/tools/hooks")
        plan.update(mode="full",per_os={o:[{"package":p} for p in FULL_PACKAGES] for o in gate.OS_NAMES},race_packages=[MODULE+"/internal/agent/tools/hooks"],expected_outputs=outputs)
        pathlib.Path(args.plan).write_text(json.dumps(plan))
        assignment=pathlib.Path(td)/"assignment.json"; assignment.write_text(json.dumps(adapter.assignment())); args.assignment=str(assignment)
        env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs)
        return plan,outputs,args,env

    def run_gate(self, args, env, needs, rows):
        env["NEEDS_JSON"]=json.dumps(needs)
        with patch.dict("os.environ",env,clear=True),patch.object(gate,"run_json",side_effect=[AdapterTests().pr(),[{"jobs":rows}]]):
            return gate.gate_cli(args)

    # Revert-check: dropping `jobs.append("web-e2e")` (or its mode condition)
    # in expected_jobs, the "web-e2e" flag in gate_cli, or "web-e2e" from
    # gate_cli's tuple of top-level needs that may fail late, fails this test.
    def test_full_mode_requires_the_browser_job(self):
        for receipt,need,reason in (("success","success",None),
                                    (None,"success","missing jobs: web-e2e"),
                                    ("skipped","skipped","required top-level web-e2e result: skipped"),
                                    ("failure","failure","required top-level web-e2e result: failure"),
                                    ("cancelled","success","required jobs not successful: web-e2e (cancelled)")):
            with self.subTest(receipt=receipt,need=need),tempfile.TemporaryDirectory() as td:
                plan,outputs,args,env=self.full_case(td)
                jobs,_=gate.expected_jobs(plan,outputs)
                rows=[{"name":n,"conclusion":"success","run_attempt":2} for n in jobs if n!="web-e2e"]
                if receipt: rows.append({"name":"web-e2e","conclusion":receipt,"run_attempt":2})
                needs={"plan":"success","checks":"success","tests":"success","web":"success","web-e2e":need,"security":"success"}
                result=self.run_gate(args,env,needs,rows)
                if reason is None: self.assertEqual(result["verdict"],"pass",result["reason"])
                else: self.assertEqual(result["verdict"],"fail"); self.assertIn(reason,result["reason"])

    # Revert-check: adding "web-e2e" to the quick job list unconditionally in
    # expected_jobs fails this test.
    def test_quick_mode_passes_with_the_browser_job_skipped(self):
        for status,want in (("skipped","pass"),("failure","fail")):
            with self.subTest(status=status),tempfile.TemporaryDirectory() as td:
                adapter=AdapterTests()
                plan,outputs,args,env=adapter.setup_contract(td)
                outputs["web_changed"]=True; plan["expected_outputs"]=outputs
                pathlib.Path(args.plan).write_text(json.dumps(plan)); env["PLAN_OUTPUTS_JSON"]=json.dumps(outputs)
                jobs,_=gate.expected_jobs(plan,outputs)
                self.assertEqual(jobs,["plan","checks","web"])
                rows=adapter.jobs_api(outputs=outputs)[0]["jobs"]+[{"name":"web-e2e","conclusion":status,"run_attempt":2}]
                needs={"plan":"success","checks":"success","tests":"skipped","web":"success","web-e2e":status,"security":"skipped"}
                result=self.run_gate(args,env,needs,rows)
                self.assertEqual(result["verdict"],want,result["reason"])

    # Revert-check: removing `needs.plan.outputs.mode == 'full'` from the
    # web-e2e job, or web-e2e from ci-gate's needs / NEEDS_JSON, fails here.
    def test_workflow_runs_browser_tests_in_full_mode_and_gates_on_them(self):
        ci=(pathlib.Path(__file__).resolve().parents[1]/"workflows"/"ci.yml").read_text(encoding="utf-8")
        job=ci.split("\n  web-e2e:\n",1)[1].split("\n  ktav-purity:\n",1)[0]
        condition=next(line for line in job.splitlines() if line.startswith("    if: "))
        self.assertIn("&& needs.plan.outputs.mode == 'full'",condition)
        gate_job=ci.split("\n  ci-gate:\n",1)[1]
        needs=next(line for line in gate_job.splitlines() if line.startswith("    needs: "))
        self.assertIn(" web-e2e,",needs)
        self.assertIn('"web-e2e":"${{ needs.web-e2e.result }}"',gate_job)

if __name__=="__main__": unittest.main()
