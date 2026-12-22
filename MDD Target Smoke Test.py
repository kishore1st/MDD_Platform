# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC # MDD Target Smoke Test — end-to-end proof in the target workspace
# MAGIC
# MAGIC Run via the *MDD Target Smoke Test (one-shot)* job, **after** the MDD Target Setup job succeeded.
# MAGIC
# MAGIC 1. Copies the bundled sample landing files (`bundle_assets/landing_samples/`) into the landing volume
# MAGIC 2. Triggers one orchestration run and waits
# MAGIC 3. Retries any ops views deferred by setup (e.g. quarantine-dependent views)
# MAGIC 4. Verifies and prints a PASS/FAIL summary, raising at the end if anything failed:
# MAGIC    * `audit.run_log`: latest run per source = success
# MAGIC    * silver row counts > 0 for the sampled sources
# MAGIC    * PII masks live (masked reads from silver)
# MAGIC    * key ops views + metric views queryable
# MAGIC    * two real dashboard dataset queries execute
# MAGIC
# MAGIC When all checks pass: unpause the four MDD alerts and open the deployed Ops Dashboard.

# COMMAND ----------

# DBTITLE 1,Helpers
# Cell 1 — helpers (same contract as the setup notebook)
import json, time, posixpath
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
# Catalog: bundle variable (smoke-test job passes catalog_name; default mdd_platform)
dbutils.widgets.text("catalog_name", "mdd_platform", "MDD catalog (bundle passes ${var.catalog_name})")
CAT = dbutils.widgets.get("catalog_name").strip() or "mdd_platform"
# Bundle location: probe known deploy roots (bundle deploy /MDD_DataPlatform,
# GitHub sync workflows /MDD_DataPlatform/files) so either deploy method works.
def _bundle_root():
    for r in ("/Workspace/MDD_DataPlatform", "/Workspace/MDD_DataPlatform/files"):
        try:
            if any((o.path or "").endswith(("bundle_configs", "bundle_assets"))
                   for o in w.workspace.list(r)):
                return r
        except Exception:
            pass
    return "/Workspace/MDD_DataPlatform"
BUNDLE_WS = _bundle_root()
print(f"bundle root: {BUNDLE_WS}")
# Sample sources = whatever the bundle ships under bundle_assets/landing_samples
# (the reference source; no hardcoded source list).
SAMPLE_SOURCES = sorted(o.path.split("/")[-1] for o in w.workspace.list(f"{BUNDLE_WS}/bundle_assets/landing_samples"))
assert SAMPLE_SOURCES, "No landing samples found in the bundle (bundle_assets/landing_samples)"
print(f"sample sources: {SAMPLE_SOURCES}")

def job_id_by_name(name):
    for j in w.jobs.list():
        if j.settings and j.settings.name == name:
            return j.job_id
    return None

def run_job_and_wait(name, timeout_minutes=25):
    jid = job_id_by_name(name)
    assert jid, f"Job not found: {name}"
    run = w.jobs.run_now(int(jid))
    deadline = time.time() + timeout_minutes * 60
    while True:
        r = w.jobs.get_run(run.run_id)
        state = str(r.state.life_cycle_state)
        if state in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            result = str(r.state.result_state)
            print(f"{name}: {state} / {result}")
            if result != "SUCCESS":
                raise RuntimeError(f"Job {name} run {run.run_id} -> {result}: {r.state.state_message}")
            return run
        if time.time() > deadline:
            raise TimeoutError(f"Job {name} run {run.run_id} exceeded {timeout_minutes} min")
        time.sleep(15)

# In-process fallback for workspaces that cap concurrent job runs (e.g. Free
# Edition's 1-active-run limit): a child job can never start while THIS run holds
# the only slot, so run_job_and_wait would deadlock until timeout. run_step gives
# the child 3 minutes to start; if it never does, the queued run is cancelled and
# the same notebooks are executed inline IN THIS SESSION via exec() — no run of
# any kind is created. (dbutils.notebook.run is NOT usable here either: notebook
# workflows submit a job run internally and hit the same active-run limit.)
NB_ROOT = BUNDLE_WS[len("/Workspace"):] if BUNDLE_WS.startswith("/Workspace") else BUNDLE_WS

def run_notebook_inline(nb_path, timeout_seconds, params):
    """Execute a notebook's Python source IN THIS SESSION — no job run, no child run.
    dbutils.notebook.run CANNOT be used on workspaces with a concurrent-active-run
    limit: notebook workflows submit a job run internally, which dies with
    REQUEST_LIMIT_EXCEEDED ('There are already 1 active runs (limit: 1)').
    Instead: download the source, drop # MAGIC lines (markdown), and exec() it here.
    params are forced through dbutils.widgets.get so the child sees the right values
    regardless of widget re-registration; dbutils.notebook.exit from the child is
    intercepted so it cannot terminate this parent run. Child code shares this
    session's spark/session state; failures propagate as exceptions."""
    from databricks.sdk.service.workspace import ExportFormat
    src = w.workspace.download(nb_path, format=ExportFormat.SOURCE).read().decode("utf-8")
    lines = src.splitlines()
    def _magic_rest(l):
        return l[len("# MAGIC"):].strip() if l.startswith("# MAGIC") else ""
    nonpy = [l for l in lines if _magic_rest(l).startswith("%") and not _magic_rest(l).startswith("%md")]
    if nonpy:
        raise RuntimeError(f"{nb_path}: inline exec supports Python/markdown cells only, "
                           f"found non-Python magic cell: {nonpy[0][:80]}")
    body = "\n".join(l for l in lines if not l.startswith("# MAGIC"))
    class _Exit(Exception):
        pass
    class _Widgets:
        def __init__(self, real): self._real = real
        def get(self, name, *a):
            if name in (params or {}):
                return params[name]
            return self._real.get(name, *a)
        def __getattr__(self, n): return getattr(self._real, n)
    class _Notebook:
        def __init__(self, real): self._real = real
        def exit(self, v=None): raise _Exit(v)
        def __getattr__(self, n): return getattr(self._real, n)
    class _Dbutils:
        def __init__(self, real):
            self.widgets = _Widgets(real.widgets)
            self.notebook = _Notebook(real.notebook)
        def __getattr__(self, n): return getattr(self._real, n)
    g = dict(globals())
    g["dbutils"] = _Dbutils(dbutils)
    print(f"[inline] exec {nb_path} in-process ({len(body.splitlines())} lines, params={params})")
    try:
        exec(compile(body, nb_path, "exec"), g)
    except _Exit as e:
        print(f"[inline] {nb_path}: notebook.exit({e.args[0] if e.args else None})")
    print(f"[inline] finished {nb_path}")

def _inline_orchestration():
    run_notebook_inline(f"{NB_ROOT}/MDD Metadata-Driven Pipeline Framework", 1800, {"catalog_name": CAT})

def _inline_ops_views_refresh():
    for nb in ("MDD Ops View Builder (v_storage_footprint)",
               "MDD Ops View Builder (v_file_lifecycle_cost)",
               "MDD Ops View Builder (source-driven views)"):
        run_notebook_inline(f"{NB_ROOT}/{nb}", 900, {"catalog_name": CAT})

INLINE_FALLBACK = {
    "MDD Pipeline Orchestration Job": _inline_orchestration,
    "MDD Ops Views Refresh Job": _inline_ops_views_refresh,
}

def run_step(name, timeout_minutes=25):
    """run_job_and_wait hardened for workspace concurrent-active-run limits
    (e.g. Free Edition's 1-run cap, queue reason ACTIVE_RUNS_LIMIT_REACHED):
      - the timeout clock starts only when the child actually starts executing,
        so time spent queued never burns the deadline;
      - the queue reason is logged as it changes;
      - if the child is STILL queued after 3 minutes it can never get a slot while
        this run holds one -> cancel it and run the step inline instead."""
    jid = job_id_by_name(name)
    if jid is None:
        raise ValueError(f"Job not found in this workspace: {name}. Was the bundle deployed first?")
    run = w.jobs.run_now(int(jid))
    queue_deadline = time.time() + 180          # max wait for the child to START
    exec_deadline = None                        # timeout counts EXECUTION, not queue time
    last_msg = ""
    while True:
        r = w.jobs.get_run(run.run_id)
        state = str(r.state.life_cycle_state)
        if state in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            result = str(r.state.result_state)
            print(f"{name}: {state} / {result}")
            if result != "SUCCESS":
                raise RuntimeError(f"Job {name} run {run.run_id} finished with {result}: "
                                   f"{r.state.state_message}")
            return run
        if state == "RUNNING" and exec_deadline is None:
            exec_deadline = time.time() + timeout_minutes * 60
            print(f"{name}: started executing (timeout clock started now, not at trigger)")
        msg = r.state.state_message or ""
        if msg and msg != last_msg and exec_deadline is None:
            last_msg = msg
            print(f"{name}: {state} - {msg[:160]}")
        if exec_deadline is not None and time.time() > exec_deadline:
            raise TimeoutError(f"Job {name} run {run.run_id} did not finish within "
                               f"{timeout_minutes} min of execution")
        if exec_deadline is None and time.time() > queue_deadline:
            if name not in INLINE_FALLBACK:
                raise TimeoutError(f"Job {name} still queued after 3 min (last reason: "
                                   f"{last_msg[:120]}) and has no inline fallback")
            try:
                w.jobs.cancel_run(run.run_id)
            except Exception:
                pass
            print(f"{name}: still queued after 3 min (last reason: {last_msg[:160]}) - the "
                  f"child cannot get a run slot while this run holds one (workspace "
                  f"concurrent-active-run limit) -> running inline instead")
            INLINE_FALLBACK[name]()
            return None
        time.sleep(15)

def ws_read_text(path):
    return w.workspace.download(path).read().decode("utf-8")

print("helpers ready")

# COMMAND ----------

# DBTITLE 1,Load samples + run pipeline
# Cell 2 — copy sample landing files into the landing volume, run the pipeline once
for src in SAMPLE_SOURCES:
    src_dir = f"{BUNDLE_WS}/bundle_assets/landing_samples/{src}"
    dst_dir = f"/Volumes/{CAT}/landing/source_files/{src}"
    for obj in w.workspace.list(src_dir):
        if (obj.path or "").endswith(".csv"):
            text = ws_read_text(obj.path)
            fname = obj.path.split("/")[-1]
            dbutils.fs.put(f"{dst_dir}/{fname}", text, overwrite=True)
            print(f"  uploaded {src}/{fname} ({len(text)} bytes)")

run_step("MDD Pipeline Orchestration Job", timeout_minutes=30)
print("pipeline run finished")
# Rebuild the source-driven ops views now that real data has landed (builders are
# config-driven, so they include exactly this catalog's sources — never missing).
run_step("MDD Ops Views Refresh Job", timeout_minutes=20)
print("ops views refreshed")

# COMMAND ----------

# DBTITLE 1,Retry deferred views
# Cell 3 — retry ops views that setup deferred (quarantine tables now have data)
OLD_JOB_IDS = ["736782493336258", "433265226360788"]
target_job_id = str(job_id_by_name("MDD Pipeline Orchestration Job"))

capture = json.loads(ws_read_text(f"{BUNDLE_WS}/bundle_assets/ops_views_capture.json"))
existing = {r.table_name for r in spark.sql(
    f"SELECT table_name FROM system.information_schema.tables WHERE table_catalog = '{CAT}' AND table_schema = 'ops'").collect()}
SOURCE_DRIVEN = {"v_storage_footprint", "v_file_lifecycle_cost", "v_freshness_sla",
                 "v_late_arrivals", "v_quarantine_detail", "v_rescued_data"}  # regenerated by builders, never from capture
pending = {k: v for k, v in capture["views"].items() if k not in existing and k not in SOURCE_DRIVEN}
if pending:
    print(f"Retrying {len(pending)} deferred views: {list(pending)}")
    still = {}
    for attempt in range(4):
        if not pending:
            break
        progress = False
        for name, ddl in list(pending.items()):
            for old in OLD_JOB_IDS:
                ddl = ddl.replace(old, target_job_id)
            try:
                spark.sql(ddl)
                del pending[name]
                print(f"  applied {name}")
                progress = True
            except Exception as e:
                still[name] = str(e)[:180]
        if not progress:
            break
    if pending:
        print(f"STILL DEFERRED: {pending}")
else:
    print("all captured ops views already present")

# COMMAND ----------

# DBTITLE 1,Verification suite
# Cell 4 — verification suite (each check recorded, summary raises on any FAIL)
results = []
def check(name, fn):
    try:
        detail = fn()
        results.append((name, "PASS", detail))
    except Exception as e:
        results.append((name, "FAIL", str(e)[:200]))

def chk_runlog():
    bad = spark.sql(f"""SELECT count(*) FROM {CAT}.audit.run_log
        WHERE status <> 'success'""").first()[0]
    assert bad == 0, f"{bad} failed rows in run_log"
    n = spark.sql(f"SELECT count(*) FROM {CAT}.audit.run_log").first()[0]
    return f"{n} run_log rows, 0 failures"

def chk_silver(src):
    def _f():
        n = spark.sql(f"SELECT count(*) FROM {CAT}.silver.{src}").first()[0]
        assert n > 0, "silver table empty"
        return f"{n} silver rows"
    return _f

def chk_pii():
    df = spark.sql(f"SELECT email FROM {CAT}.silver.src_001_customers LIMIT 3").collect()
    vals = [r.email for r in df if r.email]
    assert vals, "no email values returned"
    assert all(("*" in v) or ("REDACTED" in v.upper()) or ("sha" in v.lower()) for v in vals), \
        f"email does not look masked: {vals}"
    return f"masked reads OK, e.g. {vals[0]}"

def chk_view(fqn):
    def _f():
        n = spark.sql(f"SELECT count(*) FROM {fqn}").first()[0]
        return f"{n} rows"
    return _f

def chk_mv_pipeline_kpis():
    df = spark.sql(f"""SELECT `Run Status` AS run_status, MEASURE(`Total Runs`) AS total_runs
        FROM {CAT}.ops.mv_pipeline_kpis GROUP BY `Run Status`""").collect()
    assert df, "metric view returned no rows"
    return ", ".join(f"{r.run_status}={r.total_runs}" for r in df)

def chk_dashboard_kpi_cards():
    sql = f"SELECT active_sources FROM {CAT}.ops.v_ops_kpi_summary LIMIT 1"
    r = spark.sql(sql).first()
    assert r is not None and r[0] > 0, "v_ops_kpi_summary empty"
    return f"active_sources={r[0]}"

def chk_dashboard_runs_over_time():
    n = spark.sql(f"""SELECT count(*) FROM (
        SELECT date_trunc('hour', start_ts) AS run_hour, status AS run_status, count(*) AS runs
        FROM {CAT}.ops.v_pipeline_runs GROUP BY 1, 2)""").first()[0]
    assert n > 0, "runs_over_time query returned 0 rows"
    return f"{n} rows"

check("run_log all success", chk_runlog)
for src in SAMPLE_SOURCES:
    check(f"silver rows {src}", chk_silver(src))
check("PII masks (src_001 email)", chk_pii)
check("ops.v_pipeline_runs", chk_view(f"{CAT}.ops.v_pipeline_runs"))
check("ops.v_ops_kpi_summary", chk_view(f"{CAT}.ops.v_ops_kpi_summary"))
check("ops.v_dq_rule_metrics", chk_view(f"{CAT}.ops.v_dq_rule_metrics"))
check("ops.v_quarantine_detail", chk_view(f"{CAT}.ops.v_quarantine_detail"))
check("ops.v_storage_footprint", chk_view(f"{CAT}.ops.v_storage_footprint"))
check("ops.v_file_lifecycle_cost", chk_view(f"{CAT}.ops.v_file_lifecycle_cost"))
check("mv_pipeline_kpis (MEASURE)", chk_mv_pipeline_kpis)
check("dashboard dataset: kpi_cards", chk_dashboard_kpi_cards)
check("dashboard dataset: runs_over_time", chk_dashboard_runs_over_time)

print("\n================ SMOKE TEST SUMMARY ================")
failed = 0
for name, status, detail in results:
    print(f"  [{status}] {name}: {detail}")
    failed += (status == "FAIL")
print(f"\n{len(results) - failed}/{len(results)} checks passed")
assert failed == 0, f"{failed} smoke test checks FAILED — review output above before going live."

# COMMAND ----------


