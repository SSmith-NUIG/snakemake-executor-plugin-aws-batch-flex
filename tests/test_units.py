import os
import re
import subprocess
import sys
import types
import pytest
from snakemake_interface_common.exceptions import WorkflowError
from snakemake_executor_plugin_aws_batch_flex.sizing import fargate_size, job_requirements
from snakemake_executor_plugin_aws_batch_flex.bootstrap import build_prelude
from snakemake_executor_plugin_aws_batch_flex.jobdefs import normalize_image as _normalize_image


def test_fargate_rounding():
    assert fargate_size(1, 3000) == ("1", 3072)
    assert fargate_size(3, 1000) == ("4", 8192)
    with pytest.raises(WorkflowError):
        fargate_size(32, 1000)


def test_requirements():
    r = job_requirements({"mem_mb": 4000, "runtime": 30, "gpu": 2}, 8, "ec2")
    assert (r.vcpu, r.memory_mib, r.gpu, r.timeout_seconds) == ("8", 4256, 2, 1800)
    assert job_requirements({}, 1, "ec2").memory_mib == 2048
    assert job_requirements({"mem_mb": 4000}, 1, "ec2", 0).memory_mib == 4000
    assert job_requirements({"mem_mib": 1000}, 1, "fargate").memory_mib == 2048
    assert job_requirements({"mem_mib": 1900}, 1, "fargate").memory_mib == 3072
    with pytest.raises(WorkflowError):
        job_requirements({"gpu": 1}, 1, "fargate")


def test_image_normalisation():
    assert _normalize_image("docker://ubuntu:24.04") == "ubuntu:24.04"
    assert _normalize_image("quay.io/x/y:1") == "quay.io/x/y:1"
    with pytest.raises(WorkflowError):
        _normalize_image("shub://x/y")


@pytest.mark.parametrize("mode", ["auto", "always", "never"])
def test_prelude_is_valid_posix_sh(mode, tmp_path):
    f = tmp_path / "p.sh"
    f.write_text(build_prelude(mode, "9.27.0", ["snakemake==9.27.0", "pkg==1"], "3.12"))
    assert subprocess.run(["sh", "-n", str(f)]).returncode == 0



def test_image_registry():
    from snakemake_executor_plugin_aws_batch_flex.jobdefs import image_registry, is_ecr
    assert image_registry("ubuntu:24.04") == "docker.io"
    assert image_registry("staphb/bwa:0.7.19") == "docker.io"
    assert image_registry("quay.io/biocontainers/bwa:0.7.17") == "quay.io"
    assert image_registry("localhost:5000/x") == "localhost:5000"
    assert is_ecr(image_registry("123456789012.dkr.ecr.eu-west-1.amazonaws.com/tool:1"))
    assert not is_ecr("quay.io")


def test_known_problem_hints():
    from snakemake_executor_plugin_aws_batch_flex.hints import known_problem_hints as hints
    two = hints(["snakemake: error: unrecognized arguments: --storage-gcs-project x --storage-http-retries 5"])
    assert len(two) == 2 and "snakemake-storage-plugin-gcs" in two[0] and "plugin-http" in two[1]
    assert "versions are probably too far apart" in hints(["error: unrecognized arguments: --new-flag"])[0]
    h = hints(['ModuleNotFoundError in file "x/common.smk", line 3:', "ModuleNotFoundError: No module named 'pandas'"])
    assert len(h) == 1 and "update-ami.sh --extra-package pandas" in h[0]
    h = hints(["botocore.exceptions.ClientError: An error occurred (403) when calling the HeadObject operation: Forbidden"])
    assert len(h) == 1 and "job role" in h[0] and "s3_prefix" in h[0]
    assert "ran out of disk" in hints(["cp: error writing 'x': No space left on device"])[0]
    h = hints(["TypeError: StringDtype.__init__() takes from 1 to 2 positional arguments but 3 were given"])
    assert len(h) == 1 and ".tolist()" in h[0]
    h = hints(["SyntaxError: source code cannot contain null bytes"])
    assert len(h) == 1 and "batch_entrypoint" in h[0]
    assert hints(["all fine"]) == []


def test_version_note():
    from snakemake_executor_plugin_aws_batch_flex.preflight import version_note
    assert version_note(None, "9.27.0") == (None, None)
    assert version_note("9.27.0", "9.27.0") == (None, None)
    assert version_note("9.20.0", "9.27.0")[0] == "info"
    assert version_note("9.0.1", "9.27.0")[0] == "warning"
    assert version_note("10.0.0", "9.27.0")[0] == "warning"


class _Stub:
    def __init__(self, **calls): self.calls = calls
    def __getattr__(self, name):
        r = self.calls[name]
        if isinstance(r, Exception):
            def fail(**kw): raise r
            return fail
        return lambda **kw: r


def test_ami_snakemake_version_paths():
    from botocore.exceptions import ClientError
    from snakemake_executor_plugin_aws_batch_flex.preflight import ami_snakemake_version
    q = {"jobQueues": [{"computeEnvironmentOrder": [{"computeEnvironment": "ce"}]}]}
    tagged = {"Images": [{"Tags": [{"Key": "SnakemakeVersion", "Value": "9.27.0"}]}]}
    override = _Stub(describe_job_queues=q, describe_compute_environments={"computeEnvironments": [
        {"computeResources": {"ec2Configuration": [{"imageIdOverride": "ami-1"}]}}]})
    assert ami_snakemake_version(override, _Stub(describe_images=tagged), "q") == "9.27.0"
    via_lt = _Stub(describe_job_queues=q, describe_compute_environments={"computeEnvironments": [
        {"computeResources": {"launchTemplate": {"launchTemplateId": "lt-1", "version": "$Latest"}}}]})
    ec2 = _Stub(describe_images=tagged, describe_launch_template_versions={
        "LaunchTemplateVersions": [{"LaunchTemplateData": {"ImageId": "ami-2"}}]})
    assert ami_snakemake_version(via_lt, ec2, "q") == "9.27.0"
    assert ami_snakemake_version(override, _Stub(describe_images={"Images": [{"Tags": []}]}), "q") is None
    denied = ClientError({"Error": {"Code": "UnauthorizedOperation"}}, "DescribeImages")
    assert ami_snakemake_version(override, _Stub(describe_images=denied), "q") is None


def test_usage_summary():
    from snakemake_executor_plugin_aws_batch_flex.usage import Usage
    u = Usage()
    hour = 3600 * 1000
    # a Spot job retried once: both attempts count
    u.add("align", {"attempts": [{"startedAt": 0, "stoppedAt": hour}, {"startedAt": hour, "stoppedAt": 2 * hour}]},
          4, 8192, "ec2")
    u.add("qc", {"startedAt": 0, "stoppedAt": hour}, 1, 2048, "fargate")
    u.add("qc", {"status": "FAILED"}, 1, 2048, "fargate")  # never started
    t = u.table()
    align = next(l for l in t.splitlines() if l.strip().startswith("align")).split()
    assert align[1:5] == ["1", "8.00", "16.00", "4"]  # jobs, vCPU-h, GiB-h, vCPUs: no prices
    assert "USD" not in t and "costs: AWS Billing, by the jobs' tags snakemake-run-id" in t
    qc = next(l for l in t.splitlines() if l.strip().startswith("qc")).split()
    assert qc[1:4] == ["2", "1.00", "2.00"]
    assert "total" in t
    assert Usage().table() is None


def test_usage_hints_at_grouping_many_short_jobs():
    from snakemake_executor_plugin_aws_batch_flex.usage import Usage
    u = Usage()
    for _ in range(25):
        u.add("tiny", {"startedAt": 0, "stoppedAt": 5000}, 1, 1024, "ec2")
    for _ in range(25):
        u.add("long", {"startedAt": 0, "stoppedAt": 600000}, 1, 1024, "ec2")
    for _ in range(5):
        u.add("few", {"startedAt": 0, "stoppedAt": 5000}, 1, 1024, "ec2")
    t = u.table()
    assert "Hint: tiny ran 25 jobs of 5 s each" in t
    assert "Hint: long" not in t and "Hint: few" not in t


def test_only_own_rule_settings():
    import base64

    from snakemake_executor_plugin_aws_batch_flex.patches import only_own_rule_settings as f

    def b(s):
        return "base64//" + base64.b64encode(s.encode()).decode()

    cmd = (f"python -m snakemake --set-resources {b('star:mem_mb=48000')} {b('fastp:runtime=60')} "
           f"{b('fastp:mem_mb=8000 + ((attempt - 1) * 5000)')} --set-threads {b('star=18')} 'fastp=4' "
           "--default-storage-provider 's3' --mode 'remote'")
    assert f(cmd, ["fastp"]) == (
        f"python -m snakemake --set-resources {b('fastp:runtime=60')} "
        f"{b('fastp:mem_mb=8000 + ((attempt - 1) * 5000)')} --set-threads 'fastp=4' "
        "--default-storage-provider 's3' --mode 'remote'")
    # no setting for the job's rule: the option goes; a group job keeps each of its rules
    assert f(cmd, ["other"]) == "python -m snakemake --default-storage-provider 's3' --mode 'remote'"
    assert f(cmd, ["star", "fastp"]) == cmd
    # a value it can't read is kept
    assert f("x --set-threads base64//@@@ --force", ["a"]) == "x --set-threads base64//@@@ --force"
    assert f("python -m snakemake --force", ["a"]) == "python -m snakemake --force"


def test_keep_unneeded_temp():
    from snakemake_executor_plugin_aws_batch_flex.patches import keep_unneeded_temp as k
    cmd = "python -m snakemake --target-jobs a: --unneeded-temp-files x.db 'y z.db' --force --cores all"
    assert k(cmd) == "python -m snakemake --target-jobs a: --force --cores all"
    assert k("python -m snakemake --unneeded-temp-files a.db") == "python -m snakemake"
    assert k("python -m snakemake --force") == "python -m snakemake --force"


def test_s3_directory_is_looked_up_again():
    import pytest
    s3 = pytest.importorskip("snakemake_storage_plugin_s3")
    from botocore.exceptions import ClientError
    from snakemake_executor_plugin_aws_batch_flex.patches import recheck_s3_directories as _recheck_s3_directories
    _recheck_s3_directories()
    _recheck_s3_directories()  # patching twice is harmless

    class Obj:
        exists, is_dir = s3.StorageObject.exists, s3.StorageObject.is_dir
        def __init__(self):
            self._is_dir, self.keys, self.listed = None, [], 0
        def get_subkeys(self):
            self.listed += 1
            return iter(self.keys)
        def bucket_exists(self):
            return True
        def s3obj(self):  # no plain object of this name: a directory, or nothing yet
            def load():
                raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
            return types.SimpleNamespace(load=load)

    o = Obj()
    assert o.exists() is False  # before the job: no files under the prefix
    o.keys = ["star_genome/SA"]  # the job uploaded the directory
    assert o.exists() is True
    o.keys = []  # a failed job's directory output, removed: missing, so its mtime() isn't trusted
    assert o.exists() is False
    # what mtime() and size() ask for every file: answered from memory, no extra S3 request
    f = Obj()
    assert f.is_dir() is False and f.is_dir() is False and f.listed == 1


def test_memory_suggestions():
    from snakemake_executor_plugin_aws_batch_flex.usage import Usage
    u = Usage()
    d = {"startedAt": 0, "stoppedAt": 1000}
    u.add("big", d, 1, 8448, "ec2")     # asked 8 GiB + overhead, used 1 GiB: wasted
    u.add("tight", d, 1, 4352, "ec2")   # asked 4 GiB + overhead, used 3.9 GiB: at risk
    u.add("fine", d, 1, 4352, "ec2")    # used 2.5 GiB: leave it
    u.peaks.update({"big": [1024.0, 900.0], "tight": [3900.0], "fine": [2500.0]})
    tips = u.suggestions(256)
    # big: 1024 * 1.3 -> 1400 MiB container, minus 256 for Snakemake = 1144 MiB = 1200 MB
    assert tips == {"big": 1200, "fine": 3200, "tight": 5100}
    t = u.table(256)
    assert "set-resources:\n  big:\n    mem_mb: 1200    # job gets 1400 MiB; had 8448, peak 1024\n  fine:" in t
    import yaml
    block = t[t.index("set-resources:"):]
    assert yaml.safe_load(block)["set-resources"]["tight"] == {"mem_mb": 5100}  # pastes as YAML
    assert "busy" in t and "disk GiB" in t


def test_sources_patch_leaves_other_executors_alone(tmp_path, monkeypatch):
    """Snakemake imports every executor plugin; the get_sources patch only acts for this one."""
    import types

    import snakemake.api  # noqa: F401  (loads Snakemake in the order its CLI does)
    from snakemake.dag import DAG

    from snakemake_executor_plugin_aws_batch_flex import patches

    patches.skip_remote_module_scripts()  # in case the plugin was imported before Snakemake

    monkeypatch.chdir(tmp_path)
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "samples.tsv").write_text("s\n")
    (tmp_path / "Snakefile").write_text("")
    monkeypatch.setattr(DAG.get_sources, "__wrapped__", lambda self: {"Snakefile"})

    def dag(executor):
        wf = types.SimpleNamespace(executor_plugin=types.SimpleNamespace(name=executor), rules=[])
        return types.SimpleNamespace(workflow=wf)

    assert DAG.get_sources(dag("slurm")) == {"Snakefile"}
    assert DAG.get_sources(dag("aws-batch-flex")) == {"Snakefile", "config/samples.tsv"}


def test_cancel_terminates_jobs_in_parallel_and_goes_on_after_errors():
    # also j20, which Snakemake leaves out of the list while it checks on it
    import threading, time, types
    from botocore.exceptions import ClientError
    from snakemake_executor_plugin_aws_batch_flex.executor import Executor

    done, warnings, lock = [], [], threading.Lock()

    def terminate_job(jobId, reason):
        time.sleep(0.2)
        if jobId == "j3":
            raise ClientError({"Error": {"Code": "ClientException", "Message": "gone"}}, "TerminateJob")
        with lock:
            done.append(jobId)

    me = types.SimpleNamespace(batch=types.SimpleNamespace(terminate_job=terminate_job),
                               logger=types.SimpleNamespace(warning=warnings.append), _unfinished={"j1", "j20"})
    jobs = [types.SimpleNamespace(external_jobid=f"j{i}") for i in range(20)]
    start = time.time()
    Executor.cancel_jobs(me, jobs)
    assert time.time() - start < 2  # one at a time would take 4 s
    assert sorted(done) == sorted(f"j{i}" for i in range(21) if i != 3)  # j1 once
    assert len(warnings) == 1 and "j3" in warnings[0]


def test_reproducible_installs():
    from snakemake_executor_plugin_aws_batch_flex import hostenv
    from snakemake_executor_plugin_aws_batch_flex.bootstrap import UV_VERSION, locked
    from snakemake_executor_plugin_aws_batch_flex.jobdefs import mutable_tag

    # jobs that install Snakemake at start: a pinned uv, and packages as of the run's start
    p = build_prelude("always", "9.27.0", ["snakemake==9.27.0"], "3.12", resolved_at="2026-10-28T09:00:00Z")
    assert f"astral.sh/uv/{UV_VERSION}/install.sh" in p and f"uv=={UV_VERSION}" in p
    assert "--exclude-newer 2026-10-28T09:00:00Z snakemake==9.27.0" in p
    assert "--exclude-newer" not in build_prelude("always", "9.27.0", ["snakemake==9.27.0"], "3.12")
    # the AMI's env: exactly this machine's versions, all the way down
    pins, _skipped = locked(["snakemake"])
    assert any(p.startswith("snakemake==") for p in pins) and any(p.startswith("pyyaml==") for p in pins)
    script = hostenv.install_script("/opt/env", "3.12", ["snakemake==9.27.0"], pins)
    assert '-c "$ENV/constraints.txt"' in script and "\npyyaml==" in script
    assert f"astral.sh/uv/{UV_VERSION}/install.sh" in script and "astral.sh/uv/install.sh" not in script
    conda = hostenv.conda_script("/opt/miniforge3", [])
    assert hostenv.MINIFORGE in conda and "sha256sum -c" in conda and "latest" not in conda
    # images whose contents can change under the same name
    assert mutable_tag("debian") and mutable_tag("quay.io/x/y:latest") and mutable_tag("localhost:5000/img")
    assert not mutable_tag("debian:12") and not mutable_tag("localhost:5000/img:1.0")
    assert not mutable_tag("debian@sha256:" + "0" * 64)


def test_jobs_log_their_image_id(tmp_path, monkeypatch, capsys):
    import json
    from snakemake_executor_plugin_aws_batch_flex import jobmonitor
    meta = tmp_path / "meta.json"
    meta.write_text(json.dumps({"Image": "debian:12", "ImageID": "sha256:abc"}))
    monkeypatch.setenv("ECS_CONTAINER_METADATA_URI_V4", meta.as_uri())
    jobmonitor.log_image()
    assert "[snakemake-batch] image debian:12 id=sha256:abc" in capsys.readouterr().err


def test_versions_that_dont_fit_are_not_pinned(monkeypatch):
    import types
    from snakemake_executor_plugin_aws_batch_flex import bootstrap
    dists = {"top": ("1.0", ["dep>=2,<3", "other; extra == 'x'"]), "dep": ("3.1", []),
             "other": ("1.0", []), "local": ("1.0+cu12", [])}

    def distribution(name):
        if name not in dists:
            raise bootstrap.md.PackageNotFoundError(name)
        return types.SimpleNamespace(version=dists[name][0], requires=dists[name][1])

    monkeypatch.setattr(bootstrap.md, "distribution", distribution)
    # dep 3.1 breaks top's dep<3 (an environment mixed by hand); other is only for an extra
    assert bootstrap.locked(["top", "local"]) == (["top==1.0"], ["dep==3.1", "local==1.0+cu12"])


def test_rules_whose_jobs_ran_out_get_no_memory_suggestion(tmp_path, monkeypatch):
    from snakemake_executor_plugin_aws_batch_flex import jobmonitor
    from snakemake_executor_plugin_aws_batch_flex.usage import Usage
    (tmp_path / "memory.events").write_text("low 0\nhigh 0\nmax 3\noom 1\noom_kill 2\n")
    monkeypatch.setattr(jobmonitor, "CGROUP", str(tmp_path))
    assert jobmonitor._oom_kills() == 2
    monkeypatch.setattr(jobmonitor, "CGROUP", str(tmp_path / "none"))
    assert jobmonitor._oom_kills() is None

    u = Usage()
    for rule in ("ok", "killed"):
        u.add(rule, {"startedAt": 0, "stoppedAt": 1000}, 1, 4352, "ec2")
        u.add_log(rule, "g", rule)
    logs = {"ok": "peak-memory-bytes=1073741824 peak-cpus=1.00 oom-kills=0",
            "killed": "peak-memory-bytes=4294967296 peak-cpus=1.00 oom-kills=2"}
    client = types.SimpleNamespace(get_log_events=lambda logGroupName, logStreamName, **kw: {
        "events": [{"message": "[snakemake-batch] " + logs[logStreamName]}]})
    u.fetch_peaks(client)
    assert set(u.suggestions(256)) == {"ok"}
    assert "Hint: in killed's jobs, Linux killed 2 process(es) for lack of memory" in u.table(256)


def test_big_runs_sample_jobs_from_the_whole_run():
    from snakemake_executor_plugin_aws_batch_flex import usage
    u = usage.Usage()
    for i in range(usage.ALL_PEAKS + 100):  # the first jobs took the most memory
        u.add("align", {"startedAt": 0, "stoppedAt": 1000}, 1, 4352, "ec2")
        u.add_log("align", "g", str(i))
    client = types.SimpleNamespace(get_log_events=lambda logGroupName, logStreamName, **kw: {
        "events": [{"message": f"[snakemake-batch] peak-memory-bytes={(4000 - int(logStreamName)) << 20}"}]})
    u.fetch_peaks(client)
    assert len(u.peaks["align"]) == usage.PEAK_SAMPLE and max(u.peaks["align"]) == 4000


def test_transfer_sizes():
    from snakemake_executor_plugin_aws_batch_flex.transfer import _rate
    assert (_rate(0, 1), _rate(12, 0.01), _rate(4300, 0.01)) == ("", "12 bytes", "4.3 kB")
    assert _rate(250_000_000, 10) == "250.0 MB in 10 s (25.0 MB/s)"


def test_hint_for_a_script_that_wasnt_sent():
    from snakemake_executor_plugin_aws_batch_flex.hints import known_problem_hints as hints
    py = ["python: can't open file '/tmp/snakemake-job-7/scripts/synthetic/gen.py': [Errno 2] No such file or directory"]
    r = ["Fatal error: cannot open file 'scripts/plot.R': No such file or directory"]
    sh = ["bash: tools/run.sh: No such file or directory"]
    dash = ["sh: 0: cannot open scripts/a.sh: No such file"]
    old_dash = ["sh: 0: Can't open bin/b.sh"]
    for lines, name in ((py, "scripts/synthetic/gen.py"), (r, "scripts/plot.R"), (sh, "tools/run.sh"),
                        (dash, "scripts/a.sh"), (old_dash, "bin/b.sh")):
        h = hints(lines)
        assert len(h) == 1 and f"{name} wasn't sent to the job" in h[0] and "git-ignored" in h[0], h
    # a data file R can't read is something else
    assert not hints(["Error in file(file, \"rt\") : cannot open file 'data/x.csv': No such file or directory"])


def test_settings_are_checked_before_anything_reaches_aws():
    from snakemake_executor_plugin_aws_batch_flex.settings import (ExecutorSettings, normalized, registry_secrets,
                                                                   validate, volume_mounts)

    def check(**kw):
        return validate(normalized(ExecutorSettings(queue="q", **kw)))

    check()  # the defaults are fine
    secret, ex = "arn:aws:secretsmanager:eu-west-1:1:secret:hub", "arn:aws:iam::1:role/exec"
    bad = [({"platform": "lambda"}, "platform must be 'ec2' or 'fargate'"),
           ({"bootstrap": "sometimes"}, "bootstrap must be"),
           ({"script_python": "mine"}, "script-python must be"),
           ({"orphan_jobs": "kill"}, "orphan-jobs must be"),
           ({"assign_public_ip": "yes"}, "assign-public-ip must be"),
           ({"conda_cache": "somewhere"}, "must be none, instance or an s3:// URL"),
           ({"oom_memory_factor": 0.5}, "oom-memory-factor must be a number from 1 or more"),
           ({"spot_retries": 10}, "spot-retries must be a number from 0 to 9"),
           ({"ephemeral_storage_gib": 500}, "ephemeral-storage-gib must be a number from 21 to 200"),
           ({"volumes": ["/scratch"]}, "expected HOST:CONTAINER[:ro]"),
           ({"registry_credentials": ["docker.io"]}, "expected REGISTRY=SECRET_ARN"),
           ({"registry_credentials": [f"docker.io={secret}"]}, "needs --aws-batch-flex-execution-role-arn"),
           ({"registry_credentials": [f"123456789012.dkr.ecr.eu-west-1.amazonaws.com={secret}"],
             "execution_role_arn": ex}, "is ECR"),
           ({"secrets": ["TOKEN"], "execution_role_arn": ex}, "expected NAME=ARN"),
           ({"secrets": ["MY-TOKEN=arn:aws:ssm:eu-west-1:1:parameter/t"], "execution_role_arn": ex}, "expected NAME=ARN"),
           ({"secrets": ["TOKEN=arn:aws:s3:::bucket/t"], "execution_role_arn": ex}, "expected NAME=ARN"),
           ({"secrets": ["TOKEN=arn:aws:ssm:eu-west-1:1:parameter/t"]}, "needs --aws-batch-flex-execution-role-arn")]
    for kw, msg in bad:
        with pytest.raises(WorkflowError, match=re.escape(msg)):
            check(**kw)
    s = check(volumes=["/scratch:/scratch", "/ref:/ref:ro"], registry_credentials=[f"Index.Docker.io={secret}"],
              execution_role_arn=ex)
    assert volume_mounts(s) == [("/scratch", "/scratch", False), ("/ref", "/ref", True)]
    assert registry_secrets(s) == {"docker.io": secret}
    from snakemake_executor_plugin_aws_batch_flex.settings import secret_refs
    s = check(secrets=["TOKEN=arn:aws:ssm:eu-west-1:1:parameter/t", f"HUB = {secret}"], execution_role_arn=ex)
    assert secret_refs(s) == {"TOKEN": "arn:aws:ssm:eu-west-1:1:parameter/t", "HUB": secret}


def test_aws_errors_are_told_apart_by_their_codes(monkeypatch, tmp_path):
    from botocore.exceptions import ClientError
    from snakemake_executor_plugin_aws_batch_flex import condacache
    from snakemake_executor_plugin_aws_batch_flex.executor import _not_allowed

    def err(code, msg=""):
        return ClientError({"Error": {"Code": code, "Message": msg}}, "Op")

    raised = []
    s3 = types.SimpleNamespace(download_file=lambda b, k, d: (_ for _ in ()).throw(raised[-1]))
    monkeypatch.setattr(condacache, "_s3", lambda url: (s3, "b", "k"))
    raised.append(err("404"))
    assert condacache._fetch("s3://b/k", str(tmp_path / "x")) is False  # not cached yet: build
    raised.append(err("403", "Forbidden"))
    with pytest.raises(ClientError):  # not allowed: say so, don't pretend it isn't cached
        condacache._fetch("s3://b/k", str(tmp_path / "x"))

    assert _not_allowed(err("AccessDeniedException"))
    assert _not_allowed(err("ClientException", "User: x is not authorized to perform: iam:PassRole"))
    assert not _not_allowed(err("ClientException", "Job queue q does not exist"))


def test_a_workaround_for_changed_code_is_not_applied_but_noted():
    from snakemake_executor_plugin_aws_batch_flex import patches

    def changed(self, job, wildcards, files):  # say Snakemake added a parameter
        pass

    assert patches.fits(lambda self, job, files, include=None: 0, ["self", "job", "files"], "W1")
    assert not patches.fits(changed, ["self", "job", "files"], "W2")
    try:
        assert "W2" in patches.NOT_APPLIED and "W1" not in patches.NOT_APPLIED
    finally:
        patches.NOT_APPLIED.remove("W2")


def test_extra_packages_are_pinned_too():
    import importlib.metadata as md
    from snakemake_executor_plugin_aws_batch_flex import hostenv
    here = md.version("pytest")  # any package installed here with dependencies of its own
    pins = hostenv.default_constraints([], ["pytest"])
    assert f"pytest=={here}" in pins and any(p.startswith("pluggy==") for p in pins)
    # asked for a version this machine doesn't have: not pinned, so the install doesn't fail
    assert not any(p.startswith("pytest==") for p in hostenv.default_constraints([], ["pytest<1"]))


def test_numpy_that_cant_load_in_the_image_looks_not_installed(tmp_path):
    from snakemake_executor_plugin_aws_batch_flex.bootstrap import job_tools_source
    (tmp_path / "numpy").mkdir()  # as the AMI's numpy behaves in an image without libstdc++
    (tmp_path / "numpy" / "__init__.py").write_text(
        'raise ImportError("Original error was: libstdc++.so.6: cannot open shared object file")')
    (tmp_path / "tools.py").write_text(job_tools_source())
    code = ("ns = {}; exec(open('tools.py').read(), ns); ns['make_numpy_loadable']()\n"
            "for m in ('numpy', 'pandas'):\n"
            "    try: __import__(m)\n"
            "    except ModuleNotFoundError: print(m, 'not installed')\n")
    r = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, env=dict(os.environ, PYTHONPATH=str(tmp_path)),
                       capture_output=True, text=True)
    assert r.stdout.split("\n")[:2] == ["numpy not installed", "pandas not installed"], r.stdout + r.stderr
    assert "can't load in this image" in r.stderr and "libstdc++.so.6" in r.stderr


def test_numpy_gets_the_amis_conda_libstdcxx_first(tmp_path, monkeypatch):
    import ctypes
    from snakemake_executor_plugin_aws_batch_flex import jobfixes
    root = tmp_path / "miniforge3"
    (root / "condabin").mkdir(parents=True)
    (root / "lib").mkdir()
    for lib in ("libgcc_s.so.1", "libstdc++.so.6"):
        (root / "lib" / lib).write_text("")
    monkeypatch.setenv("PATH", f"/usr/bin:{root / 'condabin'}")  # as bootstrap.conda_snippet puts it
    loaded = []
    monkeypatch.setattr(ctypes, "CDLL", lambda path, mode=0: loaded.append((path, mode)))
    jobfixes.make_numpy_loadable()
    # libgcc_s first (libstdc++ needs it), both for the whole process, before numpy is imported
    assert loaded == [(str(root / "lib" / "libgcc_s.so.1"), ctypes.RTLD_GLOBAL),
                      (str(root / "lib" / "libstdc++.so.6"), ctypes.RTLD_GLOBAL)]
    monkeypatch.setenv("PATH", "/usr/bin")
    loaded.clear()
    jobfixes.make_numpy_loadable()  # no conda mounted: nothing to load
    assert loaded == []


def test_each_library_the_image_lacks_comes_from_the_amis_conda(tmp_path):
    from snakemake_executor_plugin_aws_batch_flex.bootstrap import job_tools_source
    root = tmp_path / "miniforge3"
    (root / "condabin").mkdir(parents=True)
    (root / "lib").mkdir()
    for lib in ("libgcc_s.so.1", "libstdc++.so.6", "libz.so.1"):
        (root / "lib" / lib).write_text("")
    # as the AMI's numpy behaves in samtools' bioconda image: libz missing, until it's loaded
    (tmp_path / "pkgs" / "numpy").mkdir(parents=True)
    (tmp_path / "pkgs" / "numpy" / "__init__.py").write_text(
        "import builtins\n"
        "if 'libz.so.1' not in getattr(builtins, 'loaded', []):\n"
        "    raise ImportError('Original error was: libz.so.1: cannot open shared object file')\n")
    (tmp_path / "tools.py").write_text(job_tools_source())
    code = ("import builtins, ctypes, os\n"
            "builtins.loaded = []\n"
            "ctypes.CDLL = lambda path, mode=0: builtins.loaded.append(os.path.basename(path))\n"
            "ns = {}; exec(open('tools.py').read(), ns); ns['make_numpy_loadable']()\n"
            "import numpy\n"
            "print('loaded', builtins.loaded)\n")
    env = dict(os.environ, PYTHONPATH=str(tmp_path / "pkgs"), PATH=f"/usr/bin:/bin:{root / 'condabin'}")
    r = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "loaded ['libgcc_s.so.1', 'libstdc++.so.6', 'libz.so.1']" in r.stdout
    assert "can't load in this image" not in r.stderr


def test_s3_directories_move_many_files_at_a_time(tmp_path, monkeypatch):
    import threading
    import time
    from pathlib import Path

    import boto3
    import pytest
    s3 = pytest.importorskip("snakemake_storage_plugin_s3")
    from snakemake_executor_plugin_aws_batch_flex import jobfixes

    calls, busy, most = [], [0], [0]
    lock = threading.Lock()

    class Client:  # what the patch sends; each call takes a moment, to see them overlap
        def _call(self, *what):
            with lock:
                busy[0] += 1
                most[0] = max(most[0], busy[0])
            time.sleep(0.01)
            with lock:
                busy[0] -= 1
                calls.append(what)

        def upload_file(self, filename, bucket, key):
            self._call("put", bucket, key)

        def download_file(self, bucket, key, filename):
            Path(filename).write_text(key)
            self._call("get", key)

        def delete_objects(self, Bucket, Delete):
            self._call("delete", len(Delete["Objects"]))

    monkeypatch.setattr(boto3, "client", lambda *a, **k: Client())
    assert jobfixes.parallel_s3_directories() is None
    assert jobfixes.parallel_s3_directories() is None  # patching twice is harmless

    out = tmp_path / "report"
    (out / "data").mkdir(parents=True)
    for i in range(200):
        (out / "data" / f"{i}.js").write_text("x")
    settings = types.SimpleNamespace(endpoint_url=None, region="eu-west-1", access_key=None, secret_key=None,
                                     token=None, signature_version=None, retries=5)

    class Provider:  # a real one, unlike a SimpleNamespace, can be weakly referenced
        pass
    provider = Provider()
    provider.settings = settings

    class Obj:
        bucket, key, _is_dir = "b", "proj/results/report", None
        def __init__(self, local): self.local, self.provider = local, provider
        def local_path(self): return self.local
        def bucket_exists(self): return True
        def is_dir(self): return True
        def get_subkeys(self):
            return [types.SimpleNamespace(key=k) for _, _, k in [c for c in calls if c[0] == "put"]]

    o = Obj(out)
    s3.StorageObject.store_object(o)
    puts = [c for c in calls if c[0] == "put"]
    assert len(puts) == 200 and ("put", "b", "proj/results/report/data/7.js") in puts and o._is_dir is True
    assert most[0] > 8  # many at a time, not one by one
    s3.StorageObject.retrieve_object(Obj(tmp_path / "copy"))
    assert (tmp_path / "copy" / "data" / "7.js").read_text() == "proj/results/report/data/7.js"
    s3.StorageObject.remove(o)
    assert [c for c in calls if c[0] == "delete"] == [("delete", 200)]  # one request, not 200

    # a single file is the plugin's own business
    o = Obj(tmp_path / "copy" / "data" / "7.js")
    o.is_dir = lambda: False
    o.s3obj = lambda: types.SimpleNamespace(upload_file=lambda p: calls.append(("plugin's own", str(p))))
    s3.StorageObject.store_object(o)
    assert calls[-1][0] == "plugin's own"


def test_plain_local_paths_where_each_storage_file_is_kept(tmp_path, monkeypatch):
    from pathlib import Path
    from snakemake_interface_storage_plugins.storage_object import StorageObjectBase
    from snakemake_executor_plugin_aws_batch_flex import jobfixes
    monkeypatch.setattr(StorageObjectBase, "local_path", StorageObjectBase.local_path)  # restored after
    monkeypatch.chdir(tmp_path)
    assert jobfixes.plain_local_paths(["--cores", "1", "--default-storage-prefix", "s3://b/proj/"]) is None

    class Obj:
        _overwrite_local_path = None
        provider = types.SimpleNamespace(local_prefix=Path(".snakemake/storage"))
        def __init__(self, query): self.query = query
        def local_suffix(self): return "usual"

    def where(query):
        return StorageObjectBase.local_path(Obj(query))

    usual = Path(".snakemake/storage/usual")
    assert where("s3://b/proj/results/x.bam") == tmp_path / "results" / "x.bam"
    assert where("s3://b/proj//data/refs/g.fa") == Path("/data/refs/g.fa")  # an absolute path
    assert where("s3://b/proj//etc/hosts") == usual  # never into system folders
    assert where("s3://b/other/x") == usual and where("s3://b/proj/../x") == usual


def _failed_job_info():
    from snakemake_executor_plugin_aws_batch_flex.executor import Submitted
    job = types.SimpleNamespace(log=[], attempt=1, restart_times=0, jobid=1, name="r", is_group=lambda: False)
    return types.SimpleNamespace(job=job, external_jobid="j1",
                                 aux={"smkflex": Submitted("img", "q", "ec2", 1.0, 2048, 2048)})


def test_failure_message_for_a_job_that_never_had_a_log():
    # an image that can't be pulled: the job fails before it has a log stream
    from snakemake_executor_plugin_aws_batch_flex.executor import Executor
    me = types.SimpleNamespace(settings=types.SimpleNamespace(oom_memory_factor=2.0, log_group="/aws/batch/job"))
    d = {"jobId": "j1", "status": "FAILED", "statusReason": "CannotPullContainerError: not found", "container": {}}
    msg = Executor._failure_message(me, d, _failed_job_info())
    assert "CannotPullContainerError" in msg and "CloudWatch" not in msg


def test_a_failed_status_query_leaves_the_jobs_running():
    import asyncio, contextlib
    from botocore.exceptions import ClientError
    from snakemake_executor_plugin_aws_batch_flex.executor import Executor

    def describe_jobs(jobs):
        raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, "DescribeJobs")

    errors, kept = [], []
    me = types.SimpleNamespace(batch=types.SimpleNamespace(describe_jobs=describe_jobs), _unfinished={"j1"},
                               status_rate_limiter=contextlib.AsyncExitStack(),
                               logger=types.SimpleNamespace(warning=lambda m: None),
                               report_job_error=lambda info, msg=None: errors.append(msg))

    async def check():
        async for info in Executor.check_active_jobs(me, [_failed_job_info()]):
            kept.append(info)

    asyncio.run(check())
    assert len(kept) == 1 and not errors and me._unfinished == {"j1"}


def test_peak_memory_on_cgroup_v1(tmp_path, monkeypatch):
    from snakemake_executor_plugin_aws_batch_flex import jobmonitor
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "memory.stat").write_text("cache 999\nrss 100\nshmem 20\ntotal_rss 100\n")
    monkeypatch.setattr(jobmonitor, "CGROUP", str(tmp_path))
    monkeypatch.delenv("SMK_FLEX_MEMSTAT_FILE", raising=False)
    assert jobmonitor._memory() == 120


def test_job_definitions_without_secrets_keep_their_names():
    # a new setting mustn't change the definitions (and names) existing setups registered
    from snakemake_executor_plugin_aws_batch_flex.jobdefs import JobDefinitions
    kw = dict(prefix="snakemake", platform="ec2", job_role_arn=None, execution_role_arn="arn:aws:iam::1:role/exec",
              log_group="/aws/batch/job", assign_public_ip="ENABLED", ephemeral_storage_gib=None, tags={})
    plain = JobDefinitions(None, None, **kw).container_properties("debian:12")
    assert plain == {"image": "debian:12", "resourceRequirements": [{"type": "VCPU", "value": "1"},
                                                                     {"type": "MEMORY", "value": "2048"}]}
    arn = "arn:aws:ssm:eu-west-1:1:parameter/t"
    props = JobDefinitions(None, None, secrets={"T": arn}, **kw).container_properties("debian:12")
    assert props["secrets"] == [{"name": "T", "valueFrom": arn}] and props["executionRoleArn"] == kw["execution_role_arn"]


def test_links_a_job_couldnt_follow(tmp_path):
    from snakemake_executor_plugin_aws_batch_flex.sources import outside_links
    wf = tmp_path / "wf"
    (wf / "config").mkdir(parents=True)
    (tmp_path / "sheet.tsv").write_text("s\n")
    (wf / "config" / "real.tsv").write_text("r\n")
    (wf / "config" / "outside.tsv").symlink_to(tmp_path / "sheet.tsv")  # absolute, outside
    (wf / "config" / "up.tsv").symlink_to("../../sheet.tsv")  # relative, outside
    (wf / "config" / "abs_in.tsv").symlink_to(wf / "config" / "real.tsv")  # absolute: the job may work elsewhere
    (wf / "config" / "rel_in.tsv").symlink_to("real.tsv")  # relative, inside: arrives working
    files = ["config/real.tsv", "config/outside.tsv", "config/up.tsv", "config/abs_in.tsv", "config/rel_in.tsv"]
    assert outside_links(files, str(wf)) == ["config/abs_in.tsv", "config/outside.tsv", "config/up.tsv"]


def test_sources_limit_is_in_mib_as_du_shows_sizes(tmp_path):
    from snakemake_executor_plugin_aws_batch_flex.sources import too_big
    (tmp_path / "ref.fa").write_bytes(b"A" * 1_048_576)  # over 1 MB, but within 1 MiB
    assert too_big(["ref.fa"], 1, str(tmp_path)) is None
    (tmp_path / "ref.fa").write_bytes(b"A" * 1_048_577)
    assert "it has 1 MiB to send (files at the top 1 MiB); the limit is 1 MiB" in too_big(["ref.fa"], 1, str(tmp_path))


@pytest.mark.parametrize("name", ["launcher.py", "loader.py"])
def test_job_side_scripts_compact_to_the_same_code(name):
    # what goes into a job's command is the file without docstring, comments and indentation
    import ast
    from snakemake_executor_plugin_aws_batch_flex.bootstrap import _job_side, compact_python
    source = _job_side(name)
    compact = compact_python(source)
    tree = ast.parse(source)
    tree.body = tree.body[1:]  # the docstring
    assert ast.dump(ast.parse(compact)) == ast.dump(tree)
    assert len(compact) < len(source) * 0.7
    if name == "loader.py":  # the job's command puts it in single quotes
        assert "'" not in compact


@pytest.mark.parametrize("name", ["launcher", "loader"])
def test_job_side_scripts_refuse_to_be_imported(name):
    import importlib
    with pytest.raises(ImportError, match="runs in a job"):
        importlib.import_module(f"snakemake_executor_plugin_aws_batch_flex.{name}")


def test_job_names_start_with_the_user(monkeypatch):
    from snakemake_executor_plugin_aws_batch_flex.executor import Executor
    from snakemake_executor_plugin_aws_batch_flex.naming import SNAKEMAKE_DEFAULT_JOBNAMES, batch_job_name
    job = types.SimpleNamespace(format_wildcards=lambda s: s.format(name="fastp_pe", jobid=3))
    monkeypatch.setenv("SMK_FLEX_USER", "Mary O'Brien")
    for default in SNAKEMAKE_DEFAULT_JOBNAMES:
        name = Executor.get_jobname(types.SimpleNamespace(jobname=default), job)
        assert batch_job_name(name) == "Mary_O_Brien_fastp_pe_3"
    # a --jobname the user set is kept
    assert Executor.get_jobname(types.SimpleNamespace(jobname="lab1.{name}.{jobid}"), job) == "lab1.fastp_pe.3"


def _libs_root(tmp_path, listed):
    root = tmp_path / "miniforge3"
    (root / "condabin").mkdir(parents=True)
    env = root / "envs" / "smkflex-libs"
    (env / "lib").mkdir(parents=True)
    (root / "lib").mkdir()
    (env / "smkflex-preload.txt").write_text("".join(f"{x}\n" for x in listed))
    return root, env


def test_extra_libraries_are_loaded_for_the_whole_process_with_what_they_need(tmp_path, monkeypatch):
    import ctypes
    from snakemake_executor_plugin_aws_batch_flex import jobfixes
    root, env = _libs_root(tmp_path, ["lib/libmagic.so.1.0.0"])
    (env / "lib" / "libmagic.so.1.0.0").write_text("")
    (root / "lib" / "libzstd.so.1").write_text("")  # in the AMI conda's own lib, not the env's
    loaded = []

    def cdll(path, mode=0):
        loaded.append((os.path.basename(path), mode))
        if path.endswith("libmagic.so.1.0.0") and ("libzstd.so.1", mode) not in loaded:
            raise OSError("libzstd.so.1: cannot open shared object file: No such file or directory")
    monkeypatch.setattr(ctypes, "CDLL", cdll)
    monkeypatch.setenv("PATH", f"/usr/bin:{root / 'condabin'}")  # as bootstrap.conda_snippet puts it
    assert jobfixes.load_extra_libraries() is None
    G = ctypes.RTLD_GLOBAL
    assert loaded == [("libmagic.so.1.0.0", G), ("libzstd.so.1", G), ("libmagic.so.1.0.0", G)]


def test_extra_library_that_cant_load_is_reported_and_nothing_baked_means_nothing_done(tmp_path, monkeypatch):
    import ctypes
    from snakemake_executor_plugin_aws_batch_flex import jobfixes
    root, env = _libs_root(tmp_path, ["lib/libfoo.so.2"])

    def cdll(path, mode=0):
        raise OSError("libbar.so.9: cannot open shared object file: No such file or directory")
    monkeypatch.setattr(ctypes, "CDLL", cdll)
    monkeypatch.setenv("PATH", f"/usr/bin:{root / 'condabin'}")
    why = jobfixes.load_extra_libraries()
    assert why.startswith("libfoo.so.2 (libbar.so.9: cannot open")
    (env / "smkflex-preload.txt").unlink()  # an AMI without --extra-lib
    assert jobfixes.load_extra_libraries() is None
    monkeypatch.setenv("PATH", "/usr/bin")  # no conda mounted
    assert jobfixes.load_extra_libraries() is None


def test_launcher_loads_extra_libraries_before_anything_else(tmp_path):
    from snakemake_executor_plugin_aws_batch_flex.bootstrap import _job_side
    launcher = _job_side("launcher.py")
    assert launcher.index("load_extra_libraries()") < launcher.index("make_numpy_loadable()")


def test_hint_for_a_library_that_a_package_the_snakefile_imports_needs():
    from snakemake_executor_plugin_aws_batch_flex.hints import known_problem_hints as hints
    h = hints(['ImportError in file "/w/workflow/rules/common.smk", line 2:',
               "failed to find libmagic.  Check your installation"])
    assert len(h) == 1 and "--extra-lib PKG" in h[0] and "libmagic" in h[0] and "conda-path" in h[0]
    h = hints(['OSError in file "/w/workflow/Snakefile", line 4:', "libfoo.so.2: cannot open shared object file"])
    assert len(h) == 1 and "libfoo" in h[0]
    # a rule's own tool missing a library is the image's business, not the Snakefile's
    assert hints(["samtools: error while loading shared libraries: libdeflate.so.0: cannot open shared object file"]) == []


def test_stored_command_is_checked_before_it_runs(tmp_path):
    import hashlib

    from snakemake_executor_plugin_aws_batch_flex.bootstrap import stored_command_snippet

    cmd = b"echo ran-it > out.txt\n"
    url = tmp_path / "cmd.sh"
    url.write_bytes(cmd)
    env = {"PATH": os.environ["PATH"], "SMK_PY": sys.executable}
    r = subprocess.run(["sh", "-c", "set -eu\n" + stored_command_snippet(str(url), hashlib.sha256(cmd).hexdigest())],
                       cwd=tmp_path, env=env, capture_output=True, text=True)
    assert r.returncode == 0 and (tmp_path / "out.txt").read_text() == "ran-it\n", r.stderr
    (tmp_path / "out.txt").unlink()
    url.write_bytes(b"echo tampered > out.txt\n")  # changed after it was stored
    r = subprocess.run(["sh", "-c", "set -eu\n" + stored_command_snippet(str(url), hashlib.sha256(cmd).hexdigest())],
                       cwd=tmp_path, env=env, capture_output=True, text=True)
    assert r.returncode != 0 and "does not match its checksum" in r.stderr and not (tmp_path / "out.txt").exists()


def test_conda_envs_in_a_containerized_image_are_used(tmp_path, capsys):
    # snakemake --containerize builds each env in /conda-envs/<content hash>; a job is inside
    # the image, so it uses that one rather than building it
    import snakemake.api  # noqa: F401
    from snakemake.deployment.conda import Env

    from snakemake_executor_plugin_aws_batch_flex import jobfixes

    saved = Env.address, Env.create
    try:
        Env.create = lambda self, dryrun=False: "built"
        (tmp_path / "abc" / "conda-meta").mkdir(parents=True)

        def env(content_hash):
            e = object.__new__(Env)
            e.name = e.dir = e._container_img = None
            e._content_hash = content_hash
            e._envs_dir, e._hash, e._path = str(tmp_path / "prefix"), "h" * 32, None
            return e

        assert jobfixes.use_image_conda_envs(str(tmp_path / "none")) is None  # no such folder
        assert jobfixes.use_image_conda_envs(str(tmp_path)) is None
        assert jobfixes.use_image_conda_envs(str(tmp_path)) is None  # patching twice is harmless
        assert env("abc").address == str(tmp_path / "abc")
        assert env("abc").create() == str(tmp_path / "abc")
        assert "comes with the image" in capsys.readouterr().err
        assert env("other").create() == "built"  # not in the image: built as before
        assert env("other").address.startswith(str(tmp_path / "prefix"))
    finally:
        Env.address, Env.create = saved
