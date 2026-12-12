"""bootstrap=host. Installing the env needs network: set RUN_NETWORK_TESTS=1."""
import os, subprocess, sys, textwrap
from shutil import which as shutil_which
import pytest
from snakemake_executor_plugin_aws_batch_flex.jobdefs import JobDefinitions
from snakemake_executor_plugin_aws_batch_flex import hostenv
from snakemake_executor_plugin_aws_batch_flex.bootstrap import build_host_prelude
from test_integration import run

WHO = textwrap.dedent('''
    rule all:
        input: "who.txt"
    rule who:
        output: "who.txt"
        container: "docker://anything:1"
        run:
            import sys
            with open(output[0], "w") as f:
                f.write(sys.executable)
''')


def test_jobdef_mounts_are_read_only_binds():
    jd = JobDefinitions(None, None, prefix="p", platform="ec2", job_role_arn=None,
                        execution_role_arn=None, log_group="/aws/batch/job",
                        assign_public_ip="ENABLED", ephemeral_storage_gib=None, tags={},
                        mounts=[("/opt/snakemake-env", "/opt/snakemake-env", True),
                                ("/scratch", "/scratch", False)])
    p = jd.container_properties("img")
    assert p["volumes"][0] == {"name": "vol0", "host": {"sourcePath": "/opt/snakemake-env"}}
    assert p["mountPoints"][0] == {"sourceVolume": "vol0", "containerPath": "/opt/snakemake-env", "readOnly": True}
    assert p["mountPoints"][1]["readOnly"] is False


def test_host_prelude_fails_fast_with_clear_message(tmp_path):
    f = tmp_path / "p.sh"
    f.write_text(build_host_prelude(str(tmp_path / "nope"), 0) + "\necho SHOULD-NOT-RUN\n")
    r = subprocess.run(["sh", str(f)], capture_output=True, text=True)
    assert r.returncode == 127 and "host env" in r.stderr and "SHOULD-NOT-RUN" not in r.stdout


@pytest.mark.skipif(not os.environ.get("RUN_NETWORK_TESTS"), reason="needs network")
def test_snakemake_runs_from_the_mounted_host_env(tmp_path):
    env = tmp_path.parent / f"{tmp_path.name}-host-env"  # outside the workflow folder, as on an instance
    script = hostenv.install_script(str(env), f"{sys.version_info[0]}.{sys.version_info[1]}",
                                    hostenv.default_requirements(["fs", "s3"], []), hostenv.default_constraints(["fs", "s3"]))
    sp = tmp_path / "install.sh"; sp.write_text(script)
    assert subprocess.run(["bash", str(sp)], capture_output=True).returncode == 0
    r, calls = run(tmp_path, WHO, "--aws-batch-flex-bootstrap", "host",
                   "--aws-batch-flex-host-env-path", str(env),
                   "--aws-batch-flex-host-env-wait-seconds", "0")
    assert r.returncode == 0, r.stdout + r.stderr
    # `run:` executes inside the Snakemake process: its interpreter is the host env's
    assert (tmp_path / "store" / "who.txt").read_text().startswith(str(env))
    reg = next(c for c in calls if c["call"] == "register_job_definition")
    assert reg["mounts"][0] == {"sourceVolume": "vol0", "containerPath": str(env), "readOnly": True}


def test_extra_libs_go_into_their_own_env_and_are_checked_on_the_builder(tmp_path):
    script = hostenv.conda_script("/opt/miniforge3", [], ["libmagic", "zstd>=1.5"])
    assert '"$ROOT/bin/conda" create -y -q -p "$ROOT/envs/smkflex-libs" -c conda-forge --override-channels libmagic \'zstd>=1.5\'' in script
    assert '"$ROOT/bin/python" - "$ROOT/envs/smkflex-libs" libmagic zstd <<' in script  # names, without versions
    (tmp_path / "c.sh").write_text(script)
    assert subprocess.run(["bash", "-n", str(tmp_path / "c.sh")]).returncode == 0
    assert "smkflex-libs" not in hostenv.conda_script("/opt/miniforge3", [])  # none asked for: nothing
    with pytest.raises(ValueError):
        hostenv.conda_script("/opt/miniforge3", [], ["libmagic; rm -rf /"])


def _system_lib(name):
    for d in ("/lib/x86_64-linux-gnu", "/usr/lib/x86_64-linux-gnu", "/lib64", "/usr/lib64", "/lib/aarch64-linux-gnu"):
        if os.path.exists(os.path.join(d, name)):
            return os.path.realpath(os.path.join(d, name))
    return None


def _fake_env(tmp_path, pkg, lib, real):
    """An env as conda makes it: the library under lib/ (a file and its soname link), in conda-meta."""
    import json, shutil
    env = tmp_path / "smkflex-libs"
    (env / "lib").mkdir(parents=True, exist_ok=True)
    (env / "conda-meta").mkdir(exist_ok=True)
    shutil.copy(real, env / "lib" / os.path.basename(real))
    if os.path.basename(real) != lib:
        os.symlink(os.path.basename(real), env / "lib" / lib)
    files = [f"lib/{os.path.basename(real)}", f"lib/{lib}", "include/x.h"]
    (env / "conda-meta" / f"{pkg}-1-0.json").write_text(json.dumps({"name": pkg, "files": files}))
    return env


@pytest.mark.skipif(not shutil_which("ldd"), reason="needs ldd")
def test_builder_lists_each_library_once_when_all_it_needs_is_glibc(tmp_path):
    real = _system_lib("libz.so.1")
    if not real:
        pytest.skip("no libz here")
    env = _fake_env(tmp_path, "zlib", "libz.so.1", real)
    r = subprocess.run([sys.executable, "-c", hostenv.LIBS_CHECK, str(env), "zlib"], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    # the file itself (not its links), relative to the env: what jobs load
    assert (env / "smkflex-preload.txt").read_text() == f"lib/{os.path.basename(real)}\n"


@pytest.mark.skipif(not shutil_which("ldd"), reason="needs ldd")
def test_builder_refuses_a_library_that_needs_one_only_the_system_has(tmp_path):
    real = _system_lib("libmagic.so.1") or _system_lib("libpng16.so.16")
    if not real:
        pytest.skip("no library with non-glibc dependencies here")
    lib = "libmagic.so.1" if "magic" in real else "libpng16.so.16"
    env = _fake_env(tmp_path, "pkg", lib, real)
    r = subprocess.run([sys.executable, "-c", hostenv.LIBS_CHECK, str(env), "pkg", "missing"],
                       capture_output=True, text=True)
    assert r.returncode != 0
    assert "only the system has it" in r.stderr and "add --extra-lib" in r.stderr
    assert "package missing is not in the env" in r.stderr
    assert not (env / "smkflex-preload.txt").exists()
