"""The job's launcher: starts Snakemake inside the job. Never imported; it runs in the job's
copy of Snakemake, in one of two ways (bootstrap.py):

- after the job tools (condacache.py, jobmonitor.py, jobfixes.py), in the one file the loader
  (loader.py) downloads and runs (job_tools_source). Their functions (monitor, install, ...)
  are then defined, and the launcher starts them before Snakemake;
- on its own, packed into the job's command (image_python_snippet), when the job tools
  couldn't be uploaded. Then it only does what follows.

Python `script:` rules normally run with Snakemake's own interpreter. The launcher makes them
use the image's python (>= 3.10, which Snakemake's script header needs) when it has one, the
same way Snakemake treats conda envs, and hands scripts pandas 3 text arrays as numpy arrays.
Anything else falls through to Snakemake's own code."""

if __name__ not in ("__main__", "smkflex_launcher"):
    raise ImportError("launcher.py runs in a job; see its docstring")
import os, runpy, shutil, subprocess, sys
a = sys.argv[1:]
if a[:2] != ["-m", "snakemake"]:
    os.execv(sys.executable, [sys.executable] + a)
sys.argv = ["snakemake"] + a[2:]
if "monitor" in globals() and "--deploy-sources" not in sys.argv:
    # the job tools came with this launcher, in the same file (job_tools_source)
    try:
        _why = load_extra_libraries()  # noqa: F821 (a job tool)
        if _why:
            print(f"[snakemake-batch] libraries baked with --extra-lib didn't all load: {_why}", file=sys.stderr)
        make_numpy_loadable()  # noqa: F821 (a job tool)
        _why = parallel_s3_directories()  # noqa: F821 (a job tool)
        if _why:
            print(f"[snakemake-batch] directory() outputs on S3 move one file at a time ({_why})", file=sys.stderr)
        _why = fetch_checkpoint_outputs()  # noqa: F821 (a job tool)
        if _why:
            print(f"[snakemake-batch] checkpoint outputs aren't fetched for input functions ({_why})", file=sys.stderr)
        if os.environ.get("SMK_FLEX_SAME_PATH") == "1":
            _why = plain_local_paths(sys.argv)  # noqa: F821 (a job tool)
            if _why:
                print(f"[snakemake-batch] storage files' local copies stay under .snakemake/storage ({_why})",
                      file=sys.stderr)
        monitor()  # noqa: F821 (a job tool)
        _cc = os.environ.get("SMK_FLEX_CONDA_CACHE", "none")
        if _cc != "none":
            sys.argv = ["snakemake"] + install(sys.argv[1:], _cc)  # noqa: F821 (a job tool)
        # after install(): it wraps Env.create too, and an env the image has must win
        _why = use_image_conda_envs()  # noqa: F821 (a job tool)
        if _why:
            print(f"[snakemake-batch] conda envs in a --containerize image are built again ({_why})",
                  file=sys.stderr)
    except Exception as e:
        print(f"[snakemake-batch] job tools off for this job (conda env cache, usage figures): {e!r}",
              file=sys.stderr)
try:
    # Snakemake hands scripts their params in a form any environment can load: DataFrame, Series
    # and numpy arrays become lists. In pandas 3 a text column's .values is a pandas array
    # (StringArray), not a numpy one, so it went to the script as is, and a script environment
    # with pandas 2 can't load it. It goes as the numpy array pandas 2 gave.
    import inspect
    try:
        from snakemake.iocontainers import Snakemake as SmkData
    except ImportError:  # earlier Snakemake 9 releases had it in snakemake.script
        from snakemake.script import Snakemake as SmkData
    orig_store = SmkData._safely_store_params
    if list(inspect.signature(orig_store).parameters) != ["self", "params"]:
        raise RuntimeError("this Snakemake's Snakemake._safely_store_params changed")
    def _safely_store_params(self, params):
        try:
            import numpy as np
            from pandas import StringDtype
            from pandas.api.extensions import ExtensionArray
        except ImportError:
            return orig_store(self, params)
        def text(v):  # only text: other pandas arrays (Categorical...) were pandas objects in pandas 2 too
            return isinstance(v, ExtensionArray) and isinstance(v.dtype, StringDtype)
        if any(text(v) for v in params):
            params = params.__class__(toclone=params)
            for i, v in enumerate(params):
                if text(v):
                    params[i] = np.asarray(v, dtype=object)
        return orig_store(self, params)
    SmkData._safely_store_params = _safely_store_params
except Exception as e:
    print(f"[snakemake-batch] pandas arrays in params go to scripts unchanged ({e!r})", file=sys.stderr)
if os.environ.get("SMK_FLEX_SCRIPT_PYTHON") == "host":
    runpy.run_module("snakemake", run_name="__main__", alter_sys=True)
    sys.exit()
found = []
def image_python():
    if not found:
        found.append(None)
        p = shutil.which("python") or shutil.which("python3")
        if p and os.path.realpath(p) != os.path.realpath(sys.executable):
            try:
                if subprocess.run([p, "-c", "import sys; sys.exit(sys.version_info < (3, 10))"]).returncode == 0:
                    found[0] = p
            except OSError:
                pass
    return found[0]
has = {}
def image_lacks(params):
    # Snakemake hands a script its pandas, numpy and polars params as such (top-level values,
    # iocontainers._safely_store_params), so the script's python needs them just to start.
    # Locally such scripts usually run in Snakemake's own python, which has them.
    missing = []
    for v in params or []:
        m = type(v).__module__.split(".")[0]
        if m in ("pandas", "numpy", "polars") and m not in missing:
            if m not in has:
                has[m] = subprocess.run([image_python(), "-c", "import " + m], capture_output=True).returncode == 0
            if not has[m]:
                missing.append(m)
    return missing
def own_packages():
    # Links to just this Snakemake's packages, put first on the script's path so that a
    # Snakemake installed in the image can't shadow them. Everything else: image first.
    import snakemake
    site = os.path.dirname(os.path.dirname(snakemake.__file__))
    d = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".smk-pkgs")
    if not os.path.isdir(d):
        # made whole under another name, then renamed: a group job runs scripts at once
        import tempfile
        tmp = tempfile.mkdtemp(dir=os.path.dirname(d))
        for n in os.listdir(site):
            if n.startswith("snakemake") and os.path.isdir(os.path.join(site, n)) and "." not in n:
                os.symlink(os.path.join(site, n), os.path.join(tmp, n))
        try:
            os.rename(tmp, d)
        except OSError:  # another script's came first
            shutil.rmtree(tmp, ignore_errors=True)
    return d
try:
    import inspect
    from snakemake import script as sm_script
    orig = sm_script.PythonScript.execute_script
    if list(inspect.signature(orig).parameters) != ["self", "fname", "edit"]:
        raise RuntimeError("this Snakemake's PythonScript.execute_script changed")
    def execute_script(self, fname, edit=False):
        if self.container_img is None and self.conda_env is None and self.env_modules is None and image_python():
            missing = image_lacks(self.params)
            if missing:
                print(f"[snakemake-batch] this script runs in Snakemake's python: its params are {', '.join(missing)} "
                      "objects, which the image's python can't load", file=sys.stderr)
                return orig(self, fname, edit)
            return self._execute_cmd(
                "PYTHONPATH={pkgs:q}${{PYTHONPATH:+:$PYTHONPATH}} {py_exec:q} {fname:q}",
                pkgs=own_packages(), py_exec=image_python(), fname=fname, is_python_script=True)
        return orig(self, fname, edit)
    sm_script.PythonScript.execute_script = execute_script
except Exception as e:
    print(f"[snakemake-batch] script: rules will use Snakemake's python ({e!r})", file=sys.stderr)
runpy.run_module("snakemake", run_name="__main__", alter_sys=True)
