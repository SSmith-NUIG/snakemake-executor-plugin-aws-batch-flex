"""The job's loader: the first Python a job runs, as `python -c` in the job's command
(bootstrap.launcher_snippet). Never imported.

It downloads the job tools that the executor uploaded for this run (SMK_FLEX_JOB_CODE, a
.smkflex/code/jobtools-<sha256>.py URL), checks them against the sha256 in their name, and runs
them; they end by starting Snakemake (launcher.py). Without them, or when they can't be fetched
or don't match, it starts plain Snakemake.

It goes into every job's command, which ECS limits to 8192 characters, so
bootstrap.compact_python removes this docstring, the comments and most of the indentation. The
command puts it in single quotes, so it only uses double quotes."""

if __name__ != "__main__":
    raise ImportError("loader.py runs in a job; see its docstring")
import hashlib, os, runpy, sys

url = os.environ.get("SMK_FLEX_JOB_CODE")
args = sys.argv[1:]
code = None
# a `python` call that isn't `python -m snakemake` runs as it would without the plugin
if args[:2] != ["-m", "snakemake"]:
    os.execv(sys.executable, [sys.executable] + args)
# --deploy-sources: Snakemake only unpacking the workflow's files; no tools needed for that
if url and "--deploy-sources" not in args:
    try:
        if url.startswith("s3://"):
            import boto3
            bucket, _, key = url[5:].partition("/")
            code = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
        else:
            code = open(url, "rb").read()
        if not url.endswith("jobtools-%s.py" % hashlib.sha256(code).hexdigest()):
            raise ValueError(url + " does not match its checksum")
    except Exception as e:
        code = None
        print("[snakemake-batch] job tools off for this job (conda env cache, usage figures, image python "
              "for script:): %r" % e, file=sys.stderr)
if code:
    tools = {"__name__": "smkflex_launcher", "__file__": os.path.join(os.getcwd(), ".smk-launch.py")}
    exec(compile(code, "smkflex-jobtools.py", "exec"), tools)
else:
    sys.argv = ["snakemake"] + args[2:]
    runpy.run_module("snakemake", run_name="__main__", alter_sys=True)
