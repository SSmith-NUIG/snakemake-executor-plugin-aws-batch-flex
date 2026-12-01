"""AWS Batch job names: up to 128 chars, letters/digits/hyphens/underscores, starting with a letter or digit."""
import getpass
import hashlib
import os
import re
import string

# Snakemake's default --jobname: from the command line, and from its API
SNAKEMAKE_DEFAULT_JOBNAMES = {"snakejob.{name}.{jobid}.sh", "snakejob.{rulename}.{jobid}.sh"}


def job_owner() -> str:
    """Who runs the workflow, for the start of its jobs' names: $SMK_FLEX_USER (smkflex run sets it
    for its head job, which runs as root) or the login name."""
    try:
        name = os.environ.get("SMK_FLEX_USER") or getpass.getuser()
    except Exception:  # no login name, e.g. a container user without a passwd entry
        name = ""
    return re.sub(r"[^A-Za-z0-9_-]", "_", name)[:32] or "snakejob"

MAX_LEN = 128


def batch_job_name(name: str) -> str:
    """Make any Snakemake job name valid for Batch; never rejects. Long names keep a hash so they stay distinct."""
    clean = re.sub(r"[^A-Za-z0-9_-]", "_", name)
    if not clean or clean[0] not in string.ascii_letters + string.digits:
        clean = "snk-" + clean
    if len(clean) > MAX_LEN:
        clean = clean[: MAX_LEN - 9] + "-" + hashlib.sha1(name.encode()).hexdigest()[:8]
    return clean
