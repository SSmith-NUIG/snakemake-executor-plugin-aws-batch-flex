"""Workarounds for bugs in Snakemake and the S3 storage plugin, each limited to what this
plugin needs. They can go once the bugs are fixed upstream.

Each one first checks that the code it patches is still what it was written for (the
parameters it takes); if a new version changed it, the workaround isn't applied and the
executor says so at start (NOT_APPLIED), instead of failing quietly or calling it wrongly.
tests/test_units.py fails as soon as one doesn't apply, and CI runs the newest Snakemake weekly."""

import base64
import inspect
import os
import re

from snakemake_interface_common.exceptions import WorkflowError

from .settings import MAX_SOURCES_MB, PLUGIN_NAME
from .sources import named_files, outside_links, too_big, workflow_files


SOURCES = ("sending the workflow folder to the jobs (Snakemake's DAG.get_sources): jobs get only "
           "what git knows about")
CHECKPOINTS = ("checkpoint outputs on this machine (Snakemake's DAG.update_checkpoint_dependencies): "
               "input functions that list a checkpoint's folder (glob_wildcards, os.listdir) find nothing")
MISSING = "the hint for inputs that are only on this machine (Snakemake's MissingInputException)"
S3_DIRS = ("directory() outputs on S3 (the S3 storage plugin's StorageObject.exists): they can be "
           "reported missing after the job made them, or stop the run after a failed job removed them")
S3_PARALLEL = ("moving directory() outputs on S3 many files at a time (the S3 storage plugin's "
               "StorageObject, jobfixes.parallel_s3_directories): one at a time, they take minutes")
# Workarounds this Snakemake (or S3 plugin) doesn't let us apply; the executor warns about them
NOT_APPLIED: list = []


def fits(func, params, what) -> bool:
    """Does func take these parameters first, as the code a workaround was written for did?
    If not, `what` goes into NOT_APPLIED."""
    try:
        ok = list(inspect.signature(func).parameters)[: len(params)] == list(params)
    except (TypeError, ValueError):
        ok = False
    if not ok and what not in NOT_APPLIED:
        NOT_APPLIED.append(what)
    return ok


def skip_remote_module_scripts():
    """Two fixes to what Snakemake packs for the jobs. (1) Work around Snakemake (9.27): packing the workflow's sources for the jobs crashes with
    "TypeError: ... not GithubFile" when a rule comes from a module fetched from GitHub (as
    snakedeploy sets up), because it treats the rule's script as a local file. Those scripts
    don't need packing: each job fetches them from GitHub itself. So they're hidden while the
    sources are collected. (2) The whole workflow folder is packed, see below."""
    try:
        from snakemake.dag import DAG
        from snakemake.sourcecache import LocalSourceFile, SourceFile
    except ImportError:
        NOT_APPLIED.append(SOURCES)
        return
    orig = getattr(DAG, "get_sources", None)
    if getattr(orig, "_skips_remote", False) or not fits(orig, ["self"], SOURCES):
        return

    def get_sources(self):
        # Snakemake imports every installed executor plugin, so this runs for all of them:
        # leave other executors' runs as they are
        plugin = getattr(getattr(self, "workflow", None), "executor_plugin", None)
        if getattr(plugin, "name", None) != PLUGIN_NAME:
            return get_sources.__wrapped__(self)
        # Jobs only get files below the folder Snakemake works in; Snakemake leaves the rest out
        # with a warning, and every job then fails for want of the Snakefile
        main = str(getattr(self.workflow, "main_snakefile", "") or "")
        if main and os.path.exists(main) and os.path.relpath(main).startswith(".."):
            raise WorkflowError(
                f"The Snakefile ({os.path.relpath(main)}) is outside the folder Snakemake works in "
                f"({os.getcwd()}), set by a workdir: directive or --directory, so the jobs couldn't get it. "
                "Remove workdir: and start Snakemake in the workflow's folder: outputs go under the "
                "storage prefix anyway (a project of its own: smkflex init in its own folder)."
            )
        hidden = []
        for rule in getattr(self.workflow, "rules", []):
            base = getattr(rule, "basedir", None)
            if isinstance(base, SourceFile) and not isinstance(base, LocalSourceFile):
                for attr in ("script", "notebook"):
                    value = getattr(rule, attr, None)
                    if value:
                        hidden.append((rule, attr, value))
                        setattr(rule, attr, None)
        try:
            files = get_sources.__wrapped__(self)
        finally:
            for rule, attr, value in hidden:
                setattr(rule, attr, value)
        # Snakemake sends jobs only what git knows about, besides the Snakefile and the files
        # named in script:/conda:. Scripts a shell: command runs, modules the Snakefile imports,
        # sample sheets and the like are missing in a folder that isn't a git checkout (such as
        # one made by snakedeploy), or when never `git add`ed. Send the folder as smkflex run
        # does: what git would track, or everything .gitignore doesn't exclude, config/, and the
        # small files the config names.
        if isinstance(files, set):
            files.update(workflow_files("."))
            files.update(named_files(getattr(self.workflow, "config", None) or {}))
            # git still lists a tracked file deleted here (not committed yet), and Snakemake
            # then fails to pack it
            files.difference_update([f for f in files if not os.path.exists(f)])
            # A folder a job reads from storage (e.g. a STAR index in tests/, which git tracks)
            # mustn't go along too: the job would find the folder already there, without the
            # files over Snakemake's 10 MB limit, and not fetch it from storage
            folders = storage_input_folders(self)
            files.difference_update([f for f in files if any(f.startswith(d + "/") for d in folders)])
            links = outside_links(files)
            if links:
                raise WorkflowError(
                    f"{', '.join(links[:5])}{' and more' if len(links) > 5 else ''}: links to files outside "
                    "the workflow folder. Jobs get the folder's files with links as links, so these would point "
                    "at nothing there. Copy the file in instead of linking it (cp --remove-destination "
                    "\"$(readlink -f FILE)\" FILE), or make it a rule's input and push it to storage. "
                    "(smkflex run sends their content.)"
                )
            settings = getattr(self.workflow, "executor_settings", None)
            limit = getattr(settings, "max_sources_mb", None) or MAX_SOURCES_MB
            problem = too_big(files, limit)
            if problem:
                raise WorkflowError(problem)
        return files

    get_sources._skips_remote = True
    get_sources.__wrapped__ = orig
    DAG.get_sources = get_sources



def storage_input_folders(dag) -> set:
    """Local folders (relative, as they are here) that jobs read as inputs from the default
    storage."""
    settings = getattr(getattr(dag, "workflow", None), "storage_settings", None)
    prefix = str(getattr(settings, "default_storage_prefix", "") or "").rstrip("/")
    if not prefix:
        return set()
    folders = set()
    for job in getattr(dag, "jobs", []):
        for f in getattr(job, "input", []):
            query = getattr(getattr(f, "storage_object", None), "query", None)
            if not (getattr(f, "is_storage", False) and isinstance(query, str) and query.startswith(prefix + "/")):
                continue
            rel = os.path.normpath(query[len(prefix) + 1:])
            if not rel.startswith("..") and os.path.isdir(rel):
                folders.add(rel)
    return folders


# Snakemake packs the sources before it creates the executor, so this can't wait for it.
skip_remote_module_scripts()


def fetch_checkpoint_outputs():
    """After a checkpoint, Snakemake runs the input functions that depend on it on this machine,
    and they often list the checkpoint's folder (glob_wildcards(os.path.join(output, ...)),
    os.listdir). With storage and no shared filesystem that folder is only in the bucket, so they
    find nothing, and an aggregating rule runs on no inputs. Fetch checkpoint outputs from
    storage first, as a cluster's shared filesystem would have them."""
    try:
        from snakemake.dag import DAG
    except ImportError:
        NOT_APPLIED.append(CHECKPOINTS)
        return
    orig = getattr(DAG, "update_checkpoint_dependencies", None)
    if getattr(orig, "_fetches", False) or not fits(orig, ["self", "jobs"], CHECKPOINTS):
        return

    async def update_checkpoint_dependencies(self, jobs=None):
        plugin = getattr(getattr(self, "workflow", None), "executor_plugin", None)
        if getattr(plugin, "name", None) == PLUGIN_NAME:
            done = [j for j in (jobs if jobs is not None else self.jobs) if getattr(j, "is_checkpoint", False)]
            for job in done:
                for f in job.output:
                    try:
                        if f.is_storage and await f.exists_in_storage():
                            await f.retrieve_from_storage()
                    except Exception as e:  # the input functions then see what they would have
                        logger_warning(f"Couldn't fetch checkpoint output {f} from storage: {e}")
        return await orig(self, jobs)

    update_checkpoint_dependencies._fetches = True
    DAG.update_checkpoint_dependencies = update_checkpoint_dependencies


def logger_warning(msg):
    try:
        from snakemake.logging import logger

        logger.warning(msg)
    except ImportError:
        pass


fetch_checkpoint_outputs()


def explain_local_only_inputs():
    """Snakemake only says "Missing input files ... (in storage)" for an input that is on this
    machine but was never uploaded (data/, or an absolute path): jobs read their inputs from
    storage. Say so, with the smkflex push command that uploads it."""
    try:
        from snakemake.exceptions import MissingInputException
    except ImportError:
        NOT_APPLIED.append(MISSING)
        return
    orig = MissingInputException.__init__
    if getattr(orig, "_smkflex", False) or not fits(orig, ["self", "job", "files"], MISSING):
        return

    def __init__(self, job, files, *args, **kwargs):
        orig(self, job, files, *args, **kwargs)
        try:
            hint = local_only_hint(job.rule.workflow, files)
        except Exception:  # only an extra line: never let it break Snakemake's own error
            hint = None
        if hint and self.args:
            self.args = (self.args[0] + hint, *self.args[1:])

    __init__._smkflex = True
    MissingInputException.__init__ = __init__


def local_only_hint(workflow, files):
    if getattr(getattr(workflow, "executor_plugin", None), "name", None) != PLUGIN_NAME:
        return None
    prefix = str(getattr(workflow.storage_settings, "default_storage_prefix", "") or "").rstrip("/")
    here, stored = [], False
    for f in files:
        query = getattr(getattr(f, "storage_object", None), "query", None) if getattr(f, "is_storage", False) else None
        if not prefix or not query or not str(query).startswith(prefix + "/"):
            continue
        stored = True
        rel = str(query)[len(prefix) + 1:]
        # a relative path goes to prefix/path, an absolute one to prefix/path-without-its-/
        for local in (rel, "/" + rel):
            if os.path.exists(local):
                here.append(local)
                break
    if not here:
        return (f"\n    Jobs read their inputs from {prefix}/, not from this machine: upload them there, "
                "at the paths your rules and sample sheets use, with: smkflex push <files or folders>"
                if stored else None)
    push = sorted({os.path.dirname(p) if os.path.isabs(p) else p.split("/")[0] for p in here})
    files_text = ", ".join(here[:5]) + (f" and {len(here) - 5} more" if len(here) > 5 else "")
    return (f"\n    On this machine but not in storage, where the jobs read their inputs: {files_text}. "
            f"Upload with: smkflex push {' '.join(push)}")


explain_local_only_inputs()


def recheck_s3_directories():
    """Work around snakemake-storage-plugin-s3 (0.3.6): a storage object remembers its is_dir()
    answer, which a job then makes wrong. Remembered False: a directory() output the job
    uploads is reported "missing in storage". Remembered True: a failed job's directory output,
    which Snakemake removes, still exists, and its mtime() fails on the empty listing
    ("max() iterable argument is empty"), which stops the run. exists() looks it up again
    (it only asks is_dir() when there's no plain object of that name), and when mtime() or
    size() fail, Snakemake asks exists() and takes the file as missing. Only there: mtime() and
    size() of every file ask is_dir() too, and keep the remembered answer, as without the patch."""
    try:
        from snakemake_storage_plugin_s3 import StorageObject
    except ImportError:  # not installed: nothing to work around
        return
    orig = getattr(StorageObject, "exists", None)
    if getattr(orig, "_rechecks", False) or not fits(orig, ["self"], S3_DIRS):
        return
    # what it works around: the remembered is_dir() answer, in _is_dir
    if "_is_dir" not in inspect.getsource(StorageObject):
        NOT_APPLIED.append(S3_DIRS)
        return

    def exists(self):
        self._is_dir = None
        return orig(self)

    exists._rechecks = True
    StorageObject.exists = exists


def keep_unneeded_temp(cmd: str) -> str:
    """Drop --unneeded-temp-files from a job's command. Snakemake (9.x) tells the job to delete
    temp() outputs that no other job needs, but then waits for every output in storage after
    the job, and fails with "Missing files". Without the option the job uploads them, and
    Snakemake removes them from storage itself as with any other temp file."""
    return re.sub(r" --unneeded-temp-files(?: (?!-)(?:'[^']*'|\S+))+", "", cmd)


def only_own_rule_settings(cmd: str, rules) -> str:
    """Keep only this job's rules in a job's --set-resources and --set-threads. Snakemake passes
    every rule's settings to every job (a workflow profile that sets them for 25 rules adds about
    3.5 KB), and ECS allows only 8192 characters of command per job; the other rules' settings
    don't change the job. A value that can't be read is kept."""
    rules = set(rules)

    def rule_of(token: str):
        text = token.strip("'")
        if text.startswith("base64//"):
            try:
                text = base64.b64decode(text[len("base64//"):], validate=True).decode()
            except (ValueError, UnicodeDecodeError):
                return None
        return re.split(r"[:=]", text, maxsplit=1)[0]

    def keep(m: re.Match) -> str:
        tokens = re.findall(r"'[^']*'|\S+", m.group(2))
        kept = [t for t in tokens if rule_of(t) in rules or rule_of(t) is None]
        return f" {m.group(1)} {' '.join(kept)}" if kept else ""

    return re.sub(r" (--set-resources|--set-threads)((?: (?!-)(?:'[^']*'|\S+))+)", keep, cmd)
