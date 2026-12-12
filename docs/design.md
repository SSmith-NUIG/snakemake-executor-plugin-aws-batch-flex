# How the plugin works

This page explains how the code works. How to use the
plugin is in the [README](../README.md) and the [Guide](guide.md).

## The parts

All Python is in `src/snakemake_executor_plugin_aws_batch_flex/`. Each module starts with a
docstring that says what it is for.

| Runs | Module | What it does |
| --- | --- | --- |
| In Snakemake, on your machine | `settings.py` | The `aws-batch-flex-...` settings, their defaults and their checks |
| | `executor.py` | The executor Snakemake calls: submits jobs, checks on them, cancels them, prints the usage table |
| | `preflight.py` | Startup checks of the queue, its compute environments, the job role and the AMI's Snakemake version |
| | `jobdefs.py` | Batch job definitions: one per image and platform, registered on first use |
| | `sizing.py`, `tags.py`, `naming.py` | A job's vCPUs and memory, its tags, and its Batch name |
| | `imageinfo.py` | Reads an image's `ENTRYPOINT` from its registry and adapts the job's command to it |
| | `orphans.py` | Finds jobs left running by an earlier, interrupted run of the same workflow |
| | `usage.py`, `hints.py` | The end-of-run usage table, and plain-language hints for failed jobs |
| | `patches.py`, `sources.py` | Workarounds in Snakemake (below), and which workflow files go to the jobs |
| | `bootstrap.py` | Writes the shell script that starts each job |
| Inside each job | `condacache.py` | Reuses built conda environments: per instance, and optionally from S3 |
| | `jobmonitor.py` | Samples the job's memory, CPU and disk use for the usage table |
| | `jobfixes.py` | Workarounds applied in the job before Snakemake starts (below) |
| | `loader.py`, `launcher.py` | The first Python a job runs (fetches the job tools), and what starts Snakemake in the job |
| `smkflex` command | `remote.py` | `smkflex` itself: `run`, `logs`, `status`, `cancel` and `init` |
| | `profiles.py`, `check.py`, `transfer.py` | Finding the profile; `smkflex check`; `smkflex push` and `pull` |
| | `bundle.py`, `headjob.py` | `smkflex run`: packs the workflow folder; runs Snakemake inside the head job |
| Building the AMI | `hostenv.py` | Writes the script that installs the Snakemake environment and Miniforge into the AMI |

The shell scripts in `scripts/` build and update the AMI (`bake-ami.sh`, `update-ami.sh`), set
everything up (`setup.sh`) and remove old images and job definitions. `terraform/` creates the
queue, compute environment, roles, bucket and log group.

## What happens to one job

1. Snakemake calls `Executor.run_job`, which picks the job's image (the rule's `container:`, or
   the default image), its queue (`batch_queue`, or the profile's), the queue's platform (EC2 or
   Fargate, from its compute environment), and its vCPUs and memory (`sizing.py`).
2. `jobdefs.py` registers a job definition for each image and platform the first time it's
   needed, and reuses it afterwards. On EC2 the job definition mounts the AMI's
   `/opt/snakemake-env` read-only, and the instance's conda cache folder.
3. The job's command is a short shell script from `bootstrap.py`, followed by Snakemake's own
   command for the job. Batch can't override an image's `ENTRYPOINT`, so for an image that has
   one, `imageinfo.py` wraps the command so that the entrypoint runs it.
4. The job goes to Batch with tags for the run, the workflow and the rule (`tags.py`). ECS
   allows 8192 characters for a job's command and environment. Each job gets only its own
   rules' `--set-resources` and `--set-threads`, and a Snakemake command that is still too long
   (a long `--config`, for example) is stored in the bucket (`.smkflex/cmd/<sha256>.sh`); the job
   fetches it, checks it against the sha256 in its name and runs it.
5. In the container, the shell script moves into a working folder at the same path as on your
   machine where that's safe, so that a Snakefile's `os.path.abspath()` gives the same paths.
   With the AMI's environment, it waits for `/opt/snakemake-env/.ready` and defines a shell
   function called `python` that runs the mounted Snakemake. The rule's own commands run in new
   shells that don't have that function, so they still find the image's Python. On Fargate, the
   script installs Snakemake with uv instead.
6. A small loader then downloads the job tools that the executor uploaded once for the run
   (`.smkflex/code/jobtools-<sha256>.py` in the bucket), checks them against the sha256 in their
   name, and runs them. The job tools are `jobfixes.py`, `jobmonitor.py` and `condacache.py`,
   followed by `launcher.py`. The launcher starts Snakemake with two changes
   for `script:` rules: Python scripts run in the image's Python when it has one, and pandas 3
   text arrays reach scripts as numpy arrays.
7. Snakemake fetches the job's inputs from S3, runs the rule and uploads the outputs. When the
   job ends, the job monitor prints one line with its peak memory, CPU and disk use.
8. Back on your machine, `check_active_jobs` asks Batch about the running jobs, 100 at a time.
   For a failed job, it shows the end of the job's CloudWatch log and of the rule's log files,
   with hints from `hints.py`. At the end of the run, `usage.py` reads each job's usage line and
   prints the table.

## Code that runs inside the job

Jobs run in images that only promise `/bin/sh`, so the job's start-up script is shell, which
Python functions in `bootstrap.py` write. The Python that runs in the job is in ordinary files:
`loader.py`, `launcher.py` and the job tools (`condacache.py`, `jobmonitor.py`, `jobfixes.py`).
None of them is imported by the plugin; `bootstrap.py` reads them as text and sends them to the
job.

ECS allows only 8,192 characters for a job's command and environment. To fit, the start-up
script has its indentation removed, and the job tools go to the bucket once per run, for each
job to download. The loader goes into every job's command, so `compact_python()` removes its
docstring, comments and most of its indentation. If the job tools can't be uploaded, the
command carries the launcher instead, compacted the same way, then compressed with zlib and
base64-encoded to fit. `tests/test_units.py` checks that compacting leaves the code itself
unchanged. The job-side files use only the standard library, plus boto3 and the S3 storage
plugin when they are present, because they run in the job's copy of Snakemake.

## Workarounds

Some code works around bugs or gaps in Snakemake (9.27) and the S3 storage plugin (0.3.6). Each
workaround first checks that the code it changes still takes the arguments it was written for.
If a newer version changed it, the workaround is switched off, and the executor says so at the
start of the run. `tests/test_units.py` fails in that case, and CI runs the newest Snakemake
every week.

| Problem | Workaround | Where |
| --- | --- | --- |
| Packing the workflow for the jobs crashes when a rule comes from a module on GitHub | Those rules' scripts are left out of the pack; jobs fetch them from GitHub | `patches.skip_remote_module_scripts` |
| Snakemake only sends files that git tracks, so scripts called from `shell:` can go missing | The whole workflow folder is sent, except what `.gitignore` excludes and `data/`, `results/`, `logs/` and `benchmarks/` | `sources.py` |
| The S3 plugin caches whether a path is a directory, and a job then makes that answer wrong | It's looked up again | `patches.recheck_s3_directories` |
| Snakemake tells the job to delete unneeded `temp()` outputs, then waits for them in storage | The option is dropped from the job's command | `patches.keep_unneeded_temp` |
| A missing input that is only on your machine gives no hint | The error says to upload it with `smkflex push` | `patches.explain_local_only_inputs` |
| `directory()` outputs move to and from S3 one file at a time | 32 files at a time | `jobfixes.parallel_s3_directories` |
| numpy in Snakemake's environment needs system libraries that bioconda images lack | They are loaded from the AMI's conda | `jobfixes.make_numpy_loadable` |
| Storage files' local copies sit under `.snakemake/storage/` | They are kept at their plain paths | `jobfixes.plain_local_paths` |
| pandas 3 text arrays in `params` can't be loaded by a script with pandas 2 | They are sent as numpy arrays | `launcher.py` |

## smkflex run

`smkflex run` packs the workflow folder and the profile (`bundle.py`), uploads the pack to the
bucket, and submits a head job in `buildpack-deps:bookworm-scm` (Debian 12 with git). The head
job runs `headjob.py`. It unpacks the workflow, restores Snakemake's `.snakemake` state from the
bucket, runs Snakemake with this plugin, and saves the state again when Snakemake ends.

## The machine image

`scripts/bake-ami.sh` starts an instance from Amazon's ECS-optimized AMI, runs the install
script from `hostenv.py`, and makes an image of it. The script installs a standalone Python
with Snakemake and the storage plugins in `/opt/snakemake-env`, pinned to the versions on your
machine, and Miniforge with git. The Python lives inside that folder, so the environment only
depends on glibc and runs in any glibc-based image that mounts it at the same path.

## Tests

`tests/fakeaws/sitecustomize.py` replaces `boto3.client` with a fake Batch that runs each
submitted job's command locally with `sh -c`, and the `fs` storage plugin stands in for S3. The
integration tests (`tests/test_integration.py`, `tests/test_smkflex.py`) therefore run real
Snakemake workflows from start to finish without AWS. `tests/test_units.py` covers single
functions. `examples/conformance/run.sh` runs one small workflow per feature on real AWS.
