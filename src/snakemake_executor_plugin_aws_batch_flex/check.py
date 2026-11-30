"""smkflex check: the setup, checked from this machine, one line per check."""

import importlib.metadata as md
import os

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

from . import headjob
from .preflight import ami_snakemake_version, check_queue, check_role, queue_uses_spot, version_note
from .profiles import Fail, load_profile

MARKS = {"ok": "  ok  ", "warn": " warn ", "fail": " FAIL "}


class Report:
    """Prints one line per check, with what to do about a problem, and counts them."""

    def __init__(self):
        self.levels = []

    def __call__(self, level, what, fix=""):
        self.levels.append(level)
        print(f"[{MARKS[level]}] {what}" + (f"\n         -> {fix}" if fix else ""))

    def summary(self):
        fails, warns = self.levels.count("fail"), self.levels.count("warn")
        print(f"\n{fails} problem(s), {warns} warning(s)." if fails or warns else "\nAll good.")
        return 1 if fails else 0


def cmd_check(a):
    """Check the setup from this machine, one line per check, with what to do about failures."""
    report = Report()
    try:
        profile_dir, profile = load_profile(a.profile)
    except Fail as e:
        report("fail", f"profile: {e}", "run this in your workflow folder, or pass --profile DIR")
        return 1
    report("ok", f"profile {profile_dir}")
    if profile.get("executor") != "aws-batch-flex":
        report("warn", f"the profile's executor is {profile.get('executor')!r}, not aws-batch-flex",
               "add `executor: aws-batch-flex`, or pass --executor aws-batch-flex to snakemake")

    local = _check_installed(report, profile)
    cfg = BotoConfig(region_name=profile.get("aws-batch-flex-region"), retries={"max_attempts": 3})
    batch, region = _check_aws_login(report, cfg)
    if batch is None:
        return 1
    queue, platform = _check_queue(report, profile, batch, region)
    _check_roles(report, profile, cfg, platform)
    _check_storage(report, profile)
    if queue and platform == "ec2" and profile.get("aws-batch-flex-bootstrap") == "host" and local:
        _check_ami(report, batch, cfg, queue, local)
    return report.summary()


def _check_installed(report, profile):
    """Snakemake and the storage plugin on this machine. Returns the Snakemake version, or None."""
    try:
        local = md.version("snakemake")
        report("ok", f"Snakemake {local} installed here")
    except md.PackageNotFoundError:
        local = None
        report("fail", "Snakemake isn't installed here", "pip install snakemake")
    provider, prefix = _storage(profile)
    if not provider:
        report("fail", "no remote storage in the profile",
               "set default-storage-provider: s3 and default-storage-prefix: s3://BUCKET/PREFIX")
        return local
    try:
        md.version(f"snakemake-storage-plugin-{provider}")
        report("ok", f"storage plugin {provider} installed here")
    except md.PackageNotFoundError:
        report("fail", f"snakemake-storage-plugin-{provider} isn't installed here",
               f"pip install snakemake-storage-plugin-{provider}")
    return local


def _storage(profile):
    """(provider, prefix) of the profile's remote storage, or (None, None) if it has none."""
    provider = profile.get("default-storage-provider")
    prefix = str(profile.get("default-storage-prefix") or "").rstrip("/")
    if not provider or provider == "local" or not prefix:
        return None, None
    return provider, prefix


def _check_aws_login(report, cfg):
    """The AWS login and region. Returns (Batch client, region), or (None, None) when nothing else
    can be checked."""
    try:
        who = boto3.client("sts", config=cfg).get_caller_identity()["Arn"]
        report("ok", f"AWS login: {who}")
    except (ClientError, BotoCoreError) as e:
        report("fail", f"AWS login: {e}", "run `aws configure` (or `aws sso login`), or set AWS_PROFILE")
        return None, None
    batch = boto3.client("batch", config=cfg)
    region = batch.meta.region_name if hasattr(batch, "meta") else cfg.region_name
    if not region:
        report("fail", "no AWS region", "set aws-batch-flex-region in the profile")
        return None, None
    return batch, region


def _check_queue(report, profile, batch, region):
    """The profile's queue. Returns (queue, platform), with queue None if it isn't usable."""
    queue = profile.get("aws-batch-flex-queue")
    if not queue:
        report("fail", "no queue in the profile", "set aws-batch-flex-queue (Terraform prints it as queue_name)")
        return None, None
    errors, warnings, detected = check_queue(batch, queue, profile.get("aws-batch-flex-platform"))
    platform = profile.get("aws-batch-flex-platform") or detected or "ec2"
    for e in errors:
        report("fail", f"queue: {e}")
    for w in warnings:
        report("warn", f"queue: {w}")
    if errors:
        return None, platform
    spot = " (Spot)" if queue_uses_spot(batch, queue) else ""
    report("ok", f"queue {queue} in {region}: enabled, {platform.upper()}{spot}")
    return queue, platform


def _check_roles(report, profile, cfg, platform):
    """The IAM roles the profile names, and the ones its platform needs."""
    iam = boto3.client("iam", config=cfg)
    for key, label in (("aws-batch-flex-job-role-arn", "job role"), ("aws-batch-flex-head-role-arn", "head role"),
                       ("aws-batch-flex-execution-role-arn", "execution role")):
        arn = profile.get(key)
        if arn:
            errors, _w = check_role(iam, arn, label.capitalize())
            if errors:
                report("fail", errors[0], f"check {key} in the profile (Terraform prints the right one)")
            else:
                report("ok", f"{label} {arn.rsplit('/', 1)[-1]}")
    if platform == "fargate" and not profile.get("aws-batch-flex-job-role-arn"):
        report("fail", "Fargate jobs need a job role (there's no instance role to reach storage with)",
               "set aws-batch-flex-job-role-arn")
    if platform == "fargate" and not profile.get("aws-batch-flex-execution-role-arn"):
        report("fail", "Fargate needs an execution role", "set aws-batch-flex-execution-role-arn")
    if not profile.get("aws-batch-flex-head-role-arn"):
        report("warn", "no aws-batch-flex-head-role-arn: fine for snakemake, but smkflex run needs it",
               "add the head_role_arn that Terraform prints")


def _check_storage(report, profile):
    """Write, read and delete a small file under the storage prefix."""
    _provider, prefix = _storage(profile)
    if not prefix:
        return
    probe = f"{prefix}/.smkflex/check-{os.getpid()}"
    try:
        headjob.put(probe, b"smkflex check")
        ok = headjob.get(probe) == b"smkflex check"
        headjob.delete(probe)
        report("ok" if ok else "fail", f"storage {prefix}: write, read, delete")
    except (ClientError, BotoCoreError, OSError) as e:
        report("fail", f"storage {prefix}: {e}",
               "check the bucket name and that your AWS login may read and write under the prefix")


def _check_ami(report, batch, cfg, queue, local):
    """Whether the AMI's Snakemake works with the one installed here."""
    ami = ami_snakemake_version(batch, boto3.client("ec2", config=cfg), queue)
    level, note = version_note(ami, local)
    if not ami:
        report("warn", "couldn't find the AMI's Snakemake version (an older AMI, or no ec2:Describe* permission)")
    elif level == "warning":
        report("warn", note, f"pip install snakemake=={ami}, or bake a new AMI")
    else:
        report("ok", f"the AMI has Snakemake {ami}" + (f" (here: {local}; known to work together)" if level else ""))
