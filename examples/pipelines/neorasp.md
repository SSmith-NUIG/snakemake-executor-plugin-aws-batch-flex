# Use case: neorasp, one stock container image per rule

[neorasp](https://github.com/TRON-Bioinformatics/neorasp) (v0.6.0) finds neoantigen candidates
from tumour RNA-seq splicing. Each of its rules names its own container image
(`config/container_config.yaml`). There are 14 different stock images, none with Snakemake in
it: 11 from BioContainers (fastp, STAR, samtools, Salmon, FRASER, StringTie, MultiQC and others),
three of TRON's own, and `debian:trixie-slim`. neorasp's CI runs its test on one machine with
`--sdm apptainer`. The steps below run the same test on AWS Batch, each rule in its own image,
after adding one line to the pipeline (step 3).

## 1. Set up AWS with the packages its Snakefile imports

neorasp's Snakefile imports pandas and `magic` (python-magic). Snakemake parses the Snakefile in
every job, whatever image the job runs in, so these go into the AMI. python-magic also needs the
native library libmagic, which the images don't have; `--extra-lib` adds it. conda-forge's
libmagic needs zstd without declaring it, so add that too (the AMI build checks this and names
anything missing).

```bash
bash scripts/setup.sh --extra-package python-magic --extra-lib libmagic --extra-lib zstd
```

`setup.sh` includes pandas already. If you have set up before, add the packages to your AMI
instead:

```bash
bash scripts/update-ami.sh --extra-package pandas --extra-package python-magic \
  --extra-lib libmagic --extra-lib zstd
```

The profile needs `aws-batch-flex-conda-path: /opt/miniforge3`; the one `setup.sh` writes has it.
More in [Python packages your Snakefile imports](../../docs/guide.md#python-packages-your-snakefile-imports).

## 2. Install the same package on your machine

Snakemake reads the Snakefile on your machine too, so the env you run it from needs python-magic
(which needs libmagic; most Linux systems have it, on Ubuntu `libmagic1`):

```bash
pip install python-magic
```

## 3. Get the pipeline and its test data

```bash
git clone https://github.com/TRON-Bioinformatics/neorasp && cd neorasp && git checkout v0.6.0
P=s3://YOUR-BUCKET/snakemake/neorasp
smkflex push --profile smkflex --prefix $P tests     # test reads and minigenome, 109 MB
```

Keep the prefix inside the bucket folder the jobs may use (`snakemake/` with the default
Terraform setup); jobs can't read or write anywhere else in the bucket.

One rule reads a file it doesn't declare: `calculate_junction_cpm`'s script opens STAR's
`Log.final.out`, found next to the declared `SJ.out.tab`. That works on one machine or a shared
filesystem, but a Batch job gets only its declared inputs, so declare it in
`workflow/rules/junctions.smk`:

```python
    input:
        star_sj=rules.star.output.sj,
        star_log=rules.star.output.log_final,    # added
```

## 4. Run it

```bash
snakemake --profile smkflex --default-storage-prefix $P \
  --configfile tests/splicing_replicates.yaml \
  -j 20 --max-threads 4 --retries 2 --keep-going
```

- The configfile is the one neorasp's CI uses; the test has 31 jobs.
- neorasp's own profile (`workflow/profiles/default`, which Snakemake loads on top of yours) asks
  for 18 threads for STAR, which the test data doesn't need. `--max-threads 4` caps every rule at
  4 vCPUs. STAR still asks for 48 GB of memory, so it runs on a memory-optimised instance.

Messages you can ignore:
- "Skipping the source file for upload tests/resources/.../SA ... exceeds the maximum file
  size": the jobs read `tests/` from the bucket.
- "Ignoring source file .../config/container_config.yaml": the jobs get `config/` anyway.
- "smkflex run would also send tests with the workflow": only for `smkflex run`.

## Results

The test ran to completion on AWS Batch in December 2026. Every job ran in its rule's image as
published, and all 14 images were used, including TRON's `tron_data_utils`, `splice2neo` and
`easyquant`.

At the end of a run the plugin prints each rule's memory and CPU use, with `set-resources` and
`set-threads` lines to paste into a profile. neorasp's own settings are sized for a whole human
genome (48 GB for STAR), but on the test data no job used more than about 2 GB. Lowering them
should make the test cheaper; we haven't measured by how much.

Afterwards, `aws s3 rm --recursive $P/` removes its files.
