# containerize: snakemake --containerize's image (every rule's conda env built inside it) named in
# containerized:. The job must use the env in the image (/conda-envs/...), not build it.
# run.sh builds the image and passes it as --config image=docker://...
containerized: config.get("image", "docker://condaforge/miniforge3:latest")

rule all:
    input: "results/containerize.txt"

rule containerized_rule:
    output: "results/containerize.txt"
    conda: "envs/tiny.yaml"
    resources: mem_mb=1024
    shell:
        "command -v python > {output}; "
        "python -c 'import yaml; print(\"pyyaml\", yaml.__version__)' >> {output}"
