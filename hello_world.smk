###########################
# 'Hello, world!' Snakemake example - containerized, with the hostnames of the nodes involved
#
# Forked from https://github.com/jperkel/Snakemake_example
#
# Changes:
#   - all rules run in a container (needs --software-deployment-method apptainer)
#   - every rule records the node it ran on, the final file lists them
#   - plain strings instead of set/generator syntax in input/output
#   - the name file is a real input of rule 'helloworld' and can be set via config:
#       name_file: local path (default: name.txt from this repository)
#                  or a remote URL like s3://bucket/path/name.txt
#   - rule 'publish' copies the result to config 'outdir' (like publishDir in Nextflow):
#       outdir: local folder (default: results) or a remote URL like s3://bucket/path
#     Remote URLs are handled by Snakemake storage plugins (S3: snakemake-storage-plugin-s3,
#     credentials via --storage-s3-* options or SNAKEMAKE_STORAGE_S3_* environment variables).
#
# Examples:
#   snakemake -s hello_world.smk --sdm apptainer --cores 1
#   snakemake -s hello_world.smk --sdm apptainer --cores 1 --config name_file=my_name.txt
#   snakemake -s hello_world.smk --sdm apptainer --cores 1 --config name_file=s3://bucket/name.txt
#   snakemake -s hello_world.smk --sdm apptainer --cores 1 --config outdir=s3://bucket/results
###########################

# Container for all rules. Snakemake runs every shell command with "bash -c", so the image
# must contain bash. The official bash image (Alpine + bash) also provides split, tr, wc and uname.
# uname -n inside Apptainer returns the host's node name.
container: "docker://bash:5.2"

# Defaults, can be overridden with --config or --configfile
config.setdefault("name_file", "name.txt")
config.setdefault("n_chunks", 8)
config.setdefault("outdir", "results")


def as_storage(path):
    """
    Local paths are used as they are. Remote URLs (s3://..., https://...) are wrapped with
    storage(), which picks the matching storage plugin from the URL - similar to how
    Nextflow handles s3:// paths. Works for inputs (downloaded before the rule runs) and
    outputs (uploaded after the rule finished). Only remote runs need the storage plugin.
    """
    return storage(path) if "://" in path else path


outdir = config["outdir"].rstrip("/")


hello_string = "Hello, world, my name is"
tmpfile = "hello-world.tmp"

# The name is only known when rule 'helloworld' runs, so the message length is unknown when
# the workflow is parsed. Therefore the message is split into a fixed number of chunks.
letters = "abcdefghijklmnopqrstuvwxyz"
chunks = [f"chunk_a{letter}" for letter in letters[: config["n_chunks"]]]


rule all:
    input:
        as_storage(f"{outdir}/hello-world.txt"),


rule clean:
    shell:
        "rm -rf chunk_a* {tmpfile} hello-world.txt hosts"


rule helloworld:
    input:
        name=as_storage(config["name_file"]),
    output:
        msg=tmpfile,
        host="hosts/helloworld.txt",
    shell:
        "echo \"{hello_string} $(head -n 1 {input.name})!\" > {output.msg} && "
        "echo \"helloworld: $(uname -n)\" > {output.host}"


rule split:
    input:
        tmpfile,
    output:
        chunks=chunks,
        host="hosts/split.txt",
    params:
        n=len(chunks),
    shell:
        # chunk size = ceil(file size / n); fewer chunks than n are possible -> create empty ones
        "size=$(( ($(wc -c < {input}) + {params.n} - 1) / {params.n} )) && "
        "[ $size -gt 0 ] || size=1; "
        "split -b $size {input} chunk_ && "
        "for c in {output.chunks}; do [ -f $c ] || : > $c; done && "
        "echo \"split:      $(uname -n)\" > {output.host}"


rule toupper:
    input:
        chunks=chunks,
        hosts=["hosts/helloworld.txt", "hosts/split.txt"],
    output:
        "hello-world.txt",
    shell:
        "cat {input.chunks} | tr a-z A-Z > {output} && "
        "echo 'Ran on:' >> {output} && "
        "cat {input.hosts} >> {output} && "
        "echo \"toupper:    $(uname -n)\" >> {output}"


# Counterpart of Nextflow's "publishDir params.outdir, mode: 'copy'":
# the rule writes to the local path Snakemake gives it, Snakemake uploads it if outdir is remote.
rule publish:
    input:
        "hello-world.txt",
    output:
        as_storage(f"{outdir}/hello-world.txt"),
    shell:
        "cp {input} {output}"
