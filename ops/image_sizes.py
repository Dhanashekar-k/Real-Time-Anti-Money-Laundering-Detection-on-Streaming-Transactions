"""Sizes of the linux/amd64 images `make cloud-images-build` made (M14).

It writes `results/M14/image_sizes_amd64.json`.

    python -m ops.image_sizes --tag <full git sha the images were built at>

Read from Docker (`docker image inspect`): the size Docker reports for the unpacked image, not a
registry's compressed one. Nothing is built or pushed, and no AWS call is made.
"""

from __future__ import annotations

import argparse
import subprocess

from batch.spark import common
from ops import cloud_scale as cs

OUT = common.ROOT / "results" / "M14" / "image_sizes_amd64.json"


LABEL = "org.opencontainers.image.revision"


def inspect(tag: str) -> dict:
    fmt = '{{.Size}} {{.Architecture}} {{.Os}} {{index .Config.Labels "' + LABEL + '"}}'
    out = subprocess.run(
        ["docker", "image", "inspect", tag, "--format", fmt],
        capture_output=True, text=True, check=True,
    ).stdout.split()  # fmt: skip
    return {
        "inspect_size_bytes": int(out[0]), "architecture": out[1], "os": out[2],
        "revision_label": out[3] if len(out) > 3 else None,
    }  # fmt: skip


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--tag", required=True, help="the git SHA the amd64 images are tagged with")
    args = p.parse_args(argv)
    images = {
        i["name"]: inspect(f"stream-aml-amd64/{i['name']}:{args.tag}") for i in cs.load_images()
    }
    doc = {
        "what": "linux/amd64 cross-builds (docker buildx --platform linux/amd64) of every image in "
        "infra/docker/images.yaml; sizes as Docker reports them (not a registry's compressed size)",
        "built_at_git_sha": args.tag,
        "images": images,
        "total_bytes": sum(v["inspect_size_bytes"] for v in images.values()),
        "all_amd64": all(v["architecture"] == "amd64" for v in images.values()),
        **common.provenance(),
    }
    common.write_json(OUT, doc)
    print(f"wrote {OUT}: {len(images)} images, {doc['total_bytes'] / 1e9:.2f} GB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
