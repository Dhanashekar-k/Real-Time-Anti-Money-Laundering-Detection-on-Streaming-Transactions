"""Where the data files the jobs read live (spec.yaml, fx_rates.yaml, the names file, bank YAMLs).

Locally they sit next to the code, so `config_file("spec.yaml", features_dir)` is
`features/spec.yaml` as before. On AWS Glue the code is a zip on `sys.path` and a path built from
`__file__` points inside the zip, which `open()` cannot read. Resolution order, first hit wins:

1. `$AML_CONFIG_DIR/<name>`, an explicit override (flat directory; no further search).
2. `<default_dir>/<name>` when that file exists: a normal checkout, nothing changes.
3. `<cwd>/<name>`: Glue copies the job's `--extra-files` to the driver's working directory.
4. The same file inside the code zip, extracted once to the temp directory. This is for the Python
   workers: Glue documents `--extra-files` for the driver only, and a worker that can import the
   code has the zip. (That the zip reaches the workers is assumed, not yet seen on Glue.)
5. `<default_dir>/<name>`, so a missing file fails with the path a person expects (and a new file,
   such as a regenerated names list, is written next to the code).
"""

import os
import tempfile
import zipfile
from pathlib import Path

ENV_VAR = "AML_CONFIG_DIR"


def _inside_zip(path: Path) -> tuple[Path, str] | None:
    """(archive, member) when `path` is `<archive>.zip/<member>` on disk, else None."""
    for parent in path.parents:
        if parent.is_file() and zipfile.is_zipfile(parent):
            return parent, path.relative_to(parent).as_posix()
    return None


def _extract(archive: Path, member: str, name: str) -> Path | None:
    try:
        data = zipfile.ZipFile(archive).read(member)
    except KeyError:
        return None
    target_dir = Path(tempfile.gettempdir()) / "aml_config"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / name
    scratch = target_dir / f".{name}.{os.getpid()}"
    scratch.write_bytes(data)
    scratch.replace(target)  # workers may race: the replace is atomic and the content identical
    return target


def config_file(name: str, default_dir: Path) -> Path:
    override = os.environ.get(ENV_VAR)
    if override:
        return Path(override) / name
    default = default_dir / name
    if default.is_file():
        return default
    in_cwd = Path.cwd() / name
    if in_cwd.is_file():
        return in_cwd
    zipped = _inside_zip(default)
    if zipped is not None:
        extracted = _extract(zipped[0], zipped[1], name)
        if extracted is not None:
            return extracted
    return default
