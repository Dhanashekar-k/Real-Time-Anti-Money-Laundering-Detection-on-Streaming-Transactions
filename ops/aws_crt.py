"""Fail at the start, not halfway through a session, when this machine's Python cannot use an
`aws login` profile.

    python -m ops.aws_crt        # exit 0 = fine, exit 2 = the message says what to run

botocore resolves a profile that has `login_session` (written by `aws login`) with its login
credential provider, and that provider needs the AWS Common Runtime (`awscrt`, the `botocore[crt]`
extra, dependency group `cloud` in pyproject.toml). Without it the first AWS call from Python raises
MissingDependencyException: pyiceberg's Glue catalog and s3fs in `make cloud-replayer-readcheck`
are such a call. The `aws` CLI that most targets shell out to has its own runtime and does not need
this. A pod does not need it either: EKS Pod Identity hands it container credentials and its
profile has no `login_session` (D84). No AWS call is made here.
"""

from __future__ import annotations

import sys

FIX = "run `uv sync` (dependency group `cloud` in pyproject.toml holds botocore[crt])"


def crt_problem() -> str | None:
    """None when the login provider can load; else one line saying what is missing."""
    try:
        import awscrt  # noqa: F401
    except ImportError as exc:
        return f"awscrt cannot be imported ({exc}): {FIX}"
    try:
        from botocore import credentials
    except ImportError as exc:  # pragma: no cover - botocore comes with pyiceberg and s3fs
        return f"botocore cannot be imported ({exc}): {FIX}"
    if getattr(credentials, "EC", None) is None:
        return (
            "botocore imported awscrt but found no usable crypto in it, so the `aws login` "
            f"credential provider would fail: {FIX}"
        )
    return None


def main() -> int:
    problem = crt_problem()
    if problem:
        print(f"ops.aws_crt: {problem}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
