"""`make api`: serve the review API with uvicorn on 127.0.0.1.

uv run python -m services.api.main [--db aml_m10_study] [--port 8000]
"""

from __future__ import annotations

import argparse


def main(argv: list[str] | None = None) -> int:
    import uvicorn

    from services.api.app import create_app

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=None, help="database name (default AML_API_DB, else `aml`)")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--host", default="127.0.0.1")
    args = p.parse_args(argv)
    uvicorn.run(create_app(dbname=args.db), host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
