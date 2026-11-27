"""``segment-engine`` command line: serve the API, backfill a segment, validate a definition."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from dataclasses import asdict
from pathlib import Path

from pydantic import ValidationError

from segment_engine.config import Settings
from segment_engine.dsl import SegmentDefinition


def _serve(args: argparse.Namespace) -> int:
    import uvicorn

    from segment_engine.app import create_app

    uvicorn.run(create_app(), host=args.host, port=args.port)
    return 0


async def _backfill(segment_id: str, notify: bool, batch_size: int) -> int:
    from segment_engine.app import build_services
    from segment_engine.db import create_schema
    from segment_engine.engine import UnknownSegmentError

    settings = Settings.from_env()
    svc = build_services(settings)
    try:
        if settings.create_schema:
            await create_schema(svc.db)
        result = await svc.engine.backfill(segment_id, notify=notify, batch_size=batch_size)
    except UnknownSegmentError:
        print(f"unknown segment: {segment_id}", file=sys.stderr)
        return 1
    finally:
        await svc.http.aclose()
        await svc.db.dispose()
    print(json.dumps(asdict(result)))
    return 0


def _validate(path: Path) -> int:
    try:
        definition = SegmentDefinition.model_validate_json(path.read_bytes())
    except ValidationError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"ok: {definition.id}")
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="segment-engine")
    commands = parser.add_subparsers(dest="command", required=True)

    serve = commands.add_parser("serve", help="run the HTTP API with sweeper and dispatcher")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)

    backfill = commands.add_parser("backfill", help="evaluate a segment for existing customers")
    backfill.add_argument("segment_id")
    backfill.add_argument(
        "--no-notify",
        action="store_true",
        help="record memberships without writing enter/exit notifications to the outbox",
    )
    backfill.add_argument("--batch-size", type=int, default=500)

    validate = commands.add_parser("validate", help="check a segment definition JSON file")
    validate.add_argument("path", type=Path)

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    if args.command == "serve":
        code = _serve(args)
    elif args.command == "backfill":
        code = asyncio.run(_backfill(args.segment_id, not args.no_notify, args.batch_size))
    else:
        code = _validate(args.path)
    sys.exit(code)


if __name__ == "__main__":
    main()
