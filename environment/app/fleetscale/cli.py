"""JSON command line interface."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace

from .config import EngineConfig
from .db import init_db
from .engine import DispatchEngine
from .models import FleetScaleError


def _read_jsonl(path: str):
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fleetscale")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def command(name: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name)
        p.add_argument("--db", required=True)
        return p

    command("init")
    p = command("summary")
    p.add_argument("--warehouse", action="append")
    p = command("import")
    p.add_argument("--manifest-id", required=True)
    p.add_argument("--file", required=True, help="JSON-lines manifest")
    p.add_argument("--chunk-size", type=int, default=EngineConfig.chunk_size)
    p = command("dispatch")
    p.add_argument("--wave-id", required=True)
    p.add_argument("--warehouse", action="append")
    p.add_argument("--limit", type=int, default=500)
    p.add_argument("--now", type=int, default=0)
    p = command("reserve")
    p.add_argument("--warehouse", required=True)
    p.add_argument("--ref", required=True)
    p.add_argument("--bays", type=int, default=1)
    p = command("quote")
    p.add_argument("--origin", required=True)
    p.add_argument("--dest", required=True)
    p.add_argument("--tier", required=True)
    p.add_argument("--weight", type=int, required=True)
    p.add_argument("--at", type=int, default=0)
    p = command("simulate-peak")
    p.add_argument("--arrivals", required=True, help="JSON-lines arrival trace")
    p.add_argument("--manifest-id", default="PEAK")
    p.add_argument("--rate-per-s", type=int, default=EngineConfig.rate_per_s)
    p.add_argument("--burst", type=int, default=EngineConfig.burst)
    p.add_argument("--service-per-tick", type=int, default=EngineConfig.service_per_tick)
    p.add_argument("--warehouse-slots", type=int, default=EngineConfig.warehouse_slots)
    p.add_argument("--express-slots", type=int, default=EngineConfig.express_slots)
    return parser


def _run(args: argparse.Namespace) -> tuple[dict, int]:
    if args.cmd == "init":
        init_db(args.db).close()
        return {"db": args.db, "initialized": True}, 0

    cfg = EngineConfig()
    if args.cmd == "import":
        cfg = replace(cfg, chunk_size=args.chunk_size)
    elif args.cmd == "simulate-peak":
        cfg = replace(
            cfg,
            rate_per_s=args.rate_per_s,
            burst=args.burst,
            service_per_tick=args.service_per_tick,
            warehouse_slots=args.warehouse_slots,
            express_slots=args.express_slots,
        )
    engine = DispatchEngine(args.db, cfg)
    try:
        if args.cmd == "summary":
            return engine.repository.warehouse_load_summary(args.warehouse), 0
        if args.cmd == "import":
            return engine.import_manifest(args.manifest_id, _read_jsonl(args.file)).to_dict(), 0
        if args.cmd == "dispatch":
            return engine.run_dispatch(args.wave_id, args.warehouse, args.limit, args.now), 0
        if args.cmd == "reserve":
            return engine.allocator.reserve(args.warehouse, args.ref, args.bays), 0
        if args.cmd == "quote":
            return engine.quote(args.origin, args.dest, args.tier, args.weight, args.at), 0
        return engine.run_peak(_read_jsonl(args.arrivals), args.manifest_id), 0
    finally:
        engine.close()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        payload, code = _run(args)
    except FleetScaleError as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps(payload, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
