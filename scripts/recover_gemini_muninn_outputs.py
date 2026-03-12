#!/usr/bin/env python3
"""Replay saved Gemini-to-Muninn output payloads into MuninnDB."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

sys.path.append(str(Path(__file__).resolve().parents[1]))

from scripts.gemini_artifact_to_muninn import (  # noqa: E402
    DEFAULT_MUNINN_BASE_URL,
    write_memories_to_muninn,
)

DEFAULT_INPUT = Path("output/gemini_to_muninn")


@dataclass
class PayloadBundle:
    label: str
    source_path: Path
    vault: str
    memories: list[dict[str, Any]]
    metadata: dict[str, Any]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Recover a partially failed Gemini import by replaying saved Muninn payload artifacts "
            "from disk into MuninnDB."
        )
    )
    parser.add_argument(
        "input_path",
        nargs="?",
        type=Path,
        default=DEFAULT_INPUT,
        help="Payload directory or payload JSON file. Defaults to output/gemini_to_muninn.",
    )
    parser.add_argument(
        "--vault",
        help="Override the payload vault for recovery writes.",
    )
    parser.add_argument(
        "--muninn-base-url",
        default=DEFAULT_MUNINN_BASE_URL,
        help="MuninnDB REST or SDK base URL.",
    )
    parser.add_argument(
        "--muninn-token",
        default=os.environ.get("MUNINN_TOKEN"),
        help="MuninnDB token. Defaults to MUNINN_TOKEN.",
    )
    parser.add_argument(
        "--muninn-mode",
        choices=["rest", "sdk"],
        default="rest",
        help="Write mode for MuninnDB.",
    )
    parser.add_argument(
        "--include-failed",
        action="store_true",
        help="Also replay failed_muninn_payload.json if present.",
    )
    parser.add_argument(
        "--start-index",
        type=int,
        default=1,
        help="1-based memory index to start replaying from within each payload.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Optional max number of memories to replay from each payload after start-index.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate payloads and print the replay plan without writing anything.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print payload discovery and write progress.",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if not args.input_path.exists():
        raise SystemExit(f"Recovery input not found: {args.input_path}")
    if args.start_index < 1:
        raise SystemExit("--start-index must be at least 1")
    if args.limit is not None and args.limit < 1:
        raise SystemExit("--limit must be at least 1")
    if not args.dry_run and not args.muninn_token:
        raise SystemExit("--muninn-token or MUNINN_TOKEN is required unless --dry-run is used.")


def _load_payload(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Recovery payload is invalid JSON at {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise SystemExit(f"Recovery payload root must be an object: {path}")
    return payload


def _bundle_from_payload(path: Path, label: str) -> PayloadBundle:
    payload = _load_payload(path)
    arguments = payload.get("arguments")
    if not isinstance(arguments, dict):
        raise SystemExit(f"Recovery payload missing object 'arguments': {path}")
    vault = arguments.get("vault")
    memories = arguments.get("memories")
    metadata = payload.get("metadata", {})
    if not isinstance(vault, str) or not vault.strip():
        raise SystemExit(f"Recovery payload missing string 'arguments.vault': {path}")
    if not isinstance(memories, list):
        raise SystemExit(f"Recovery payload missing list 'arguments.memories': {path}")
    if not isinstance(metadata, dict):
        metadata = {}
    return PayloadBundle(
        label=label,
        source_path=path,
        vault=vault.strip(),
        memories=[memory for memory in memories if isinstance(memory, dict)],
        metadata=metadata,
    )


def discover_payload_bundles(input_path: Path, include_failed: bool) -> list[PayloadBundle]:
    if input_path.is_file():
        return [_bundle_from_payload(input_path, input_path.stem)]

    bundles: list[PayloadBundle] = []
    main_path = input_path / "muninn_payload.json"
    if main_path.exists():
        bundles.append(_bundle_from_payload(main_path, "primary"))
    failed_path = input_path / "failed_muninn_payload.json"
    if include_failed and failed_path.exists():
        bundles.append(_bundle_from_payload(failed_path, "failed"))

    if not bundles:
        raise SystemExit(
            f"No recovery payloads found in {input_path}. "
            "Expected muninn_payload.json and optionally failed_muninn_payload.json."
        )
    return bundles


def slice_memories(memories: list[dict[str, Any]], start_index: int, limit: int | None) -> list[dict[str, Any]]:
    start = start_index - 1
    selected = memories[start:]
    if limit is not None:
        selected = selected[:limit]
    return selected


def render_plan(bundle: PayloadBundle, selected_memories: list[dict[str, Any]], vault: str) -> str:
    written_ids = bundle.metadata.get("written_engram_ids")
    prior_count = len(written_ids) if isinstance(written_ids, list) else 0
    return (
        f"[recover] payload={bundle.label} source={bundle.source_path} "
        f"vault={vault!r} selected={len(selected_memories)}/{len(bundle.memories)} "
        f"prior_written_ids={prior_count}"
    )


def main() -> None:
    args = parse_args()
    validate_args(args)

    bundles = discover_payload_bundles(args.input_path, include_failed=args.include_failed)
    total_selected = 0
    all_written_ids: dict[str, list[str]] = {}

    for bundle in bundles:
        selected_memories = slice_memories(bundle.memories, args.start_index, args.limit)
        target_vault = args.vault or bundle.vault
        print(render_plan(bundle, selected_memories, target_vault), flush=True)
        total_selected += len(selected_memories)
        if args.dry_run or not selected_memories:
            continue

        written_ids = asyncio.run(
            write_memories_to_muninn(
                base_url=args.muninn_base_url,
                token=args.muninn_token,
                vault=target_vault,
                memories=selected_memories,
                verbose=args.verbose,
                mode=args.muninn_mode,
            )
        )
        all_written_ids[bundle.label] = written_ids
        print(
            f"[recover] wrote {len(written_ids)} memories from {bundle.label} into vault={target_vault!r}",
            flush=True,
        )

    if args.dry_run:
        print(f"[recover] dry run complete; selected {total_selected} memories", flush=True)
        return

    if all_written_ids:
        print(
            f"[recover] recovery complete; wrote {sum(len(ids) for ids in all_written_ids.values())} memories",
            flush=True,
        )
    else:
        print("[recover] no memories selected for recovery", flush=True)


if __name__ == "__main__":
    main()
