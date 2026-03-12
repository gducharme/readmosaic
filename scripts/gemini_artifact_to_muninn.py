#!/usr/bin/env python3
"""Extract Gemini conversation artifacts into Muninn memories."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib import error, request
from urllib.parse import urlencode

sys.path.append(str(Path(__file__).resolve().parents[1]))

from libs.local_llm import (  # noqa: E402
    DEFAULT_LM_STUDIO_CHAT_COMPLETIONS_URL,
    LocalLLMRequestError,
    request_chat_completion_content,
)
from libs.entity_canonicalization import (  # noqa: E402
    EntityCandidate,
    EntityCanonicalizer,
)

DEFAULT_MODEL = "huihui-qwen3.5-35b-a3b-abliterated-i1"
DEFAULT_OUTPUT_DIR = Path("output/gemini_to_muninn")
DEFAULT_MUNINN_BASE_URL = "http://localhost:8475"
ALLOWED_MEMORY_TYPES = {
    "fact",
    "decision",
    "observation",
    "preference",
    "issue",
    "task",
    "procedure",
    "event",
    "goal",
    "constraint",
    "identity",
    "reference",
}


@dataclass
class Turn:
    index: int
    role: str
    text: str
    source_path: str
    is_thought: bool = False


@dataclass
class Exchange:
    index: int
    user_turn: Turn | None
    model_turns: list[Turn]

    def transcript_block(self) -> str:
        lines: list[str] = []
        if self.user_turn is not None:
            lines.append(f"[USER #{self.user_turn.index}]")
            lines.append(self.user_turn.text)
        for turn in self.model_turns:
            lines.append("")
            lines.append(f"[MODEL #{turn.index}]")
            lines.append(turn.text)
        return "\n".join(lines).strip()


@dataclass
class ExtractionFailure:
    exchange_index: int
    user_turn_index: int | None
    model_turn_indexes: list[int]
    error: str
    transcript: str


def log(message: str, enabled: bool) -> None:
    if enabled:
        print(message, flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Parse a Gemini conversation artifact, extract turn-by-turn memories with a local "
            "LM Studio model, and optionally write the extracted memories into MuninnDB."
        )
    )
    parser.add_argument("input_path", type=Path, help="Path to the Gemini artifact JSON file.")
    parser.add_argument(
        "--vault",
        default="default",
        help="Target Muninn vault name for the emitted MCP payload.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help="LM Studio model identifier.",
    )
    parser.add_argument(
        "--base-url",
        default=DEFAULT_LM_STUDIO_CHAT_COMPLETIONS_URL,
        help="LM Studio chat completions URL.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=180,
        help="HTTP timeout in seconds for each model request.",
    )
    parser.add_argument(
        "--temperature",
        type=float,
        default=0.0,
        help="Sampling temperature for extraction.",
    )
    parser.add_argument(
        "--conversation-title",
        help="Optional label to include in generated metadata.",
    )
    parser.add_argument(
        "--include-thoughts",
        action="store_true",
        help="Include Gemini thought text in extraction instead of skipping it.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Directory for transcript and Muninn payload artifacts.",
    )
    parser.add_argument(
        "--muninn-base-url",
        default=DEFAULT_MUNINN_BASE_URL,
        help="MuninnDB REST base URL used by the Python SDK.",
    )
    parser.add_argument(
        "--muninn-token",
        default=os.environ.get("MUNINN_TOKEN"),
        help="MuninnDB bearer token. Defaults to the MUNINN_TOKEN environment variable.",
    )
    parser.add_argument(
        "--muninn-mode",
        choices=["rest", "sdk"],
        default="rest",
        help="Write mode for MuninnDB. Use 'rest' for the JSON API or 'sdk' for the Python client.",
    )
    parser.add_argument(
        "--write-to-muninn",
        action="store_true",
        help="Write extracted memories directly to MuninnDB using the Python SDK.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse and normalize the artifact without calling the local model.",
    )
    parser.add_argument(
        "--max-exchanges",
        type=int,
        help="Optional cap on the number of parsed exchanges to process.",
    )
    parser.add_argument(
        "--extraction-retries",
        type=int,
        default=2,
        help="Retries for transient local model failures per exchange after the initial attempt.",
    )
    parser.add_argument(
        "--stdout-only",
        action="store_true",
        help="Print the final MCP payload to stdout without writing files.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print parsing, extraction, and Muninn write progress.",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if not args.input_path.exists():
        raise SystemExit(f"Input artifact not found: {args.input_path}")
    if args.input_path.suffix.lower() != ".json":
        raise SystemExit("Input artifact must be a JSON file.")
    if args.timeout < 1:
        raise SystemExit("--timeout must be at least 1")
    if args.extraction_retries < 0:
        raise SystemExit("--extraction-retries must be at least 0")
    if args.max_exchanges is not None and args.max_exchanges < 1:
        raise SystemExit("--max-exchanges must be at least 1")
    if args.write_to_muninn and not args.muninn_token:
        raise SystemExit("--write-to-muninn requires --muninn-token or MUNINN_TOKEN.")


def load_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Artifact JSON is invalid: {exc}") from exc
    if not isinstance(payload, dict):
        raise SystemExit("Artifact JSON root must be an object.")
    return payload


def _collect_text_parts(parts: Any, include_thoughts: bool, parent_path: str) -> list[str]:
    texts: list[str] = []
    if not isinstance(parts, list):
        return texts
    for idx, part in enumerate(parts):
        if not isinstance(part, dict):
            continue
        if not include_thoughts and bool(part.get("thought")):
            continue
        text = part.get("text")
        if isinstance(text, str) and text.strip():
            texts.append(text.strip())
    return texts


def extract_turns(payload: dict[str, Any], include_thoughts: bool = False) -> list[Turn]:
    chunked_prompt = payload.get("chunkedPrompt")
    if not isinstance(chunked_prompt, dict):
        raise SystemExit("Artifact missing object field 'chunkedPrompt'.")
    chunks = chunked_prompt.get("chunks")
    if not isinstance(chunks, list) or not chunks:
        raise SystemExit("Artifact missing non-empty array 'chunkedPrompt.chunks'.")

    turns: list[Turn] = []
    for idx, chunk in enumerate(chunks, start=1):
        if not isinstance(chunk, dict):
            continue
        role = chunk.get("role")
        if role not in {"user", "model"}:
            continue
        is_thought = bool(chunk.get("isThought"))
        if is_thought and not include_thoughts:
            continue

        text_value = chunk.get("text")
        text: str | None = text_value.strip() if isinstance(text_value, str) and text_value.strip() else None
        if text is None:
            part_texts = _collect_text_parts(chunk.get("parts"), include_thoughts, f"chunkedPrompt.chunks[{idx - 1}]")
            if part_texts:
                text = "\n".join(part_texts).strip()
        if not text:
            continue

        turns.append(
            Turn(
                index=idx,
                role=role,
                text=text,
                source_path=f"chunkedPrompt.chunks[{idx - 1}]",
                is_thought=is_thought,
            )
        )

    if not turns:
        raise SystemExit("No text conversation turns were extracted from the artifact.")
    return turns


def build_exchanges(turns: list[Turn]) -> list[Exchange]:
    exchanges: list[Exchange] = []
    current_user: Turn | None = None
    current_model_turns: list[Turn] = []

    def flush() -> None:
        if current_user is None and not current_model_turns:
            return
        exchanges.append(
            Exchange(
                index=len(exchanges) + 1,
                user_turn=current_user,
                model_turns=list(current_model_turns),
            )
        )

    for turn in turns:
        if turn.role == "user":
            flush()
            current_user = turn
            current_model_turns = []
            continue
        if current_user is None and not current_model_turns:
            current_model_turns = [turn]
            continue
        current_model_turns.append(turn)

    flush()
    return exchanges


def render_transcript(turns: list[Turn]) -> str:
    lines: list[str] = []
    for turn in turns:
        lines.append(f"[{turn.role.upper()} #{turn.index}]")
        lines.append(turn.text)
        lines.append("")
    return "\n".join(lines).strip()


def extraction_system_prompt() -> str:
    return (
        "You extract atomic Muninn memories from one conversation exchange. "
        "Focus on durable facts, decisions, preferences, procedures, goals, constraints, issues, "
        "events, or references that are explicitly present in the text. "
        "Do not invent facts. Ignore chain-of-thought. "
        "When the exchange is creative, fictional, lyrical, surreal, speculative, or stylistically "
        "performative, do not convert its imagery into literal world-truth. Prefer 'reference', "
        "'event', or 'preference' over 'fact' unless the text states a real-world fact directly. "
        "Use short concepts. Tags must be lowercase slugs. "
        "Add provenance/style tags when appropriate, including tags such as "
        "'creative', 'fictional', 'surreal', 'psychedelic', 'lyrical', 'generated', "
        "'assistant-generated', 'user-authored', or 'symbolic'. "
        "When useful, include a compact 'entities' array with named entities mentioned by the memory "
        "and an 'entity_relationships' array describing typed links between those entities."
    )


def build_exchange_prompt(exchange: Exchange, conversation_title: str | None) -> str:
    heading = conversation_title or "Gemini conversation import"
    return (
        f"Conversation title: {heading}\n"
        f"Exchange index: {exchange.index}\n\n"
        "Extract only explicit memories from this exchange.\n"
        "If there are no durable memories, return {\"memories\": []}.\n\n"
        f"{exchange.transcript_block()}"
    )


def parse_model_json(raw: str) -> dict[str, Any]:
    text = raw.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end == -1 or end <= start:
            raise SystemExit(f"Model returned non-JSON extraction payload: {raw[:600]}")
        try:
            parsed = json.loads(text[start : end + 1])
        except json.JSONDecodeError as exc:
            raise SystemExit(f"Model returned invalid extraction JSON: {raw[:600]}") from exc

    if not isinstance(parsed, dict):
        raise SystemExit("Model extraction payload must be a JSON object.")
    return parsed


def extraction_response_format() -> dict[str, Any]:
    return {
        "type": "json_schema",
        "json_schema": {
            "name": "muninn_memories",
            "schema": {
                "type": "object",
                "properties": {
                    "memories": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "concept": {"type": "string"},
                                "type": {
                                    "type": "string",
                                    "enum": sorted(ALLOWED_MEMORY_TYPES),
                                },
                                "summary": {"type": "string"},
                                "content": {"type": "string"},
                                "tags": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "minItems": 1,
                                },
                                "entities": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "name": {"type": "string"},
                                            "type": {"type": "string"},
                                        },
                                        "required": ["name", "type"],
                                        "additionalProperties": False,
                                    },
                                },
                                "entity_relationships": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "from_entity": {"type": "string"},
                                            "to_entity": {"type": "string"},
                                            "rel_type": {"type": "string"},
                                            "weight": {"type": "number"},
                                        },
                                        "required": ["from_entity", "to_entity", "rel_type"],
                                        "additionalProperties": False,
                                    },
                                },
                            },
                            "required": ["concept", "type", "summary", "content", "tags"],
                            "additionalProperties": False,
                        },
                    }
                },
                "required": ["memories"],
                "additionalProperties": False,
            },
        },
    }


def normalize_memory(
    memory: dict[str, Any],
    exchange: Exchange,
    canonicalizer: EntityCanonicalizer,
) -> dict[str, Any] | None:
    concept = memory.get("concept")
    content = memory.get("content")
    if not isinstance(concept, str) or not concept.strip():
        return None
    if not isinstance(content, str) or not content.strip():
        return None

    memory_type = memory.get("type", "fact")
    if not isinstance(memory_type, str) or memory_type not in ALLOWED_MEMORY_TYPES:
        memory_type = "fact"

    summary = memory.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        summary = f"Extracted from Gemini exchange {exchange.index}."

    tags_raw = memory.get("tags", [])
    tags: list[str] = []
    if isinstance(tags_raw, list):
        for item in tags_raw:
            if isinstance(item, str) and item.strip():
                tags.append(item.strip().lower().replace(" ", "-"))

    tags.extend(["gemini-import", "gemini-artifact", "muninn"])
    tags = list(dict.fromkeys(tags))
    normalized: dict[str, Any] = {
        "concept": concept.strip(),
        "type": memory_type,
        "summary": summary.strip(),
        "content": content.strip(),
        "tags": tags,
    }

    entities_raw = memory.get("entities", [])
    normalized_entities: list[dict[str, str]] = []
    seen_entities: set[tuple[str, str]] = set()
    if isinstance(entities_raw, list):
        for item in entities_raw:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            entity_type = item.get("type")
            if not isinstance(name, str) or not name.strip():
                continue
            if not isinstance(entity_type, str) or not entity_type.strip():
                entity_type = "other"
            resolved = canonicalizer.resolve(
                EntityCandidate(name=name.strip(), entity_type=entity_type.strip())
            )
            key = (resolved.canonical_name, resolved.entity_type)
            if key in seen_entities:
                continue
            seen_entities.add(key)
            normalized_entities.append(
                {"name": resolved.canonical_name, "type": resolved.entity_type}
            )

    if normalized_entities:
        normalized["entities"] = normalized_entities
        available_names = {entity["name"] for entity in normalized_entities}
        relationships_raw = memory.get("entity_relationships", [])
        normalized_relationships: list[dict[str, Any]] = []
        seen_relationships: set[tuple[str, str, str]] = set()
        if isinstance(relationships_raw, list):
            for item in relationships_raw:
                if not isinstance(item, dict):
                    continue
                from_entity = item.get("from_entity")
                to_entity = item.get("to_entity")
                rel_type = item.get("rel_type")
                if not isinstance(from_entity, str) or not from_entity.strip():
                    continue
                if not isinstance(to_entity, str) or not to_entity.strip():
                    continue
                if not isinstance(rel_type, str) or not rel_type.strip():
                    continue
                from_resolved = canonicalizer.resolve(
                    EntityCandidate(name=from_entity.strip(), entity_type="other")
                ).canonical_name
                to_resolved = canonicalizer.resolve(
                    EntityCandidate(name=to_entity.strip(), entity_type="other")
                ).canonical_name
                if from_resolved not in available_names or to_resolved not in available_names:
                    continue
                key = (from_resolved, rel_type.strip(), to_resolved)
                if key in seen_relationships:
                    continue
                seen_relationships.add(key)
                relationship: dict[str, Any] = {
                    "from_entity": from_resolved,
                    "to_entity": to_resolved,
                    "rel_type": rel_type.strip(),
                }
                weight = item.get("weight")
                if isinstance(weight, (int, float)):
                    relationship["weight"] = float(weight)
                normalized_relationships.append(relationship)
        if normalized_relationships:
            normalized["entity_relationships"] = normalized_relationships

    return normalized


def extract_memories_from_exchange(
    exchange: Exchange,
    args: argparse.Namespace,
    conversation_title: str | None,
    canonicalizer: EntityCanonicalizer,
) -> list[dict[str, Any]]:
    if args.dry_run:
        return []

    prompt = build_exchange_prompt(exchange, conversation_title)
    attempts = args.extraction_retries + 1
    raw = ""
    last_error: LocalLLMRequestError | None = None
    for attempt in range(1, attempts + 1):
        try:
            raw = request_chat_completion_content(
                args.base_url,
                args.model,
                extraction_system_prompt(),
                prompt,
                args.timeout,
                temperature=args.temperature,
                response_format=extraction_response_format(),
            )
            last_error = None
            break
        except LocalLLMRequestError as exc:
            last_error = exc
            if not exc.retriable or attempt >= attempts:
                raise
            delay_seconds = min(5.0, float(attempt))
            log(
                f"[llm] exchange {exchange.index} attempt {attempt}/{attempts} failed: {exc}. "
                f"Retrying in {delay_seconds:.1f}s",
                args.verbose,
            )
            time.sleep(delay_seconds)
    if last_error is not None:
        raise last_error
    parsed = parse_model_json(raw)
    memories = parsed.get("memories", [])
    if not isinstance(memories, list):
        raise SystemExit(f"Model extraction for exchange {exchange.index} returned non-list 'memories'.")

    normalized: list[dict[str, Any]] = []
    for item in memories:
        if not isinstance(item, dict):
            continue
        memory = normalize_memory(item, exchange, canonicalizer)
        if memory is not None:
            normalized.append(memory)
    return normalized


def dedupe_memories(memories: list[dict[str, Any]]) -> list[dict[str, Any]]:
    deduped: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for memory in memories:
        key = (memory["concept"].strip().lower(), memory["content"].strip().lower())
        if key in seen:
            continue
        seen.add(key)
        deduped.append(memory)
    return deduped


def build_mcp_payload(
    args: argparse.Namespace,
    artifact_path: Path,
    turns: list[Turn],
    exchanges: list[Exchange],
    memories: list[dict[str, Any]],
    conversation_title: str | None,
) -> dict[str, Any]:
    metadata = {
        "source_artifact": str(artifact_path),
        "imported_at": datetime.now(timezone.utc).isoformat(),
        "turn_count": len(turns),
        "exchange_count": len(exchanges),
        "vault": args.vault,
        "model": args.model,
        "conversation_title": conversation_title,
    }
    return {
        "tool": "mcp__muninn__muninn_remember_batch",
        "arguments": {
            "vault": args.vault,
            "memories": memories,
        },
        "metadata": metadata,
    }


def build_failed_mcp_payload(
    args: argparse.Namespace,
    artifact_path: Path,
    exchanges: list[Exchange],
    failures: list[ExtractionFailure],
    conversation_title: str | None,
) -> dict[str, Any]:
    failure_memories: list[dict[str, Any]] = []
    exchanges_by_index = {exchange.index: exchange for exchange in exchanges}
    for failure in failures:
        exchange = exchanges_by_index.get(failure.exchange_index)
        tags = [
            "gemini-import",
            "gemini-artifact",
            "muninn",
            "gemini-import-failure",
        ]
        if exchange and exchange.user_turn and exchange.user_turn.text:
            tags.append("has-user-turn")
        failure_memories.append(
            {
                "concept": f"gemini_import_failure_exchange_{failure.exchange_index}",
                "type": "issue",
                "summary": (
                    f"Gemini import extraction failed for exchange {failure.exchange_index}: "
                    f"{failure.error[:180]}"
                ),
                "content": (
                    f"Source artifact: {artifact_path}\n"
                    f"Conversation title: {conversation_title or ''}\n"
                    f"Exchange index: {failure.exchange_index}\n"
                    f"User turn index: {failure.user_turn_index}\n"
                    f"Model turn indexes: {failure.model_turn_indexes}\n"
                    f"Error: {failure.error}\n\n"
                    f"Transcript:\n{failure.transcript}"
                ).strip(),
                "tags": tags,
            }
        )
    metadata = {
        "source_artifact": str(artifact_path),
        "imported_at": datetime.now(timezone.utc).isoformat(),
        "vault": args.vault,
        "model": args.model,
        "conversation_title": conversation_title,
        "failure_count": len(failures),
    }
    return {
        "tool": "mcp__muninn__muninn_remember_batch",
        "arguments": {
            "vault": args.vault,
            "memories": failure_memories,
        },
        "metadata": metadata,
    }


def _load_muninn_client_class() -> Any:
    try:
        from muninn import MuninnClient  # type: ignore
    except ImportError as exc:
        raise SystemExit(
            "Muninn Python SDK import failed. The published docs point to "
            "`pip install muninndb` and `from muninn import MuninnClient`, but the "
            "currently installed PyPI package on this machine does not provide the "
            "`muninn` module. Install a fixed SDK build, or use artifact mode without "
            "--write-to-muninn until the package is corrected."
        ) from exc
    return MuninnClient


async def write_memories_to_muninn(
    *,
    base_url: str,
    token: str,
    vault: str,
    memories: list[dict[str, Any]],
    verbose: bool,
    mode: str,
) -> list[str]:
    if mode == "rest":
        return write_memories_to_muninn_rest(
            base_url=base_url,
            token=token,
            vault=vault,
            memories=memories,
            verbose=verbose,
        )

    MuninnClient = _load_muninn_client_class()
    eng_ids: list[str] = []
    async with MuninnClient(base_url, token=token) as client:
        log(f"[muninn] health check -> {base_url}", verbose)
        await client.health()
        for idx, memory in enumerate(memories, start=1):
            log(
                f"[muninn] write {idx}/{len(memories)} concept={memory['concept']!r} vault={vault!r}",
                verbose,
            )
            eng_id = await client.write(
                vault=vault,
                concept=memory["concept"],
                content=memory["content"],
                tags=memory.get("tags", []),
            )
            eng_ids.append(str(eng_id))
            log(f"[muninn] wrote engram_id={eng_id}", verbose)
    return eng_ids


def _muninn_rest_url(base_url: str, path: str, query: dict[str, str] | None = None) -> str:
    root = base_url.rstrip("/")
    if root.endswith("/mcp"):
        root = root[: -len("/mcp")]
    url = f"{root}{path}"
    if query:
        url += "?" + urlencode(query)
    return url


def _muninn_rest_request(url: str, token: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if token:
        headers["X-API-Key"] = token
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = request.Request(url, data=data, headers=headers, method="POST" if payload is not None else "GET")
    try:
        with request.urlopen(req, timeout=30) as response:
            body = response.read().decode("utf-8")
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise SystemExit(f"Muninn REST request failed ({exc.code}) for {url}: {detail[:800]}") from exc
    except error.URLError as exc:
        raise SystemExit(f"Failed to contact Muninn REST API at {url}: {exc}") from exc

    if not body.strip():
        return {}
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Muninn REST API returned invalid JSON from {url}: {body[:800]}") from exc
    if not isinstance(parsed, dict):
        raise SystemExit(f"Muninn REST API returned non-object JSON from {url}.")
    return parsed


def _extract_engram_id(response_payload: dict[str, Any]) -> str:
    for key in ("id", "engram_id", "engramId"):
        value = response_payload.get(key)
        if isinstance(value, str) and value.strip():
            return value
    data = response_payload.get("data")
    if isinstance(data, dict):
        for key in ("id", "engram_id", "engramId"):
            value = data.get(key)
            if isinstance(value, str) and value.strip():
                return value
    return "<unknown>"


def write_memories_to_muninn_rest(
    *,
    base_url: str,
    token: str,
    vault: str,
    memories: list[dict[str, Any]],
    verbose: bool,
) -> list[str]:
    health_url = _muninn_rest_url(base_url, "/api/health")
    try:
        log(f"[muninn] health check -> {health_url}", verbose)
        _muninn_rest_request(health_url, token)
    except SystemExit as exc:
        log(f"[muninn] health check failed but continuing to write: {exc}", verbose)

    write_url = _muninn_rest_url(base_url, "/api/engrams")
    eng_ids: list[str] = []
    for idx, memory in enumerate(memories, start=1):
        payload = {
            "vault": vault,
            "concept": memory["concept"],
            "content": memory["content"],
            "tags": memory.get("tags", []),
        }
        if "entities" in memory:
            payload["entities"] = memory["entities"]
        if "entity_relationships" in memory:
            payload["entity_relationships"] = memory["entity_relationships"]
        log(
            f"[muninn] rest write {idx}/{len(memories)} concept={memory['concept']!r} vault={vault!r}",
            verbose,
        )
        response_payload = _muninn_rest_request(write_url, token, payload)
        engram_id = _extract_engram_id(response_payload)
        eng_ids.append(engram_id)
        log(f"[muninn] wrote engram_id={engram_id}", verbose)
    return eng_ids


def write_artifacts(
    output_dir: Path,
    turns: list[Turn],
    exchanges: list[Exchange],
    payload: dict[str, Any],
    failed_payload: dict[str, Any] | None = None,
    failure_report: dict[str, Any] | None = None,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)

    transcript_payload = {
        "turns": [
            {
                "index": turn.index,
                "role": turn.role,
                "text": turn.text,
                "source_path": turn.source_path,
                "is_thought": turn.is_thought,
            }
            for turn in turns
        ],
        "exchanges": [
            {
                "index": exchange.index,
                "user_turn_index": exchange.user_turn.index if exchange.user_turn else None,
                "model_turn_indexes": [turn.index for turn in exchange.model_turns],
                "transcript": exchange.transcript_block(),
            }
            for exchange in exchanges
        ],
    }

    (output_dir / "normalized_transcript.json").write_text(
        json.dumps(transcript_payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    (output_dir / "normalized_transcript.txt").write_text(
        render_transcript(turns) + "\n",
        encoding="utf-8",
    )
    (output_dir / "muninn_payload.json").write_text(
        json.dumps(payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    if failed_payload is not None:
        (output_dir / "failed_muninn_payload.json").write_text(
            json.dumps(failed_payload, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
    if failure_report is not None:
        (output_dir / "failed_exchanges.json").write_text(
            json.dumps(failure_report, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )


def main() -> None:
    args = parse_args()
    validate_args(args)

    artifact = load_json(args.input_path)
    conversation_title = args.conversation_title or args.input_path.stem
    turns = extract_turns(artifact, include_thoughts=args.include_thoughts)
    log(f"[parse] extracted {len(turns)} text turns from artifact", args.verbose)
    for turn in turns:
        preview = turn.text.replace("\n", " ")[:140]
        log(
            f"[parse] turn #{turn.index} role={turn.role} thought={turn.is_thought} source={turn.source_path} text={preview!r}",
            args.verbose,
        )
    exchanges = build_exchanges(turns)
    if args.max_exchanges is not None:
        exchanges = exchanges[: args.max_exchanges]
    log(f"[parse] built {len(exchanges)} exchanges", args.verbose)
    canonicalizer = EntityCanonicalizer()

    all_memories: list[dict[str, Any]] = []
    failures: list[ExtractionFailure] = []
    for exchange in exchanges:
        log(
            f"[llm] exchange {exchange.index}/{len(exchanges)} user_turn="
            f"{exchange.user_turn.index if exchange.user_turn else 'none'} "
            f"model_turns={[turn.index for turn in exchange.model_turns]}",
            args.verbose,
        )
        log(f"[llm] transcript:\n{exchange.transcript_block()}\n", args.verbose)
        try:
            extracted = extract_memories_from_exchange(
                exchange, args, conversation_title, canonicalizer
            )
        except LocalLLMRequestError as exc:
            failure = ExtractionFailure(
                exchange_index=exchange.index,
                user_turn_index=exchange.user_turn.index if exchange.user_turn else None,
                model_turn_indexes=[turn.index for turn in exchange.model_turns],
                error=str(exc),
                transcript=exchange.transcript_block(),
            )
            failures.append(failure)
            log(
                f"[llm] exchange {exchange.index} failed after retries: {exc}",
                args.verbose,
            )
            continue
        log(f"[llm] extracted {len(extracted)} memories for exchange {exchange.index}", args.verbose)
        for idx, memory in enumerate(extracted, start=1):
            log(
                f"[llm] memory {idx} concept={memory['concept']!r} type={memory['type']!r} "
                f"tags={memory.get('tags', [])}",
                args.verbose,
            )
            log(f"[llm] summary={memory['summary']!r}", args.verbose)
            log(f"[llm] content={memory['content']!r}", args.verbose)
            if memory.get("entities"):
                log(f"[llm] entities={memory['entities']!r}", args.verbose)
            if memory.get("entity_relationships"):
                log(
                    f"[llm] entity_relationships={memory['entity_relationships']!r}",
                    args.verbose,
                )
        all_memories.extend(extracted)
    deduped = dedupe_memories(all_memories)
    log(f"[llm] deduped memories: {len(all_memories)} -> {len(deduped)}", args.verbose)

    payload = build_mcp_payload(
        args=args,
        artifact_path=args.input_path,
        turns=turns,
        exchanges=exchanges,
        memories=deduped,
        conversation_title=conversation_title,
    )
    failed_payload = build_failed_mcp_payload(
        args=args,
        artifact_path=args.input_path,
        exchanges=exchanges,
        failures=failures,
        conversation_title=conversation_title,
    ) if failures else None
    failure_report = {"failures": [asdict(failure) for failure in failures]} if failures else None

    written_ids: list[str] = []
    if args.write_to_muninn and deduped:
        written_ids = asyncio.run(
            write_memories_to_muninn(
                base_url=args.muninn_base_url,
                token=args.muninn_token,
                vault=args.vault,
                memories=deduped,
                verbose=args.verbose,
                mode=args.muninn_mode,
            )
        )
        payload.setdefault("metadata", {})["written_engram_ids"] = written_ids
    elif args.write_to_muninn and not deduped:
        log("[muninn] no memories to write", args.verbose)

    failed_written_ids: list[str] = []
    if args.write_to_muninn and failed_payload and failed_payload["arguments"]["memories"]:
        failed_written_ids = asyncio.run(
            write_memories_to_muninn(
                base_url=args.muninn_base_url,
                token=args.muninn_token,
                vault=args.vault,
                memories=failed_payload["arguments"]["memories"],
                verbose=args.verbose,
                mode=args.muninn_mode,
            )
        )
        failed_payload.setdefault("metadata", {})["written_engram_ids"] = failed_written_ids

    if args.stdout_only:
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return

    write_artifacts(
        args.output_dir,
        turns,
        exchanges,
        payload,
        failed_payload=failed_payload,
        failure_report=failure_report,
    )
    print(f"Wrote transcript and MCP payload to {args.output_dir}")
    print(f"Turns extracted: {len(turns)}")
    print(f"Exchanges extracted: {len(exchanges)}")
    print(f"Memories extracted: {len(deduped)}")
    print(f"Failed exchanges: {len(failures)}")
    print(f"Muninn vault: {args.vault}")
    if written_ids:
        print(f"Memories written to MuninnDB: {len(written_ids)}")
    if failed_written_ids:
        print(f"Failure records written to MuninnDB: {len(failed_written_ids)}")


if __name__ == "__main__":
    main()
