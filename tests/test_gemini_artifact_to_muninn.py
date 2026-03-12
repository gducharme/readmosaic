from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from libs.entity_canonicalization import EntityCanonicalizer, KnownEntity
from scripts.gemini_artifact_to_muninn import (
    build_exchanges,
    extract_memories_from_exchange,
    extract_turns,
    normalize_memory,
    write_artifacts,
)
from libs.local_llm import LocalLLMRequestError


class GeminiArtifactToMuninnTests(unittest.TestCase):
    def test_extract_turns_ignores_thoughts_and_uses_text(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "User prompt"},
                    {"role": "model", "text": "Internal thought", "isThought": True},
                    {"role": "model", "text": "Visible answer"},
                ]
            }
        }

        turns = extract_turns(payload, include_thoughts=False)

        self.assertEqual([turn.role for turn in turns], ["user", "model"])
        self.assertEqual([turn.text for turn in turns], ["User prompt", "Visible answer"])

    def test_extract_turns_falls_back_to_parts_text(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "Question"},
                    {
                        "role": "model",
                        "parts": [
                            {"text": "Part one"},
                            {"thought": True, "text": "Should skip"},
                            {"text": "Part two"},
                        ],
                    },
                ]
            }
        }

        turns = extract_turns(payload, include_thoughts=False)

        self.assertEqual(turns[1].text, "Part one\nPart two")

    def test_build_exchanges_groups_model_turns_under_latest_user(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "Q1"},
                    {"role": "model", "text": "A1"},
                    {"role": "model", "text": "A1b"},
                    {"role": "user", "text": "Q2"},
                    {"role": "model", "text": "A2"},
                ]
            }
        }

        turns = extract_turns(payload, include_thoughts=False)
        exchanges = build_exchanges(turns)

        self.assertEqual(len(exchanges), 2)
        self.assertEqual(exchanges[0].user_turn.text, "Q1")
        self.assertEqual([turn.text for turn in exchanges[0].model_turns], ["A1", "A1b"])
        self.assertEqual(exchanges[1].user_turn.text, "Q2")
        self.assertEqual([turn.text for turn in exchanges[1].model_turns], ["A2"])

    def test_normalize_memory_canonicalizes_entities(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "Q1"},
                    {"role": "model", "text": "A1"},
                ]
            }
        }
        exchange = build_exchanges(extract_turns(payload))[0]
        canonicalizer = EntityCanonicalizer(
            known_entities=[
                KnownEntity(name="Omega Mart", entity_type="location"),
                KnownEntity(name="Dramcorp", entity_type="organization"),
            ]
        )

        memory = normalize_memory(
            {
                "concept": "disclosure policy",
                "type": "constraint",
                "summary": "A policy exists.",
                "content": "OmegaMart limits disclosures through Dramcorp.",
                "tags": ["policy"],
                "entities": [
                    {"name": "Omega_Mart", "type": "location"},
                    {"name": "Dramcorp", "type": "organization"},
                ],
                "entity_relationships": [
                    {
                        "from_entity": "OmegaMart",
                        "to_entity": "Dramcorp",
                        "rel_type": "partners_with",
                    }
                ],
            },
            exchange,
            canonicalizer,
        )

        self.assertEqual(
            memory["entities"],
            [
                {"name": "Omega Mart", "type": "location"},
                {"name": "Dramcorp", "type": "organization"},
            ],
        )
        self.assertEqual(
            memory["entity_relationships"],
            [
                {
                    "from_entity": "Omega Mart",
                    "to_entity": "Dramcorp",
                    "rel_type": "partners_with",
                }
            ],
        )

    def test_extract_memories_from_exchange_retries_timeout_then_succeeds(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "Q1"},
                    {"role": "model", "text": "A1"},
                ]
            }
        }
        exchange = build_exchanges(extract_turns(payload))[0]
        args = SimpleNamespace(
            dry_run=False,
            base_url="http://localhost:1234/v1/chat/completions",
            model="demo",
            timeout=3,
            temperature=0.0,
            extraction_retries=2,
            verbose=False,
        )
        canonicalizer = EntityCanonicalizer()
        response = json.dumps(
            {
                "memories": [
                    {
                        "concept": "policy",
                        "type": "fact",
                        "summary": "A policy exists.",
                        "content": "The exchange established a policy.",
                        "tags": ["policy"],
                    }
                ]
            }
        )

        with patch(
            "scripts.gemini_artifact_to_muninn.request_chat_completion_content",
            side_effect=[
                LocalLLMRequestError(
                    "timeout",
                    endpoint="http://localhost:1234/v1/chat/completions",
                    retriable=True,
                ),
                response,
            ],
        ) as mocked_request:
            extracted = extract_memories_from_exchange(
                exchange,
                args,
                "Conversation",
                canonicalizer,
            )

        self.assertEqual(mocked_request.call_count, 2)
        self.assertEqual(len(extracted), 1)
        self.assertEqual(extracted[0]["concept"], "policy")

    def test_extract_memories_from_exchange_raises_after_retry_budget(self) -> None:
        payload = {
            "chunkedPrompt": {
                "chunks": [
                    {"role": "user", "text": "Q1"},
                    {"role": "model", "text": "A1"},
                ]
            }
        }
        exchange = build_exchanges(extract_turns(payload))[0]
        args = SimpleNamespace(
            dry_run=False,
            base_url="http://localhost:1234/v1/chat/completions",
            model="demo",
            timeout=3,
            temperature=0.0,
            extraction_retries=1,
            verbose=False,
        )

        with patch(
            "scripts.gemini_artifact_to_muninn.request_chat_completion_content",
            side_effect=LocalLLMRequestError(
                "timeout",
                endpoint="http://localhost:1234/v1/chat/completions",
                retriable=True,
            ),
        ):
            with self.assertRaises(LocalLLMRequestError):
                extract_memories_from_exchange(
                    exchange,
                    args,
                    "Conversation",
                    EntityCanonicalizer(),
                )

    def test_write_artifacts_persists_failed_exchange_payload(self) -> None:
        turns = [
            SimpleNamespace(
                index=1,
                role="user",
                text="Question",
                source_path="chunkedPrompt.chunks[0]",
                is_thought=False,
            )
        ]
        exchanges = [
            SimpleNamespace(
                index=1,
                user_turn=turns[0],
                model_turns=[],
                transcript_block=lambda: "[USER #1]\nQuestion",
            )
        ]
        payload = {"tool": "mcp__muninn__muninn_remember_batch", "arguments": {"memories": []}}
        failed_payload = {
            "tool": "mcp__muninn__muninn_remember_batch",
            "arguments": {
                "memories": [
                    {
                        "concept": "gemini_import_failure_exchange_1",
                        "type": "issue",
                        "content": "timeout",
                    }
                ]
            },
        }
        failure_report = {
            "failures": [
                {
                    "exchange_index": 1,
                    "error": "timeout",
                    "transcript": "[USER #1]\nQuestion",
                }
            ]
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            output_dir = Path(tmpdir)
            write_artifacts(
                output_dir,
                turns,
                exchanges,
                payload,
                failed_payload=failed_payload,
                failure_report=failure_report,
            )

            self.assertTrue((output_dir / "failed_exchanges.json").exists())
            self.assertTrue((output_dir / "failed_muninn_payload.json").exists())
            stored_report = json.loads((output_dir / "failed_exchanges.json").read_text(encoding="utf-8"))
            self.assertEqual(stored_report["failures"][0]["exchange_index"], 1)


if __name__ == "__main__":
    unittest.main()
