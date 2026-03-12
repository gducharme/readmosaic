from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from scripts.recover_gemini_muninn_outputs import (
    discover_payload_bundles,
    slice_memories,
)


def _payload(vault: str, concepts: list[str]) -> dict[str, object]:
    return {
        "tool": "mcp__muninn__muninn_remember_batch",
        "arguments": {
            "vault": vault,
            "memories": [
                {
                    "concept": concept,
                    "content": f"content for {concept}",
                    "type": "fact",
                    "summary": f"summary for {concept}",
                    "tags": ["test"],
                }
                for concept in concepts
            ],
        },
        "metadata": {"written_engram_ids": ["id-1"]},
    }


class RecoverGeminiMuninnOutputsTests(unittest.TestCase):
    def test_discover_payload_bundles_reads_default_primary_payload(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "muninn_payload.json").write_text(
                json.dumps(_payload("default", ["one", "two"])),
                encoding="utf-8",
            )

            bundles = discover_payload_bundles(root, include_failed=False)

            self.assertEqual(len(bundles), 1)
            self.assertEqual(bundles[0].label, "primary")
            self.assertEqual(bundles[0].vault, "default")
            self.assertEqual([memory["concept"] for memory in bundles[0].memories], ["one", "two"])

    def test_discover_payload_bundles_optionally_includes_failed_payload(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "muninn_payload.json").write_text(
                json.dumps(_payload("default", ["one"])),
                encoding="utf-8",
            )
            (root / "failed_muninn_payload.json").write_text(
                json.dumps(_payload("default", ["failure-one", "failure-two"])),
                encoding="utf-8",
            )

            bundles = discover_payload_bundles(root, include_failed=True)

            self.assertEqual([bundle.label for bundle in bundles], ["primary", "failed"])
            self.assertEqual(
                [memory["concept"] for memory in bundles[1].memories],
                ["failure-one", "failure-two"],
            )

    def test_slice_memories_applies_start_index_and_limit(self) -> None:
        memories = [
            {"concept": "one"},
            {"concept": "two"},
            {"concept": "three"},
            {"concept": "four"},
        ]

        selected = slice_memories(memories, start_index=2, limit=2)

        self.assertEqual([memory["concept"] for memory in selected], ["two", "three"])


if __name__ == "__main__":
    unittest.main()
