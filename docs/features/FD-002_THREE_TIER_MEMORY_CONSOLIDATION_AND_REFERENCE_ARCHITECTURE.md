# FD-002: Three-Tier Memory Consolidation and Reference Architecture

**Status:** Open
**Priority:** High
**Effort:** High (> 4 hours)
**Impact:** Establishes a durable memory architecture that separates raw reference, active interpretation, and consolidated long-term memory so future agents can retrieve, reinterpret, and reabsorb prior material instead of depending on one-pass extraction.

## Problem

The current importer can extract memories, entities, and relationships from a conversation artifact, but one-pass extraction is not sufficient for a robust memory system.

There are several structural issues:

- some outputs are useful as raw reference but not yet good long-term memories
- some extracted memories are valid at one abstraction layer but are too meta or too weak for durable recall
- future models may need to revisit original artifacts and reinterpret them with better schemas or stronger context
- Markdown/Obsidian note workflows need source-of-truth references plus semi-curated linking support, not just atomic graph memory
- retrieval quality depends on memory consolidation, salience, and canonical identity rather than simple storage

Without a layered model, the system risks overcompressing raw material into imperfect memories and losing the ability to recontextualize later.

## Solution

Design a three-tier memory architecture:

1. **Raw reference layer**
   - Store canonical source artifacts and normalized transcripts as pure reference.
   - Preserve source IDs, provenance, and reversible access to original material.
   - Treat this layer as reprocessable ground truth rather than as already-consolidated memory.

2. **Active / short-term interpretation layer**
   - Hold recent exchanges, current retrieval context, and candidate memories.
   - Let an active model reason about what is durable, what is temporary, what is meta-structure, and what should be promoted or discarded.
   - Support reclassification and contextual reinterpretation before durable storage.

3. **Consolidated long-term memory layer**
   - Store durable facts, decisions, procedures, preferences, goals, issues, entities, and relationships.
   - Prefer canonical entity names and repeated overlap across related memories.
   - Support future retrieval, reinforcement, fading, linking, and note-enrichment workflows.

Key architectural behaviors:

- store raw canonical data even when it is not promoted into long-term memory
- allow later retrieval to reopen raw reference, recontextualize, and reabsorb material
- treat consolidation as an explicit processing stage rather than assuming ingestion is final
- distinguish memory, archive/reference, and note/markdown outputs as separate products
- support semi-curated Markdown or Obsidian linking by using Muninn recall/entity relationships to suggest note links over time

## Files to Create/Modify

| File | Action | Purpose |
|------|--------|---------|
| `docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md` | CREATE | Track design and implementation decisions for the layered memory architecture |
| `scripts/gemini_artifact_to_muninn.py` | MODIFY | Introduce separation between raw reference output, candidate memory extraction, and consolidated write stages |
| `libs/entity_canonicalization.py` | MODIFY | Extend canonicalization support for long-term consolidation and reference-aware reprocessing |
| `libs/` | MODIFY | Add reusable memory-consolidation and reference-linking helpers |
| `README.md` | MODIFY | Document the three-tier architecture and how Markdown/reference outputs relate to Muninn memory |

## Verification

1. Confirm imports produce both raw reference artifacts and consolidated memory candidates.
2. Verify that some material can remain reference-only without being promoted into long-term memory.
3. Verify that long-term memories retain stable source/provenance links back to raw reference artifacts.
4. Confirm that a follow-up pass can re-open raw reference and create improved or newly relevant memories later.
5. Validate that canonical entity resolution still works across consolidation boundaries.
6. Test a semi-curation workflow where Muninn recall suggests related Markdown/Obsidian note links from shared entities or memory neighborhoods.
7. Check that retrieval from the long-term layer remains useful while the raw reference layer stays available for deeper recontextualization.

## Related

- [docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md)
- [scripts/gemini_artifact_to_muninn.py](/Users/geoffreyducharme/code/readmosaic/scripts/gemini_artifact_to_muninn.py)
- [libs/entity_canonicalization.py](/Users/geoffreyducharme/code/readmosaic/libs/entity_canonicalization.py)
