# FD-004: Canonical Codebase Memory for Agent Orientation and Task Ordering

**Status:** Open
**Priority:** High
**Effort:** High (> 4 hours)
**Impact:** Enables agents to use canonical, consolidated memory of a large codebase for faster orientation, better task sequencing, and reduced repeated source re-reading while still preserving source-backed precision.

## Problem

Large codebases repeatedly force agents to spend time reopening files, rediscovering structure, and rebuilding task context from scratch. This wastes context budget and leads to weaker task ordering, duplicated analysis, and fragile execution plans.

There is significant locked value in precomputed architectural memory:

- stable codebase entities such as services, modules, scripts, schemas, adapters, and pipelines
- canonical relationships such as depends-on, implements, writes-to, owns, validates, or supersedes
- architectural decisions and constraints
- source-backed summaries that compress large areas of the repo without losing traceability

Without this layer, the agent is forced into repeated rediscovery. With it, the agent can recover a task-relevant structural map before re-opening the source for precision work.

## Solution

Define the MVP around canonical codebase memory as the first practical application of the broader memory architecture.

The MVP should:

1. Ingest codebase context into a canonical memory layer.
   - Capture durable entities such as modules, services, pipelines, schemas, and feature artifacts.
   - Preserve source references back to real files, docs, or commits.

2. Store stable relationships between those entities.
   - Examples: `depends_on`, `implements`, `owns`, `writes_to`, `reads_from`, `validates`, `supersedes`.
   - Prefer canonical identity resolution so equivalent entities are not fragmented.

3. Preserve decisions, constraints, and architectural rationale as durable memory.
   - Support future recall of why a change exists, not only where code lives.

4. Support retrieval before action.
   - Before executing a task, the agent recalls relevant architectural context and dependency relationships.
   - This reduces redundant file reading and improves task ordering.

5. Keep raw source as reference.
   - The memory layer should accelerate orientation, not replace reading the source when precision is required.
   - Long-term memory must point back to authoritative files and artifacts.

6. Support re-opening and refinement.
   - As the codebase evolves, the agent can revise or reconsolidate earlier architectural memory rather than treating the first summary as final.

This feature should be treated as the core MVP because it has immediate value, clear evaluation criteria, and naturally generates the traces needed for more advanced memory dynamics later.

## Files to Create/Modify

| File | Action | Purpose |
|------|--------|---------|
| `docs/features/FD-004_CANONICAL_CODEBASE_MEMORY_FOR_AGENT_ORIENTATION_AND_TASK_ORDERING.md` | CREATE | Track the MVP design for codebase-oriented memory |
| `libs/` | MODIFY | Add codebase entity extraction, relationship modeling, and canonical memory helpers |
| `scripts/` | MODIFY | Add or extend ingestion paths for codebase-oriented memory generation |
| `README.md` | MODIFY | Document the MVP use case and how agents should use memory before acting |
| `docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md` | MODIFY | Cross-reference this MVP as the first concrete application of the memory system |
| `docs/features/FD-003_BIOLOGY_INFORMED_MEMORY_DYNAMICS_AND_CONSOLIDATION_PRESSURE.md` | MODIFY | Tie later adaptive memory dynamics back to this concrete MVP target |

## Verification

1. Demonstrate that the agent can recover codebase structure from memory before re-reading files.
2. Show improved task ordering for a non-trivial codebase change using recalled dependencies or constraints.
3. Verify that canonical entities remain stable across repeated codebase ingestion passes.
4. Confirm that memories link back to source files or authoritative reference artifacts.
5. Compare the behavior of a memory-assisted task flow against a naive rediscovery flow.
6. Show at least one example where stored architectural rationale prevents a redundant or incorrect implementation path.
7. Confirm that the memory layer accelerates orientation without replacing source validation for precise edits.

## Related

- [docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md)
- [docs/features/FD-003_BIOLOGY_INFORMED_MEMORY_DYNAMICS_AND_CONSOLIDATION_PRESSURE.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-003_BIOLOGY_INFORMED_MEMORY_DYNAMICS_AND_CONSOLIDATION_PRESSURE.md)
- [docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md)
