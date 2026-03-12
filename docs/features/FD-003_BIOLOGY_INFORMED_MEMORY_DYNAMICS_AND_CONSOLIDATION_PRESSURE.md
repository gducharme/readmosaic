# FD-003: Biology-Informed Memory Dynamics and Consolidation Pressure

**Status:** Open
**Priority:** High
**Effort:** High (> 4 hours)
**Impact:** Extends the memory architecture beyond storage into replay, salience, interference, gist-vs-precision handling, and reconsolidation so the system behaves more like an adaptive memory field than a static archive.

## Problem

The current memory direction separates raw reference, active interpretation, and consolidated long-term memory, but that still under-specifies several behaviors that biological memory systems appear to rely on.

Compared with contemporary cognitive science and neurobiology, the architecture is still missing important mechanisms:

- salience gating for deciding what should be consolidated
- replay/offline reactivation rather than one-pass consolidation only
- interference and competition between overlapping memories
- distinction between gist-like semantic consolidation and precision-preserving episodic reference
- context- and state-dependent retrieval effects
- reconsolidation where recalled memories are updated rather than simply read
- active forgetting, suppression, pruning, or demotion instead of only passive fading
- prospective/simulation use of memory in planning, not just retrospective recall

Without these dynamics, the system risks becoming archival rather than adaptive and may fail to produce biologically inspired advantages such as robust continuity, selective reinforcement, and productive reinterpretation.

## Solution

Design a biology-informed memory dynamics layer that sits between active interpretation and long-term memory.

Core additions:

1. **Salience gate**
   - Score candidate memories using factors such as novelty, repetition, task relevance, explicit user importance, contradiction potential, and future utility.
   - Use this score to decide whether to promote, defer, archive as reference-only, or discard.

2. **Replay / reactivation queue**
   - Maintain a queue of recently important or ambiguously consolidated memories for offline reprocessing.
   - Allow repeated re-evaluation of candidate memories and existing long-term memories during future sessions or scheduled passes.

3. **Gist vs precision split**
   - Store semantic gist as consolidated memory.
   - Preserve precise source-backed episodic pointers in the reference layer for later re-opening and re-absorption.
   - Avoid collapsing all original structure into a single summary object.

4. **Interference and conflict handling**
   - Detect duplicate, overlapping, contradictory, or deforming memories.
   - Merge, suppress, downrank, or mark conflicts explicitly rather than allowing all traces to accumulate equally.

5. **Reconsolidation-aware retrieval**
   - Treat retrieval as an opportunity to revise and improve memory, not only to fetch it.
   - Let active interpretation reopen and refine previously stored long-term memories when later context provides better abstraction.

6. **Active forgetting / demotion modes**
   - Differentiate between:
     - lower accessibility
     - archive-only demotion
     - schema merge
     - contradiction quarantine
     - explicit removal from active memory neighborhoods

7. **Context-bearing memory**
   - Capture relevant task, retrieval, or state context as first-class metadata so later recall can be conditioned by why and when a memory mattered.

The result should be a memory system with metabolism:

- encode
- select
- replay
- consolidate
- compete
- reinterpret
- recall
- reconsolidate

## Files to Create/Modify

| File | Action | Purpose |
|------|--------|---------|
| `docs/features/FD-003_BIOLOGY_INFORMED_MEMORY_DYNAMICS_AND_CONSOLIDATION_PRESSURE.md` | CREATE | Track design for adaptive, biologically informed memory dynamics |
| `libs/` | MODIFY | Add salience scoring, replay queue, consolidation, and demotion helpers |
| `scripts/gemini_artifact_to_muninn.py` | MODIFY | Route candidate memories through salience/consolidation pressure instead of writing all extracted memories equally |
| `README.md` | MODIFY | Document the adaptive memory model and its intended behavior |
| `docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md` | MODIFY | Cross-reference dynamics work with the layered architecture |

## Verification

1. Demonstrate that not all extracted memories are promoted equally; salience changes the outcome.
2. Confirm that replay can revisit previously stored candidate/reference material and produce improved consolidated memories later.
3. Verify that gist-level memories retain links to precise raw reference.
4. Show at least one example of interference handling such as deduplication, merge, demotion, or contradiction marking.
5. Validate that retrieval can trigger memory refinement or reconsolidation rather than only static recall.
6. Compare behavior between a naive archive-like memory flow and the biology-informed adaptive flow.
7. Confirm that memory neighborhoods strengthen around repeated relevant recall rather than only through raw accumulation.

## Related

- [docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-002_THREE_TIER_MEMORY_CONSOLIDATION_AND_REFERENCE_ARCHITECTURE.md)
- [docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md](/Users/geoffreyducharme/code/readmosaic/docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md)
