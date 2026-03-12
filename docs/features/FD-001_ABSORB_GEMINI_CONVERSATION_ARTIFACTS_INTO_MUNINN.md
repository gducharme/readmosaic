# FD-001: Absorb Gemini Conversation Artifacts into Muninn

**Status:** Open
**Priority:** High
**Effort:** Medium (1-4 hours)
**Impact:** Enables importing Gemini conversation exports into Muninn using the repository's local-LLM workflow patterns.

## Problem

Gemini conversation artifacts contain mixed structures such as run metadata, citations, system blocks, chunked prompts, model thoughts, and segmented parts. The requested import path should focus on the actual text conversation, preserve the turn-by-turn user/model flow, ignore non-text payloads, allow the operator to choose the destination Muninn vault, and hand the cleaned transcript to a local LLM for extraction before storing results in Muninn.

Without a dedicated script, importing these artifacts is manual and error-prone:

- non-text structures can pollute the prompt sent to the local model
- hidden or thought-only content may need explicit handling
- the repo already has local LLM usage patterns in `scripts/` and `libs/` that should be reused rather than reimplemented ad hoc

## Solution

Add a script-oriented ingestion feature that:

1. Reads a Gemini artifact JSON file from disk.
2. Extracts only textual conversation turns using the basic field navigation demonstrated by the sample artifact:
   - user turns from `chunkedPrompt.chunks[*]` where `role == "user"` and `text` is present
   - model turns from `chunkedPrompt.chunks[*]` where `role == "model"` and `text` is present
   - segmented model responses from `chunkedPrompt.chunks[*].parts[*]` where `text` is present
3. Ignores non-text content and metadata that should not be forwarded to the local model.
4. Normalizes the transcript into ordered turns with role labels (`user`, `model`), with a clear policy for whether thought content is excluded, retained separately, or made configurable.
5. Accepts a vault selector argument for Muninn writes, defaulting to `default` when omitted.
6. Uses the repository's existing local-LLM patterns from `scripts/` and `libs/local_llm.py` to process the conversation turn by turn and produce a structured extraction suitable for Muninn ingestion.
7. Emits an output artifact that can either be ingested directly into Muninn or used as an intermediate reviewed payload, depending on what the existing Muninn integration path supports in this repository.
8. Retries transient local-LLM failures per exchange and records failed exchanges as reviewable artifacts instead of aborting the full import.

Implementation should favor the established script style in this repo instead of introducing a new framework.

Basic parsing rules from the sample format:

- Prefer `chunkedPrompt.chunks` as the conversation source of truth for ordered turns.
- Treat each chunk's `role` as the speaker label.
- Use `chunk.text` when present as the primary content for that turn.
- If `chunk.text` is absent or incomplete for a model turn, fall back to concatenating `chunk.parts[*].text` values in order.
- Ignore entries that do not expose textual content.
- Treat top-level metadata such as `runSettings`, `citations`, `systemInstruction`, token counts, signatures, and non-text tool payloads as non-conversational unless a later implementation decision explicitly opts in.
- Handle `isThought` or `parts[*].thought == true` with an explicit default policy, ideally excluding them from normal memory ingestion unless the operator requests inclusion.

## Files to Create/Modify

| File | Action | Purpose |
|------|--------|---------|
| `scripts/gemini_artifact_to_muninn.py` | CREATE | Main script to parse Gemini artifact JSON, filter text-only content, drive local-LLM extraction, and target a selected Muninn vault |
| `libs/local_llm.py` | MODIFY | Reuse or extend local LLM invocation helpers if the new script needs structured extraction support |
| `README.md` | MODIFY | Document how to run the import script and expected input/output |
| `docs/features/FD-001_ABSORB_GEMINI_CONVERSATION_ARTIFACTS_INTO_MUNINN.md` | CREATE | Track design and implementation decisions for this feature |

## Verification

1. Add or use a sample Gemini artifact JSON fixture containing user turns, model turns, `parts`, and non-text fields.
2. Run the script against the fixture and confirm only text content is included in the normalized transcript.
3. Verify user text is read from `chunkedPrompt.chunks[*].text` for `role == "user"`.
4. Verify model text is read from `chunkedPrompt.chunks[*].text`, or from ordered `parts[*].text` fallback when needed.
5. Verify turn ordering matches the original artifact sequence.
6. Confirm the local model receives turn-by-turn input in the expected format.
7. Verify that omitting the vault argument writes to the `default` vault.
8. Verify that supplying a vault argument routes the imported memory to the selected vault.
9. Validate the produced extraction payload is consumable by the intended Muninn ingestion path.
10. Check that malformed or partially populated artifacts fail with actionable errors instead of silent truncation.
11. Verify transient local-model timeouts retry and later succeed when the endpoint recovers.
12. Verify exhausted retries emit `failed_exchanges.json` and `failed_muninn_payload.json` for later Muninn upload and review.

## Implementation Notes

- Local LLM request failures now distinguish transient transport failures from terminal response-shape errors.
- Exchange extraction is isolated so one timeout does not discard already-extracted memories from earlier exchanges.
- Failed exchanges are materialized as `issue` memories with the original transcript embedded, which makes later canonicalization and triage review possible inside Muninn.

## Related

- [libs/local_llm.py](/Users/geoffreyducharme/code/readmosaic/libs/local_llm.py)
- [scripts](/Users/geoffreyducharme/code/readmosaic/scripts)
