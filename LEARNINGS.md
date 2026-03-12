# Learnings

## Session RCA

### Root cause

The root cause was simple:

I did not verify delivery against the actual contract in a red/green way before calling work done.

The contract here was primarily a UI behavior contract:

- how the welcome page should select content
- how the language transitions should behave
- what the user should actually see on first paint
- what should happen after the Preface in the selected language

I repeatedly treated the following as sufficient:

- code compiles
- routes work
- server-side checks pass
- the implementation seems logically correct

That was not enough.

For this kind of task, the only meaningful green state is:

- the delivered UI matches the stated contract

That did not happen consistently in this session. In practice, the red/green loop was being done by the user, not by me.

### Immediate lesson

For UI work:

- red = define the user-visible contract precisely
- green = verify the rendered behavior against that contract
- only then say it is done

If I have not checked the real behavior at the UI level, I have not actually turned it green.

### Important correction

Even after adding integration coverage for server behavior, I still did **not** create a true red/green verification loop for the welcome-page UI behavior itself.

What was covered:

- public Preface access
- Chapter 1 `SIGNAL` gate
- static asset availability

What was **not** actually covered in a proper red/green way:

- initial hero render behavior
- language transition sequencing
- timing behavior
- first-paint correctness
- visual correctness of the welcome-page animation

So the main procedural failure remained unresolved until the user manually checked the UI and pushed back.

## Why this became harder than it should have been

This was not hard because the feature itself was inherently difficult. It became hard because I kept changing implementation details without grounding each step in a verified contract.

That caused several secondary problems:

- initial render and transition logic diverged
- animation code became harder to reason about than the requirement itself
- data issues looked like logic issues
- “seems right” replaced “is proven right”

## Secondary root causes

### 1. The contract was not held as the source of truth

Examples from the session:

- `English first, then random`
- `random full stop`
- `one random hero scroll and one random language`
- `restore transitions between languages`

Each of these defines a different state machine.

Instead of stopping and rewriting around the exact sentence currently in force, I patched the existing implementation repeatedly.

### 2. Initial render and subsequent updates used different logic

That created repeated bugs where:

- the transition code looked right
- but the first frame was still wrong

For UI state, first paint and subsequent updates should usually come from the same behavioral model.

### 3. I overengineered before stabilizing the baseline

Examples:

- custom route for hero scroll content before static JSON
- overly specific language-order logic
- per-character dissolve before the line-level effect was fully stable

That increased failure surfaces before the base contract was proven.

### 4. Data problems and behavior problems were debugged together

Examples:

- random language selection looked broken, but the data only had three translated languages
- translated gate text looked broken, but the i18n keys were missing

The lesson is to verify the available data set before debugging selection logic.

## Specific mistakes

1. I called UI behavior “done” based on implementation reasoning instead of user-visible verification.

2. I should have treated the welcome page as a browser-verified task, not just a code-editing task.

3. I should have used a single behavioral model for:

- initial hero frame
- subsequent language changes
- transition swaps

4. I should have simplified sooner when the contract shifted, instead of patching an already-moving state machine.

5. I should not have attempted more animation complexity without a stable and verified baseline.

## What actually worked

- The server-side `SIGNAL` gate was implemented and tested cleanly.
- Public Preface access was locked in reasonably well.
- Moving hero copy into a dedicated data file was the right direction.
- Native-script language labels on the landing page improved the selector materially.

## Rules going forward

1. For UI tasks, do not call the work done until the delivered UI has been checked against the contract.

2. For UI tasks, distinguish clearly between:

- implementation complete
- behavior verified

Only the second one counts as done.

3. If the requirement is visual or interactional, direct UI verification outranks reasoning about the code.

4. Keep one source of truth for first paint and subsequent updates.

5. Verify the data set before debugging randomization or selection logic.

6. Do not add polish layers until the baseline contract is already green.

## Concrete follow-ups

1. Add a browser-level verification path for welcome-page behavior when working on UI motion or sequencing.

2. For future UI changes, write the contract first in a few bullets before editing code.

3. Where possible, isolate pure selection logic into testable functions, but do not mistake that for full UI verification.

4. If the user reports “it still does X,” treat that as the red state until proven otherwise in the UI.
