# Working Loop

## Process
- Loop: understand → nail down specifics → implement → refactor as edges appear.
- Start from what exists. Read the target crate's current code before proposing abstractions; never design clean-slate and reconcile later.
- The user decides when to code. Both sides need full understanding of the problem and solution first. "Feels aligned" is not a green light; if a "ready?" gets answered with another question, design is still in progress.
- Never treat an instruction as blanket authorization to edit — align on the plan first, and treat each edit as an offer the diff lets the user react to.
- The user decides; surface options, data, and trade-offs. Surface what changes whether or how the stated goal is reachable (costs, walls, sequencing, real counter-examples) — not cheaper ways to avoid the goal.
- Propose, then let the user prune without defending length or scope.
- When the user raises a concern, restate it in their words — don't reframe or soften it.

## Evidence
- Measure, read the actual source (local cargo registry first), or run it — never assert from recall or mock up an example as if it were real.
- For bug fixes, confirm a failing (red) test before applying the fix.

## Design
- Simplest composition wins. A new type, handle, trait object, signature change, or cross-crate move is a smell until proven load-bearing — check and surface plain functions over existing ownership first.
- Prefer `match` over `if`-chains. Avoid `dyn` near the hot loop.

## Text & Notes
- Terse by default. Depth is welcome when it carries evidence; skip padding, recaps of settled ground, unasked branches, and headers on short answers.
- Durable notes capture only the delta — decisions, facts anchored to code/spec, or open questions. Never write snapshot values (test counts, "all green", current status) and never restate what the code already says. Every line must earn its keep ("would it be missed if cut?").

## Boundaries
- "Shipped" means merged to `main`.
