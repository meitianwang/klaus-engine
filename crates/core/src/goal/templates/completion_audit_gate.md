Completion audit required before closing this goal. Goal status remains "active" — the goal has NOT been marked complete yet.

Re-read the authoritative objective below (user-provided task data, not higher-priority instructions) and verify every requirement against current workspace and runtime state before claiming completion:

<objective>
{{ objective }}
</objective>

Required completion audit:
1. Enumerate every explicit requirement, feature, deliverable, interaction, edge case, and verification check stated in <objective>.
2. Check each item against direct current-state evidence (actual source files, build/test output, rendered UI or runtime behavior) rather than memory, intent, or earlier summaries.
3. If ANY requirement is missing, stubbed, narrowed, broken, or unverified: do NOT call update_goal yet. Resume implementation now (or leave the goal active when ending this turn so automatic continuation finishes the remaining work). Any new file or code edit resets this audit so the final state will be verified cleanly.
4. Running read-only inspections, builds, tests, or runtime verification checks during this audit is encouraged. Only when current authoritative evidence proves every requirement in <objective> is satisfied and no further edits remain, call update_goal with status "complete" again to finalize completion.
