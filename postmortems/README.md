# Post-mortems

One blameless post-mortem per incident drill, written within a day of it,
named `YYYY-MM-DD-short-name.md`. Blameless means the write-up is about the
system and the process (what made the failure possible, what made it hard
to see), not about who did what.

Copy this outline:

```markdown
# Post-mortem: <what happened, in a few words>

- **Date of incident:**
- **Written:**
- **Status:** Resolved | Follow-ups open

## Summary
Two or three sentences: what failed, what Nana's numbers were exposed to,
how it ended.

## Timeline (UTC)
| Time | What happened | Source (run log, snapshot, command) |
|---|---|---|

## Impact on Nana's numbers
What a reader of the curated tables or the promotion table would have seen,
and for how long. Quote the table's own history (snapshots, row counts).

## How it was detected
Which check, alarm, log line or person noticed, and how long after the event.

## What the runbook got right
## What the runbook got wrong or missed

## Contributing factors
Conditions that made this possible or worse. Not people.

## Follow-up actions
| Action | Done in | Status |
|---|---|---|
Each action names the commit, file or runbook section that carries it out.
```

Before the drills, the kill scenario was rehearsed on a real run:
[`evidence/drills/2026-12-14_kill_rehearsal.md`](../evidence/drills/2026-12-14_kill_rehearsal.md).
