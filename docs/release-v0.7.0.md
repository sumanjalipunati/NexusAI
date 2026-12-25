# NexusAI v0.7.0 release candidate

Prepared locally on 24 December 2026. The current tagged release remains
v0.6.0. WP7 is a candidate for review. Release tagging and production
rollout are separate steps.

## What changes

- WP7.1–6 introduce isolated dbt setup, permissions, source contracts,
  staged data, reusable business calculations and a dimensional model.
- WP7.7 adds six internal operational marts. Use distinct observation
  counts for failure rates. Category counts can overlap.
- WP7.8 publishes verified batch and simulation Gold summaries together.
  A replay compares the full content before returning an existing edition.
  Source versions and all output versions remain available to readers.
- WP7.9 tests the model graph and reconciles published metrics independently.
- WP7.10 adds a five-page Power BI project pinned to synthetic edition 1.
- WP7.11 runs the local publication through a manual Airflow DAG.
- WP7.12 includes repeatable checks, dependency notes and test evidence.

## Upgrade and recovery

Follow the [environment guide](wp7-dependencies.md) and
[run sequence](wp7-handbook.md). Preserve WP6 history, the original
environment and local credentials. Apply PostgreSQL scripts 11–13 through
the setup runner. Check both reader permissions and source identities before
the first publication. The existing operational services need no change.

On failure, retain the previous report pin and investigate the failed stage.
Rerun the same verified inputs after correcting the problem. Never delete
editions, edit Gold history or backdate a source to force a replacement.
For a presentation rollback reopen the reviewed prior report project pinned
to its original edition. Reverting code alone leaves database grants and
schemas in place. There is no automated destructive downgrade.

## Sign-off

See the [verification record](verification/wp7-final.md). Local Desktop refresh,
displayed DAX results and selected interactions passed on 25 December 2026.
The saved TMDL and data checks passed. Two Desktop JSON schema versions
were unavailable for external validation after saving.
Obtain separate release
approval before creating a Git release. Production scheduling, independent
secret delivery and cluster-wide restrictions require deployment work.
