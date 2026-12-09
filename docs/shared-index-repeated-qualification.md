# Repeated sustained-load qualification

Use a clean Linux checkout with at least two CPUs. From backend run:

    python benchmarks/qualify_shared_index_repeated.py --output /tmp/shared-repeat-evidence --repeats 3

The output path must be new and outside the repository. This invokes the existing strict 60k and 120k segmented scenarios sequentially, three rounds by default, with the same 250 ms P99 ceiling, two cores, injected 5 ms checkpoint delay, external consumers and API pressure. Each run must independently pass exact FIFO, reconciliation, IPC and lane gates; no averages, selective retry or threshold relaxation. Saves raw logs and exact checkout SHA with an INCOMPLETE summary until all runs finish. The script is test-only, not an automatic CI or production action.

At base 53fc55e, run 48324363953 had completed all sustained-load scenarios successfully but final durable admission contention was still running; preserve that run by using a separate qualification branch. Repeated full execution and review remain necessary before certification.

The dedicated Shared Index Repeat Qualification workflow runs on relevant pull requests and manual dispatch. It checks out the candidate head explicitly, executes harness unit tests, then runs all six scenarios sequentially on its isolated CI runner. It uploads complete or partial evidence even on failure. A structured latency failure report is retained in the summary. No VPS deployment, secrets or broker connections are needed.

First CI run 48332248475: all 13 harness unit cases passed, but the benchmark exited before any scenario because the checkout was dirty after pytest. The dirty files were not enumerated by the original guard, so their exact cause is unverified. Keep the strict guard; create an independent detached worktree at the same candidate SHA after tests, prevent bytecode writes in the benchmark and its children, print dirty paths on failure and verify again after the last run. A separate CI job qualifies existing IV shadow, VPT-X and Positioning worker regression suites without sharing the benchmark runner. These tests do not establish durable external migration or enabled live production certification. Current main settings keep external snapshot, isolated recorder, continuation, microbatch and segmented spool modes opt-in. Existing VPT-X and Positioning worker services consume the shared tape; do not start duplicate workers or flip production flags based on synthetic evidence.
