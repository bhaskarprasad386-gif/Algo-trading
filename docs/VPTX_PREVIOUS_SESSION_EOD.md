# Optional VPT-X previous-session NSE context

This is an independent, opt-in foundation. It does not change any live entry,
notification, subscription or Shared Runner calculation. The optional result
field is advisory only; the UI does not yet render it.

## Data contract and activation prerequisites

Use an NSE/NSE Indices authorized delivery endpoint that permits automated
non-display use. Public website scraping is not supported. The adapter accepts
a UTF-8 CSV with Index Name, Date, Open, High, Low, Close headers, containing
NIFTY 50 and NIFTY BANK for the exact completed previous trading session.
No actual endpoint, entitlement or credentials are supplied by this PR.
Verify the actual licensed schema and date format before activation.

A root-owned 0600 file at /etc/algo-vptx-eod/config.json has the following
shape (example dates only, not an exchange calendar or credentials):

```json
{
  "authorized": false,
  "authorized_host": "authorized-provider.example",
  "url_template": "https://authorized-provider.example/eod/{date}.csv",
  "sessions": {"2026-12-09":"2026-12-08"}
}
```

An optional bearer_token is supported if the authorized delivery agreement
requires it. Do not put secrets in the repository, logs or scanner environment.
The operator supplies a verified mapping of confirmed normal trading sessions
to their immediately preceding completed sessions, including holidays and
special sessions. No weekday fallback, no invented calendar. Missing mappings
skip all requests. Special trading sessions are intentionally not supported
by the fixed 08:30–09:00 IST window. Refresh the verified mapping in advance.

## Operational isolation

Install the supplied sysusers definition and units only after review. The
timer is NOT enabled by ordinary deployment. It runs a separate static
least-privilege account at 08:30 IST, no catch-up, no retry loop. Systemd
serializes starts of the service; do not run the downloader separately in
parallel. CPU 5%, memory 64 MiB, four tasks, 30-second unit timeout. These are
limits, not measured performance. The fetcher checks pre-open again before
publishing. A valid matching cache skips a subsequent invocation.

The public read-only-to-other-users OHLC cache is
/var/lib/algo-vptx-eod/previous_session.json (not the main DB). Ensure the
license permits local sharing to the scanner service; no credentials are
written to this file. Atomic replacement preserves the previous valid file
on failure. A file for another trading date is never used as current context.

After authorized fetch is proven, enable the opt-in scanner environment
VPTX_DAILY_CONTEXT=1 through an algo-vptx.service drop-in and restart ONLY
the isolated worker in a controlled off-market window. PrivateNetwork and
all existing worker resource limits remain unchanged. The worker loads the
small file at most once per local date after 09:00 IST (once again after a
process restart), never inside the tick or pattern evaluator. Missing/invalid
cache is not retried every cycle. No current-session spot means unavailable
context. The context compares NSE index levels against Angel spot only, not
futures prices.

## Acceptance

- Exact-head CI, including tests of wrong session, malformed OHLC, cache
  reuse, network-call count, and one-read-per-session behavior.
- Validate licensed CSV delivery and verified calendar, one successful
  scheduled fetch, no market-hours requests, and restart reuse.
- Compare Shared Runner tick latency/backlog, socket and reconnect counts,
  IV updates and VPT-X cycle CPU/latency before and after activation; repeat
  with missing/corrupt cache and unavailable delivery.
- Confirm existing scanner candidates and Telegram transitions unchanged.
  Research any future use of previous-session rejection/sweep as an entry
  feature separately, before enabling it. No orders, no deployment in this PR.

Rollback: disable the optional timer and remove the VPTX_DAILY_CONTEXT
drop-in, then restart only the isolated VPT-X worker if needed.
