# Shared recorder tail-latency qualification

Exact head 70508a83e4572a9652723c65b543b87a07105246 produced a
successful pull_request admission run 49037133122 and a failed push
admission run 49037131244. The coarse 4-second 1000-event/s case admitted,
delivered and committed all 4000 events in both runs.

| Metric | PASS | FAIL |
|---|---:|---:|
| Spot p99 ms | 15.499 | 255.527 |
| Options p99 ms | 15.013 | 250.338 |
| Futures p99 ms | 15.477 | 249.100 |
| Append fsync maximum ms | 19.670 | 148.534 |
| SQLite commit maximum ms | 19.100 | 350.639 |
| IPC queue wait maximum ms | 19.554 | 155.906 |

The 250 ms gate remains unchanged. These maxima are not paired event
attribution; the large wall-time vs CPU residual is consistent with
storage or scheduling contention but does not prove causality. No
production root-cause resolution or durability policy change is claimed.

New IPC telemetry separates actual collection waiting, idle status exchange
and post-ACK status receive waiting from normal durable append receive.
Metrics are bounded scalar count/total/max wall time and thread CPU time,
including malformed post-ACK status before the existing fence. The
post-ACK receive remains outside the condition lock. The ACK still
requires fsync, and the next append cannot bypass failed diagnostics.

Coarse admission runs three independent unchanged workloads; every
attempt must pass and every attempt log is retained. This is stricter
qualification, not retry-to-green. Earlier sustained options overflow
remains a separate unresolved investigation. No live broker, scanner,
Telegram, queue size, rate or latency threshold changes.
