# Early Impulse durable delivery foundation

The new Linux SQLite outbox is a detached component, not a production sender.
Its successful enqueue is a FULL-synchronous committed admission. It uses
a single-owner flock, bounded entry/warning capacities, durable dedup within
bounded retained terminal history, one attempt identity, and explicit terminal
outcomes. Restart retires in-flight requests as UNKNOWN. It does not retry
ambiguous Telegram requests. Pending warnings retire on restart; pending
entries survive only an unchanged destination digest and session identity.
An entry supersedes pending older warnings for the same index. This is
conservative index-level suppression, not precise structural matching.
No clock age gate. Session identity must be supplied by a trusted caller.

Next integration must keep all SQLite work off scanner and owner locks.
A bounded ingress queue alone cannot guarantee persistence before the writer
commits; expose pre-commit drops and committed counts separately. A dedicated
delivery owner must validate current destination/session and use explicit
operator-approved recovery. No live configuration or migration is made here.
Process isolation for the calculation engine, recorded accuracy and live
market verification remain separate unresolved gates.
