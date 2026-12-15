# Proof-aware continuous recovery integration

Explicit require_receipt_proof=True selects only proof_page and the
verified prefix gate. No legacy fallback. A verified page may span
numeric holes; at a replay/reconstruction limit take only an initial
prefix ending at the exact committed boundary. A boundary that falls
inside a reservation hole fails closed. Source observation count is
distinct from journal cursor delta. Supervisor pins stream and proof
mode, validates actual source row accounting and permits a larger
cursor delta only in proof mode. Empty reads cannot advance a cursor.

Proof checkpoints use the separate impulse-reconstruction-proof-v1
contract and fingerprint the proof mode. Existing contiguous checkpoint
contract is unchanged. Reconstruction replays proof pages from origin
and compares saved recipe before continuing. The 32768 numeric span
limit still applies; no unbounded replay or arbitrary origin support.

Real journal/spool + private SQLite + actual child test reserves 4..6,
consumes sequences 1,2,3,7 at boundary 7, kills the child, reconstructs
and continues to 15 (12 rows). No runtime registration or live authority;
no owner attachment or live cutoff verified. Exact-head CI required.
All new flags default off; no merge, deploy, orders or broker changes.
