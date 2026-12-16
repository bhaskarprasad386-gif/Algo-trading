# Roster migration safety gate

V1 binds every registered shard to device, inode and proof floor. Missing
registered shards poison replay. The 366-shard limit is a separate capacity
constraint. A cloud catalog is not a replacement for the arrival ledger.

The read-only retirement planner identifies raw and compressed catalog
candidates and preserves original logical digest, record count and sequence
maximum. Compressed candidates are not proof of equivalence until downloaded,
decompressed and checked against the original seal and logical report.

Required before retirement: audit every roster reader and writer, preserve
global sequence high-water and receipt coverage, implement versioned durable
retirement states, qualify crash boundaries and rollback compatibility, and
verify remote recovery independently. Never remove a roster entry or unlink
a source under V1. No deletion authority is introduced by this batch.
