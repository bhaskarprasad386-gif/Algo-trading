#!/usr/bin/env bash
# Resolve only a pre-verified secret; never acquire or trust a live network key.
set -euo pipefail
host=${1:?SSH destination required}
file=${2:?Known hosts file required}
canonical=109.122.43.73

has_valid_pin() {
    ssh-keygen -F "$1" -f "$file" 2>/dev/null |
        ssh-keygen -lf /dev/stdin >/dev/null 2>&1
}

if has_valid_pin "$host"; then
    printf '%s\n' "$host"
    exit 0
fi
if [[ "$host" != "$canonical" ]] && has_valid_pin "$canonical"; then
    # The operator may have pinned the production IP rather than its DNS alias.
    # SSH still verifies the exact supplied public key during the handshake.
    printf '%s\n' "$canonical"
    exit 0
fi

# Also accept a single raw ED25519 public key copied from the trusted VPS
# console. Do not relabel known_hosts records for unrelated hosts.
raw=$(awk 'NF && $1 !~ /^#/ { count++; if ($1 == "ssh-ed25519" && NF >= 2) { key=$1 " " $2 } else { bad=1 } } END { if (count == 1 && !bad && key != "") print key; else exit 1 }' "$file") || raw=
if [[ -n "$raw" ]]; then
    if printf '%s\n' "$raw" | ssh-keygen -lf /dev/stdin >/dev/null 2>&1; then
        printf '%s %s\n' "$canonical" "$raw" > "$file"
        printf '%s\n' "$canonical"
        exit 0
    fi
fi
echo 'VPS_KNOWN_HOSTS_INVALID_OR_UNMATCHED: use a verified known_hosts entry for the SSH destination or 109.122.43.73, or a single verified ssh-ed25519 public key.' >&2
exit 1
