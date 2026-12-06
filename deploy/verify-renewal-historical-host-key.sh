#!/usr/bin/env bash
# Explicit operator-selected continuity pin. The fingerprint was observed in
# two successful authenticated VPS Deploy jobs (146176384715, 146140678151).
# A scanned key is only a candidate, never a trust anchor in its own right.
set -euo pipefail
umask 077
CANONICAL_IP=82.41.67.22
HISTORICAL_FINGERPRINT='SHA256:a5Q52Tge7+R/ljivVB4GAgkXN+9pJeSXUHUsPhGOvRw'

fail() { echo "SSH_HISTORICAL_PIN_FAILED=$1" >&2; exit 1; }

verify_candidate() {
    local host="$1" expected="$2" candidate="$3" output="$4" record measured
    [[ "$host" == "$CANONICAL_IP" ]] || fail DESTINATION_NOT_PRODUCTION_IP
    [[ "$expected" =~ ^SHA256:[A-Za-z0-9+/]{43}$ ]] || fail INVALID_EXPECTED_FINGERPRINT
    # Exactly one ED25519 entry for the intended literal IP; comments are
    # ignored. Reject extra records, aliases and malformed keys.
    record=$(awk -v host="$host" '
        NF && $1 !~ /^#/ {
            count++
            if (NF != 3 || $1 != host || $2 != "ssh-ed25519") bad=1
            else key=$1 " " $2 " " $3
        }
        END { if (count==1 && !bad && key!="") print key; else exit 1 }
    ' "$candidate") || fail INVALID_CANDIDATE_RECORD
    measured=$(printf '%s\n' "$record" |
        ssh-keygen -lf /dev/stdin -E sha256 2>/dev/null |
        awk 'NR==1 { print $2 } END { if (NR!=1) exit 1 }') || fail INVALID_CANDIDATE_KEY
    [[ "$measured" == "$expected" ]] || fail FINGERPRINT_MISMATCH
    printf '%s\n' "$record" > "$output"
    chmod 600 "$output"
    echo "SSH_HISTORICAL_FINGERPRINT=PASS"
}

case "${1:-}" in
    --scan)
        [[ $# -eq 3 ]] || fail INVALID_ARGUMENTS
        [[ "$2" == "$CANONICAL_IP" ]] || fail DESTINATION_NOT_PRODUCTION_IP
        candidate=$(mktemp)
        trap 'rm -f -- "$candidate"' EXIT
        # Network acquisition is not trust: the exact hardcoded fingerprint
        # must match before the SSH client can receive a known_hosts file.
        ssh-keyscan -T 8 -t ed25519 "$2" > "$candidate" 2>/dev/null || fail KEY_SCAN_FAILED
        verify_candidate "$2" "$HISTORICAL_FINGERPRINT" "$candidate" "$3"
        ;;
    --verify-fixture)
        [[ $# -eq 5 ]] || fail INVALID_ARGUMENTS
        verify_candidate "$2" "$3" "$4" "$5"
        ;;
    *) fail INVALID_ARGUMENTS ;;
esac
