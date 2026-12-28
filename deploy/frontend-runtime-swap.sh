#!/usr/bin/env bash
# Only release-owned Next.js artifacts are swapped. The caller holds the
# deployment lock and stops the service before calling frontend_swap_runtime.
# Runtime environment files, secrets, other operator files and backend data
# are never included.
FRONTEND_RUNTIME_ARTIFACTS=(.next node_modules package.json package-lock.json public next.config.js next.config.mjs next.config.cjs next.config.ts)
declare -a FRONTEND_BACKED_UP=() FRONTEND_INSTALLED=()

frontend_prepare_runtime() {
    local source="$1" stage="$2" artifact
    [[ -s "$source/.next/BUILD_ID" && -d "$source/node_modules" && -f "$source/package.json" ]] || return 1
    for artifact in "${FRONTEND_RUNTIME_ARTIFACTS[@]}"; do
        if [[ -e "$source/$artifact" || -L "$source/$artifact" ]]; then
            cp -a -- "$source/$artifact" "$stage/$artifact" || return 1
        fi
    done
}

frontend_swap_runtime() {
    local live="$1" stage="$2" backup="$3" artifact
    for artifact in "${FRONTEND_RUNTIME_ARTIFACTS[@]}"; do
        if [[ -e "$live/$artifact" || -L "$live/$artifact" ]]; then
            mv -- "$live/$artifact" "$backup/$artifact" || return 1
            FRONTEND_BACKED_UP+=("$artifact")
        fi
        if [[ -e "$stage/$artifact" || -L "$stage/$artifact" ]]; then
            mv -- "$stage/$artifact" "$live/$artifact" || return 1
            FRONTEND_INSTALLED+=("$artifact")
        fi
    done
}

frontend_rollback_runtime() {
    local live="$1" stage="$2" backup="$3" artifact failed=0
    # Move only artifacts successfully installed by this transaction. Preserve
    # failed candidates in staging until the old runtime is fully restored.
    for artifact in "${FRONTEND_INSTALLED[@]}"; do
        mv -- "$live/$artifact" "$stage/$artifact" || failed=1
    done
    for artifact in "${FRONTEND_BACKED_UP[@]}"; do
        if [[ -e "$live/$artifact" || -L "$live/$artifact" ]]; then
            failed=1
        else
            mv -- "$backup/$artifact" "$live/$artifact" || failed=1
        fi
    done
    return "$failed"
}
