#!/bin/sh
set -eu

mode="${1:?mode: gen | compile <first> <last> | stats}"
src=/work/src
out=/work/out
mkdir -p "$src" "$out"

gen() {
    i=0
    while [ "$i" -le 29 ]; do
        n=$(printf '%02d' "$i")
        printf 'int f%s(void) { return %d; }\n' "$n" "$i" > "$src/f$n.c"
        i=$((i + 1))
    done
}

hits() {
    sccache --show-stats --stats-format json \
        | jq '[(.stats.cache_hits.counts // {}) | to_entries[].value] | add // 0'
}

case "$mode" in
    gen)
        gen
        ;;
    compile)
        first="${2:?first index}"
        last="${3:?last index}"
        gen
        i="$first"
        while [ "$i" -le "$last" ]; do
            n=$(printf '%02d' "$i")
            before=$(hits)
            sccache gcc -c "$src/f$n.c" -o "$out/f$n.o"
            after=$(hits)
            if [ "$after" -gt "$before" ]; then echo "HIT f$n"; else echo "MISS f$n"; fi
            i=$((i + 1))
        done
        ;;
    stats)
        sccache --show-stats --stats-format json
        ;;
    *)
        echo "unknown mode: $mode" >&2
        exit 2
        ;;
esac
