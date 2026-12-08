#!/usr/bin/env bash
set -u

PASS=0; FAIL=0; SKIP=0

pass() { PASS=$((PASS+1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL+1)); printf 'FAIL %s — %s\n' "$1" "${2:-no detail}"; }
skip() { SKIP=$((SKIP+1)); printf 'SKIP %s — %s\n' "$1" "$2"; }
note() { printf '  .. %s\n' "$1"; }

require() { command -v "$1" >/dev/null 2>&1 || { printf 'missing dependency: %s\n' "$1"; exit 2; }; }

assert_eq() { [ "$2" = "$3" ] && pass "$1" || fail "$1" "expected '$2' got '$3'"; }

assert_in() {
  case "|$3|" in
    *"|$2|"*) pass "$1" ;;
    *) fail "$1" "'$2' not in {$3}" ;;
  esac
}

valid_json_array() { jq -e 'type == "array"' >/dev/null 2>&1; }

summary() {
  printf '\n== %d passed, %d failed, %d skipped ==\n' "$PASS" "$FAIL" "$SKIP"
  [ "$FAIL" -eq 0 ]
}
