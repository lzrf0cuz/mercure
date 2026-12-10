#!/usr/bin/env bash
#
# Tests for ui/deps-current.js and for how the root Taskfile.yml runs it.
#
# Usage: bash scripts/deps-current_test.sh
#        TASKFILE=/path/to/Taskfile.yml bash scripts/deps-current_test.sh
#
# Copies the script into a scratch ui/ directory next to small fixture
# lockfiles, so the real ui/node_modules is never read. The fixture lock has two
# registry packages (a and c), a git dependency with no integrity (g) and an
# optional package for another platform (o). The hidden lockfile starts as what
# npm writes without o. Each case after the first changes one thing and expects
# the exit status of `node deps-current.js`.
#
# The last section reads the root Taskfile.yml, or $TASKFILE. It checks that
# ui:check's precondition is the line `- sh: node ui/deps-current.js`, and that
# ui:deps' `status:` list holds `node deps-current.js`. Neither task may contain
# `-nt`, `-ot`, `-newer`, `method: timestamp`, `sources:` or `generates:`.

set -euo pipefail

SCRIPT="$(cd "$(dirname "$0")" && pwd)/../ui/deps-current.js"
test -f "$SCRIPT" || {
	echo "FAIL: $SCRIPT not found"
	exit 1
}
command -v node >/dev/null || {
	echo "FAIL: node is required"
	exit 1
}

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
UI="$TMP/ui"
LOCK="$UI/package-lock.json"
HIDDEN="$UI/node_modules/.package-lock.json"

fresh() {
	rm -rf "$UI"
	mkdir -p "$UI/node_modules"
	cp "$SCRIPT" "$UI/deps-current.js"
	echo '{"type":"module"}' >"$UI/package.json"
	cat >"$LOCK" <<'JSON'
{"lockfileVersion":3,"packages":{
"":{"name":"fixture"},
"node_modules/a":{"version":"1.0.0","resolved":"https://registry.example/a-1.0.0.tgz","integrity":"sha512-aaa"},
"node_modules/c":{"version":"3.0.0","resolved":"https://registry.example/c-3.0.0.tgz","integrity":"sha512-ccc"},
"node_modules/g":{"version":"2.0.0","resolved":"git+https://example.com/g.git#1111"},
"node_modules/o":{"version":"4.0.0","resolved":"https://registry.example/o-4.0.0.tgz","integrity":"sha512-ooo","optional":true}
}}
JSON
	cat >"$HIDDEN" <<'JSON'
{"name":"fixture","lockfileVersion":3,"packages":{
"node_modules/a":{"version":"1.0.0","resolved":"https://registry.example/a-1.0.0.tgz","integrity":"sha512-aaa"},
"node_modules/c":{"version":"3.0.0","resolved":"https://registry.example/c-3.0.0.tgz","integrity":"sha512-ccc"},
"node_modules/g":{"version":"2.0.0","resolved":"git+https://example.com/g.git#1111"}
}}
JSON
}

# edit FILE SED-EXPRESSION: portable in-place sed.
edit() {
	sed "$2" "$1" >"$1.new"
	mv "$1.new" "$1"
}

pass=0
fail=0
# expect NAME STATUS: run the script in the scratch ui/ and compare its status.
expect() {
	local name="$1" want="$2" got=0
	(cd "$UI" && node deps-current.js >"$TMP/out" 2>&1) || got=$?
	if [ "$got" = "$want" ]; then
		pass=$((pass + 1))
	else
		fail=$((fail + 1))
		echo "FAIL [$name] expected rc=$want, got rc=$got" >&2
		cat "$TMP/out" >&2
	fi
}

fresh
expect "matching tree, optional o not installed" 0

fresh
touch -t 203001010000 "$LOCK"
expect "touched but identical lock" 0

fresh
edit "$HIDDEN" 's/"version":"1.0.0"/"version":"1.0.1"/'
expect "version mismatch" 1

fresh
edit "$HIDDEN" 's/g.git#1111/g.git#2222/'
expect "resolved-only mismatch, no integrity" 1

fresh
edit "$HIDDEN" 's/sha512-aaa/sha512-zzz/'
expect "integrity mismatch" 1

fresh
rm "$HIDDEN"
expect "missing hidden lockfile" 1

fresh
edit "$HIDDEN" '/"node_modules\/c"/d'
expect "missing required entry" 1

fresh
edit "$HIDDEN" 's|^"node_modules/a"|"node_modules/x":{"version":"9.0.0"},\
"node_modules/a"|'
expect "extra installed entry" 1

fresh
edit "$HIDDEN" 's|"resolved":"https://registry.example/a-1.0.0.tgz",||'
expect "registry entry without resolved in the hidden lockfile" 0

fresh
edit "$HIDDEN" 's/,"integrity":"sha512-aaa"//'
expect "integrity only in the lock entry" 1

# Taskfile wiring.
TASKFILE="${TASKFILE:-$(cd "$(dirname "$0")" && pwd)/../Taskfile.yml}"
test -f "$TASKFILE" || {
	echo "FAIL: $TASKFILE not found"
	exit 1
}
# task_block NAME: the lines of top-level task NAME, up to the next task.
task_block() {
	awk -v head="  $1:" '
		$0 == head { found = 1; print; next }
		found && /^  [^ ]/ { exit }
		found { print }
	' "$TASKFILE"
}
check() {
	local name="$1" ok="$2"
	if [ "$ok" = 0 ]; then
		pass=$((pass + 1))
	else
		fail=$((fail + 1))
		echo "FAIL [$name]" >&2
	fi
}
# load_block TASK: set $block to the task's lines, and check that the task
# exists and has no timestamp rule.
load_block() {
	local rc forbidden
	block=$(task_block "$1")
	rc=0
	grep -q "desc:" <<<"$block" || rc=1
	check "$1 block found" "$rc"
	for forbidden in -nt -ot -newer "method: timestamp" "sources:" "generates:"; do
		rc=0
		! grep -qF -e "$forbidden" <<<"$block" || rc=1
		check "$1 has no $forbidden" "$rc"
	done
}
load_block ui:check
rc=0
grep -qE '^      - sh: node ui/deps-current\.js$' <<<"$block" || rc=1
check "ui:check precondition runs deps-current.js" "$rc"
load_block ui:deps
rc=0
status=$(awk '/^    status:$/ { found = 1; next } found && /^      - / { print; next } found { exit }' <<<"$block")
grep -qxF '      - node deps-current.js' <<<"$status" || rc=1
check "ui:deps status runs deps-current.js" "$rc"

echo "$pass passed, $fail failed"
test "$fail" -eq 0
