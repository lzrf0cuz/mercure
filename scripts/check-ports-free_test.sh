#!/usr/bin/env bash
#
# Tests for scripts/check-ports-free.sh.
#
# Usage: bash scripts/check-ports-free_test.sh
#
# Holds real listeners on 127.0.0.1, 0.0.0.0, ::1 and :: (perl sockets, on
# ephemeral ports except one below 1024 on macOS). Runs the script with a stub
# `docker` on PATH, so no container is needed. For a compose project <name>, the
# stub's `docker ps` lists one container, id-<name>, when $STUB_PORTS_<name> is
# set, and `docker port` prints the lines in that variable. In the variable
# name, each character of <name> that is not a letter or digit becomes _
# (mercure-redis: STUB_PORTS_mercure_redis).

set -euo pipefail

SCRIPT="$(cd "$(dirname "$0")" && pwd)/check-ports-free.sh"
test -f "$SCRIPT" || {
	echo "FAIL: $SCRIPT not found"
	exit 1
}
command -v perl >/dev/null || {
	echo "FAIL: perl is required to hold a listener"
	exit 1
}

TMP=$(mktemp -d)
LISTENERS=()
cleanup() {
	local pid
	for pid in ${LISTENERS[@]+"${LISTENERS[@]}"}; do
		kill "$pid" 2>/dev/null || true
		wait "$pid" 2>/dev/null || true
	done
	rm -rf "$TMP"
}
trap cleanup EXIT

mkdir -p "$TMP/bin"
cat >"$TMP/bin/docker" <<'STUB'
#!/bin/sh
lines_of() {
	eval "lines=\${STUB_PORTS_$(printf %s "$1" | tr -c 'A-Za-z0-9\n' _)-}"
}
case "$1" in
ps)
	for a in "$@"; do
		case "$a" in
		label=com.docker.compose.project=*) project=${a##*=} ;;
		esac
	done
	lines_of "$project"
	[ -z "$lines" ] || printf 'id-%s\n' "$project"
	;;
port)
	lines_of "${2#id-}"
	[ -n "$lines" ] || exit 1
	printf '%s\n' "$lines"
	;;
*) exit 1 ;;
esac
STUB
chmod +x "$TMP/bin/docker"

# listen [address [port [v6only]]]: hold a listener on the address (default
# 127.0.0.1) and port (default: an ephemeral one); sets $port. A non-empty
# third argument makes an IPv6 listener v6-only. The perl process prints its
# port, then accepts and drops connections until killed. Fails when the bind
# fails, for example when IPv6 is not available.
listen() {
	perl -MIO::Socket::IP -e '
		$| = 1;
		my %o = (Listen => 16, LocalAddr => $ARGV[0], LocalPort => $ARGV[1], ReuseAddr => 1);
		$o{V6Only} = 1 if $ARGV[2];
		my $s = IO::Socket::IP->new(%o) or exit 1;
		print $s->sockport, "\n";
		while (1) { my $c = $s->accept; close $c if $c }
	' "${1:-127.0.0.1}" "${2:-0}" "${3:-}" >"$TMP/port" &
	local pid=$!
	LISTENERS+=("$pid")
	local _
	for _ in $(seq 1 50); do
		[ -s "$TMP/port" ] && break
		kill -0 "$pid" 2>/dev/null || break
		sleep 0.1
	done
	if ! [ -s "$TMP/port" ]; then
		rm -f "$TMP/port"
		return 1
	fi
	port=$(cat "$TMP/port")
	rm -f "$TMP/port"
}

# free_port: find a port nothing listens on; sets $free.
free_port() {
	free=$(perl -MIO::Socket::IP -e '
		my $s = IO::Socket::IP->new(Listen => 1, LocalAddr => "127.0.0.1", LocalPort => 0, ReuseAddr => 1) or die;
		print $s->sockport, "\n";
	')
}

pass=0
fail=0
assert() {
	local name="$1" expected="$2" actual="$3"
	if [ "$expected" = "$actual" ]; then
		pass=$((pass + 1))
	else
		fail=$((fail + 1))
		printf "FAIL [%s]\n  expected: %q\n  actual:   %q\n" "$name" "$expected" "$actual" >&2
	fi
}
assert_contains() {
	local name="$1" needle="$2" haystack="$3"
	case "$haystack" in
	*"$needle"*) pass=$((pass + 1)) ;;
	*)
		fail=$((fail + 1))
		printf "FAIL [%s]\n  missing: %s\n  in:      %s\n" "$name" "$needle" "$haystack" >&2
		;;
	esac
}
# run <args>...: run the script with the stub docker; sets $out (stdout and
# stderr) and $rc.
run() {
	rc=0
	out=$(PATH="$TMP/bin:$PATH" bash "$SCRIPT" "$@" 2>&1) || rc=$?
}

free_port
run MY_PORT="$free"
assert "free port: exit" 0 "$rc"
assert "free port: silent" "" "$out"

# Port 1 is below 1024, so a regular user cannot bind it. It is free: the script
# must not report "cannot bind" as "taken".
run MY_PORT=1
assert "privileged port nothing listens on: exit" 0 "$rc"
assert "privileged port nothing listens on: silent" "" "$out"

listen
loop_port=$port
run MY_PORT="$loop_port"
assert "loopback listener: exit" 1 "$rc"
assert_contains "loopback listener: port" "port $loop_port on 127.0.0.1 is in use" "$out"
assert_contains "loopback listener: variable" "Set MY_PORT to move it" "$out"
assert_contains "loopback listener: lsof command" "lsof -nP -iTCP:$loop_port -sTCP:LISTEN" "$out"
assert_contains "loopback listener: nothing started" "No containers were started." "$out"

listen
second_port=$port

# A listener on all interfaces is reported for a pair that names 0.0.0.0, the
# address compose publishes a port on when it names no host IP.
listen 0.0.0.0
wild_port=$port
run MY_PORT=0.0.0.0:"$wild_port"
assert "wildcard listener, wildcard pair: exit" 1 "$rc"
assert_contains "wildcard listener, wildcard pair: port" "port $wild_port on 0.0.0.0 is in use" "$out"
assert_contains "wildcard listener, wildcard pair: variable" "Set MY_PORT to move it" "$out"

# The same listener and a 127.0.0.1 pair: whether Docker can publish alongside
# depends on the OS, and so does the bind. On macOS it can and the bind
# succeeds; on Linux it cannot.
run MY_PORT="$wild_port"
case "$(uname -s)" in
Darwin)
	assert "wildcard listener, loopback pair (macOS): exit" 0 "$rc"
	assert "wildcard listener, loopback pair (macOS): silent" "" "$out"
	;;
Linux)
	assert "wildcard listener, loopback pair (Linux): exit" 1 "$rc"
	;;
esac

# A listener on 127.0.0.1 is reported for a 0.0.0.0 pair: on macOS the wildcard
# bind succeeds, but connections to 127.0.0.1 still reach that listener.
run MY_PORT=0.0.0.0:"$loop_port"
assert "loopback listener, wildcard pair: exit" 1 "$rc"
assert_contains "loopback listener, wildcard pair: address taken" "port $loop_port on 127.0.0.1 is in use" "$out"
assert_contains "loopback listener, wildcard pair: variable" "Set MY_PORT to move it" "$out"

# A pair that names 127.0.0.1 is the same as one that names no address.
run MY_PORT=127.0.0.1:"$loop_port"
assert "explicit loopback pair: exit" 1 "$rc"
assert_contains "explicit loopback pair: port" "port $loop_port on 127.0.0.1 is in use" "$out"

# Every taken port is reported, each with its own variable, even when a free
# port comes first.
free_port
run FREE_VAR="$free" LOOP_VAR="$loop_port" SECOND_VAR="$second_port"
assert "several pairs: exit" 1 "$rc"
assert_contains "several pairs: first taken" "Set LOOP_VAR to move it" "$out"
assert_contains "several pairs: second taken" "Set SECOND_VAR to move it" "$out"
case "$out" in
*FREE_VAR*)
	fail=$((fail + 1))
	echo "FAIL [several pairs: free port reported]" >&2
	;;
*) pass=$((pass + 1)) ;;
esac

# A port that a container of an --own project publishes is not taken.
STUB_PORTS_mercure_redis="6379/tcp -> 127.0.0.1:$loop_port"
export STUB_PORTS_mercure_redis
run --own mercure-redis MY_PORT="$loop_port"
assert "own project: exit" 0 "$rc"
assert "own project: silent" "" "$out"

# Another project, or an own project with a different port, does not excuse the
# listener.
run --own mercure-valkey MY_PORT="$loop_port"
assert "other project: exit" 1 "$rc"
STUB_PORTS_mercure_redis="6379/tcp -> 127.0.0.1:1$loop_port"
run --own mercure-redis MY_PORT="$loop_port"
assert "own project, other port: exit" 1 "$rc"
# The match is on the whole port: 63790 must not excuse 6379.
STUB_PORTS_mercure_redis="6379/tcp -> 127.0.0.1:${loop_port}0"
run --own mercure-redis MY_PORT="$loop_port"
assert "own project, longer port: exit" 1 "$rc"
unset STUB_PORTS_mercure_redis

# One of several own projects may hold the port.
STUB_PORTS_mercure_redisinsight="5540/tcp -> 127.0.0.1:$loop_port"
export STUB_PORTS_mercure_redisinsight
run --own mercure-redis --own mercure-redisinsight MY_PORT="$loop_port"
assert "second own project: exit" 0 "$rc"
unset STUB_PORTS_mercure_redisinsight

# On macOS a regular user can bind 0.0.0.0 below 1024 but not 127.0.0.1. The
# script's 127.0.0.1 bind therefore fails with EACCES whatever listens, and it
# must connect instead; the connect reaches the listener held on 0.0.0.0.
if [ "$(uname -s)" = Darwin ] && [ "$(id -u)" -ne 0 ]; then
	low=""
	for p in $(seq 1000 -1 900); do
		if listen 0.0.0.0 "$p"; then
			low=$p
			break
		fi
	done
	if [ -n "$low" ]; then
		run MY_PORT="$low"
		assert "listener below 1024 (connect fallback): exit" 1 "$rc"
		assert_contains "listener below 1024 (connect fallback): port" "port $low on 127.0.0.1 is in use" "$out"
	else
		fail=$((fail + 1))
		echo "FAIL [listener below 1024: no free port in 900-1000 to hold]" >&2
	fi
fi

# IPv6. A listener on ::1 makes the port taken for any pair, and so does a
# listener on :: that accepts IPv4 too (on macOS the 127.0.0.1 bind stays free
# and the connect to ::1 answers). For a 127.0.0.1 pair Docker
# publishes on 127.0.0.1 only, so reporting these is stricter than needed.
if listen ::1; then
	v6_port=$port
	run MY_PORT="$v6_port"
	assert "::1 listener: exit" 1 "$rc"
	assert_contains "::1 listener: port" "port $v6_port on [::1] is in use" "$out"
	STUB_PORTS_mercure_redis="6379/tcp -> 127.0.0.1:$v6_port"
	export STUB_PORTS_mercure_redis
	run --own mercure-redis MY_PORT="$v6_port"
	assert "::1 listener, own project: exit" 0 "$rc"
	unset STUB_PORTS_mercure_redis
else
	echo "SKIP: no IPv6 loopback, ::1 listener not tested"
fi
if listen :: 0; then
	dual_port=$port
	run MY_PORT="$dual_port"
	assert "dual-stack :: listener, loopback pair: exit" 1 "$rc"
	if [ "$(uname -s)" = Darwin ]; then
		assert_contains "dual-stack :: listener, loopback pair (macOS): ::1" "port $dual_port on [::1] is in use" "$out"
	fi
	run MY_PORT=0.0.0.0:"$dual_port"
	assert "dual-stack :: listener, wildcard pair: exit" 1 "$rc"
	assert_contains "dual-stack :: listener, wildcard pair: 0.0.0.0" "port $dual_port on 0.0.0.0 is in use" "$out"
else
	echo "SKIP: no IPv6, dual-stack :: listener not tested"
fi
# An IPv6-only listener on :: leaves the 0.0.0.0 and 127.0.0.1 binds free, so
# the wildcard pair needs the [::] bind to see it.
if listen :: 0 v6only; then
	only_port=$port
	run MY_PORT=0.0.0.0:"$only_port"
	assert "v6-only :: listener, wildcard pair: exit" 1 "$rc"
	assert_contains "v6-only :: listener, wildcard pair: ::" "port $only_port on [::] is in use" "$out"
	run MY_PORT="$only_port"
	assert "v6-only :: listener, loopback pair: exit" 1 "$rc"
	assert_contains "v6-only :: listener, loopback pair: ::1" "port $only_port on [::1] is in use" "$out"
else
	echo "SKIP: no IPv6, v6-only :: listener not tested"
fi

# A port named by two pairs is an error that names both variables.
free_port
run FIRST_VAR="$free" SECOND_VAR="$free"
assert "repeated port: exit" 1 "$rc"
assert_contains "repeated port: first variable" "FIRST_VAR" "$out"
assert_contains "repeated port: second variable" "SECOND_VAR" "$out"
assert_contains "repeated port: port" "port $free is set by both" "$out"
# Three pairs on one port give two lines: each later pair names the first.
run FIRST_VAR="$free" SECOND_VAR="$free" THIRD_VAR="$free"
assert "three pairs on one port: exit" 1 "$rc"
assert "three pairs on one port: error lines" 2 "$(grep -c 'is set by both' <<<"$out")"
assert_contains "three pairs on one port: second names the first" "set by both FIRST_VAR and SECOND_VAR" "$out"
assert_contains "three pairs on one port: third names the first" "set by both FIRST_VAR and THIRD_VAR" "$out"

# A missing perl and a failing perl are tool errors, not a free or taken port.
mkdir "$TMP/nobin"
rc=0
out=$(PATH="$TMP/nobin" /bin/bash "$SCRIPT" MY_PORT="$free" 2>&1) || rc=$?
assert "no perl: exit" 2 "$rc"
assert_contains "no perl: message" "perl is required" "$out"
rc=0
out=$(PERL5OPT=-MNoSuchModuleXYZ PATH="$TMP/bin:$PATH" bash "$SCRIPT" MY_PORT="$free" 2>&1) || rc=$?
assert "failing perl: exit" 2 "$rc"
assert_contains "failing perl: message" "the perl probe failed" "$out"

# Usage errors exit 2 and never reach the probe.
run
assert "no pairs: exit" 2 "$rc"
run MY_PORT=0
assert "port 0: exit" 2 "$rc"
run MY_PORT=65536
assert "port 65536: exit" 2 "$rc"
run MY_PORT=abc
assert "non-numeric port: exit" 2 "$rc"
run MY_PORT=99999999999999999999
assert "port beyond 64 bits: exit" 2 "$rc"
run MY_PORT=abc:7000
assert "address that is not an address: exit" 2 "$rc"
run MY_PORT=10.0.0.1:7000
assert "address other than 127.0.0.1 or 0.0.0.0: exit" 2 "$rc"
run MY_PORT=0.0.0.0:0
assert "port 0 with an address: exit" 2 "$rc"
run --own
assert "--own without a name: exit" 2 "$rc"
run notapair
assert "argument without '=': exit" 2 "$rc"
run "=7777"
assert "pair without a variable name: exit" 2 "$rc"

printf "%d passed, %d failed\n" "$pass" "$fail"
[ "$fail" -eq 0 ]
