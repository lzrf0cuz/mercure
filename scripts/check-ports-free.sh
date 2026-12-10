#!/usr/bin/env bash
#
# Fail fast when a host port that a compose stack is about to publish is
# already taken, before `docker compose up` starts any container.
# Usage:
#   scripts/check-ports-free.sh [--own PROJECT]... VARIABLE=[ADDRESS:]PORT...
#
# Each pair names the environment variable that moves PORT. ADDRESS is the
# address that compose publishes the port on: 127.0.0.1 (the default) for a
# port published as "127.0.0.1:PORT:...", or 0.0.0.0 for a port published as
# "PORT:..." without a host IP.
#
# For each pair the script tries, in this order, and reports the first that
# finds the port taken:
#   1. A bind of ADDRESS:PORT the way Docker does when it publishes the port: a
#      listening socket with SO_REUSEADDR. Whether a listener on all interfaces
#      (0.0.0.0, or :: accepting IPv4 too) blocks a 127.0.0.1 bind depends on
#      the OS. It does not on macOS, where Docker publishes alongside it. It
#      does on Linux. A listener on 127.0.0.1 blocks the same address on both.
#      Any other bind error, such as EACCES for a port below 1024, makes the
#      script connect to 127.0.0.1:PORT instead. That connect also reaches a
#      listener on 0.0.0.0, so below 1024 such a listener is reported on macOS
#      as well.
#   2. For a 0.0.0.0 pair, a bind of 127.0.0.1:PORT. On macOS a listener on
#      127.0.0.1 leaves a 0.0.0.0 bind free but still takes the connections to
#      127.0.0.1.
#   3. For a 0.0.0.0 pair, a bind of [::]:PORT, which catches an IPv6-only
#      listener that leaves 0.0.0.0 free.
#   4. For every pair, a connect to [::1]:PORT, which catches a listener on ::1
#      or on ::. For a 127.0.0.1 pair this is stricter than Docker, which
#      publishes that port on 127.0.0.1 only: on macOS a listener on :: is
#      reported even though Docker would publish alongside it.
#
# It reports every taken port, each with its variable and an lsof command that
# shows the holder, and exits 1 if any is taken. It also exits 1 when two pairs
# name the same port. It starts nothing.
#
# A port that a container of a --own PROJECT already publishes on the host does
# not count as taken, whichever of the project's services publishes it. Running
# an `up` task again on a stack that is up therefore still works. PROJECT is the
# compose project name. The script asks `docker ps` for the project's
# containers and `docker port` for their ports, and treats a missing docker or
# project as "not ours".
#
# Exits 2 on a usage error: a malformed pair, an address other than 127.0.0.1
# or 0.0.0.0, or a port outside 1-65535. It also exits 2 when perl, which does
# the probing, is missing or fails.

set -euo pipefail

usage() {
	echo "usage: check-ports-free.sh [--own PROJECT]... VARIABLE=[ADDRESS:]PORT..." >&2
	exit 2
}

# probe <mode> <port> [address]: run one perl probe and succeed when it finds
# the port taken. The perl exit code is 0 for free and 1 for taken. Any other
# code is a tool error: perl itself failed, so the script stops.
probe() {
	local rc=0
	perl -MIO::Socket::IP -e '
		my ($mode, $port, $addr) = @ARGV;
		if ($mode eq "bind") {
			IO::Socket::IP->new(Listen => 1, LocalAddr => $addr, LocalPort => $port, ReuseAddr => 1) and exit 0;
			exit 1 if $!{EADDRINUSE};
			# Any other bind error, such as EACCES for a port below 1024: see whether something answers within 2 seconds; no answer counts as free.
			exit(IO::Socket::IP->new(PeerAddr => "127.0.0.1", PeerPort => $port, Timeout => 2) ? 1 : 0);
		}
		if ($mode eq "bind6") {
			IO::Socket::IP->new(Listen => 1, LocalAddr => "::", LocalPort => $port, ReuseAddr => 1) and exit 0;
			exit($!{EADDRINUSE} ? 1 : 0);
		}
		# A connect that gets no answer within 2 seconds counts as free.
		if ($mode eq "connect6") {
			exit(IO::Socket::IP->new(PeerAddr => "::1", PeerPort => $port, Timeout => 2) ? 1 : 0);
		}
		exit 3;
	' "$@" || rc=$?
	case "$rc" in
	0) return 1 ;;
	1) return 0 ;;
	*)
		echo "check-ports-free: the perl probe failed (status $rc)" >&2
		exit 2
		;;
	esac
}

# is_own <port>: succeed when a container of one of the --own projects
# publishes <port> on the host. `docker port` prints lines such as
# "6379/tcp -> 127.0.0.1:6379".
is_own() {
	local project ids id published
	for project in ${own[@]+"${own[@]}"}; do
		ids=$(docker ps -q --filter "label=com.docker.compose.project=$project" 2>/dev/null) || continue
		for id in $ids; do
			published=$(docker port "$id" 2>/dev/null) || continue
			if grep -Eq -- ":$1\$" <<<"$published"; then
				return 0
			fi
		done
	done
	return 1
}

own=()
pairs=()
while [ $# -gt 0 ]; do
	case "$1" in
	--own)
		[ $# -ge 2 ] || usage
		own+=("$2")
		shift 2
		;;
	[A-Za-z_]*=*)
		pairs+=("$1")
		shift
		;;
	*) usage ;;
	esac
done
[ ${#pairs[@]} -gt 0 ] || usage
command -v perl >/dev/null || {
	echo "check-ports-free: perl is required to test the ports" >&2
	exit 2
}

busy=0
seen=()
for pair in "${pairs[@]}"; do
	var="${pair%%=*}"
	spec="${pair#*=}"
	addr=127.0.0.1
	port="$spec"
	if [[ "$spec" == *:* ]]; then
		addr="${spec%:*}"
		port="${spec##*:}"
	fi
	case "$addr" in
	127.0.0.1 | 0.0.0.0) ;;
	*)
		echo "check-ports-free: $var=$spec: the address must be 127.0.0.1 or 0.0.0.0" >&2
		exit 2
		;;
	esac
	if ! [[ "$port" =~ ^[1-9][0-9]{0,4}$ ]] || [ "$port" -gt 65535 ]; then
		echo "check-ports-free: $var=$spec: '$port' is not a port in 1-65535" >&2
		exit 2
	fi
	for earlier in ${seen[@]+"${seen[@]}"}; do
		if [ "${earlier%%=*}" = "$port" ]; then
			busy=1
			echo "ERROR: port $port is set by both ${earlier#*=} and $var. Give them different ports." >&2
			continue 2
		fi
	done
	seen+=("$port=$var")
	taken=""
	if probe bind "$port" "$addr"; then
		taken="$addr"
	elif [ "$addr" = 0.0.0.0 ] && probe bind "$port" 127.0.0.1; then
		taken=127.0.0.1
	elif [ "$addr" = 0.0.0.0 ] && probe bind6 "$port"; then
		taken="[::]"
	elif probe connect6 "$port"; then
		taken="[::1]"
	fi
	if [ -n "$taken" ] && ! is_own "$port"; then
		busy=1
		echo "ERROR: port $port on $taken is in use. Set $var to move it. See who holds it: lsof -nP -iTCP:$port -sTCP:LISTEN" >&2
	fi
done

if [ "$busy" -ne 0 ]; then
	echo "No containers were started." >&2
	exit 1
fi
