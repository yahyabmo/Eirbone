#!/usr/bin/env bash
set -u

HOST="127.0.0.1"
PORT="1234"

PASS=0
FAIL=0

P1_FIFO="/tmp/tracker_p1_fifo.$$"
P2_FIFO="/tmp/tracker_p2_fifo.$$"

P1_OUT="/tmp/tracker_p1_out.$$"
P2_OUT="/tmp/tracker_p2_out.$$"

cleanup() {
    exec 3>&- 4>&- 2>/dev/null || true
    jobs -p | xargs -r kill 2>/dev/null || true
    rm -f "$P1_FIFO" "$P2_FIFO" "$P1_OUT" "$P2_OUT"
}
trap cleanup EXIT

expect_contains() {
    local name="$1"
    local got="$2"
    local expected="$3"

    echo "---- $name ----"
    echo "REPONSE:"
    echo "$got"

    if [[ "$got" == *"$expected"* ]]; then
        echo "OK"
        PASS=$((PASS + 1))
    else
        echo "ECHEC: attendu contient -> $expected"
        FAIL=$((FAIL + 1))
    fi
    echo
}

send_peer_cmd() {
    local peer_name="$1"
    local fd_num="$2"
    local out_file="$3"
    local cmd="$4"

    echo "========================================"
    echo "$peer_name ENVOIE:"
    echo "$cmd"
    echo "========================================"

    echo "$cmd" >&"$fd_num"
    sleep 1

    local reply=""
    if [[ -f "$out_file" ]]; then
        reply="$(cat "$out_file")"
        : > "$out_file"
    fi

    echo "$peer_name RECOIT:"
    echo "$reply"
    echo

    printf '%s' "$reply"
}

send_client_cmd() {
    local client_name="$1"
    local cmd="$2"

    echo "========================================"
    echo "$client_name ENVOIE:"
    echo "$cmd"
    echo "========================================"

    local reply
    reply="$(printf '%s\n' "$cmd" | nc -w 2 "$HOST" "$PORT" 2>/dev/null)"

    echo "$client_name RECOIT:"
    echo "$reply"
    echo

    printf '%s' "$reply"
}

if ! command -v nc >/dev/null 2>&1; then
    echo "Erreur: nc (netcat) n'est pas installe."
    exit 1
fi

mkfifo "$P1_FIFO" "$P2_FIFO"
: > "$P1_OUT"
: > "$P2_OUT"

# Ouvre 2 peers persistants
nc "$HOST" "$PORT" <"$P1_FIFO" >"$P1_OUT" &
P1_PID=$!

nc "$HOST" "$PORT" <"$P2_FIFO" >"$P2_OUT" &
P2_PID=$!

# Garde les FIFO ouvertes
exec 3>"$P1_FIFO"
exec 4>"$P2_FIFO"

sleep 1

ANN1='announce listen 2222 seed [file_a.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966] leech []'
ANN2='announce listen 3333 seed [file_b.dat 3145728 1024 330a57722ec8b0bf09669a2b35f88e9e] leech [8905e92afeb80fc7722ec89eb0bf0966]'

P1_REPLY="$(send_peer_cmd "PEER1" 3 "$P1_OUT" "$ANN1")"
expect_contains "announce peer 1" "$P1_REPLY" "ok"

P2_REPLY="$(send_peer_cmd "PEER2" 4 "$P2_OUT" "$ANN2")"
expect_contains "announce peer 2" "$P2_REPLY" "ok"

LOOK_ALL="$(send_client_cmd "CLIENT" 'look []')"
expect_contains "look [] contient file_a" "$LOOK_ALL" "file_a.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966"
expect_contains "look [] contient file_b" "$LOOK_ALL" "file_b.dat 3145728 1024 330a57722ec8b0bf09669a2b35f88e9e"

LOOK_ONE="$(send_client_cmd "CLIENT" 'look [filename=file_a.dat]')"
expect_contains "look filename=file_a.dat" "$LOOK_ONE" "file_a.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966"

GETFILE="$(send_client_cmd "CLIENT" 'getfile 8905e92afeb80fc7722ec89eb0bf0966')"
expect_contains "getfile contient peer 2222" "$GETFILE" "127.0.0.1:2222"
expect_contains "getfile contient peer 3333" "$GETFILE" "127.0.0.1:3333"

BAD="$(send_client_cmd "CLIENT" 'announce listen 0 seed [] leech []')"
expect_contains "announce mal formate" "$BAD" "error bad_format"

echo "========================================"
echo "TOTAL PASS = $PASS"
echo "TOTAL FAIL = $FAIL"
echo "========================================"

if [ "$FAIL" -ne 0 ]; then
    exit 1
fi
exit 0
