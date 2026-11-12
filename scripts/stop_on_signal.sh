#! /bin/bash
# Sourced by the long-running scripts so `docker stop` ends them within seconds.
#
# A bash running as a container's PID 1 ignores SIGTERM unless it traps it, and it runs a
# trap only after its foreground child exits. So the long-running command runs in the
# background under run_stoppable and the script waits for it. On SIGTERM/SIGINT the child
# gets SIGINT -- psql cancels the running statement (its transaction rolls back) and exits
# -- and the script exits with STOP_EXIT_STATUS, which the caller sets before sourcing.
#
# A non-interactive bash starts background commands with SIGINT ignored; psql installs
# its own SIGINT handler, so it is cancelled anyway, but a command that does not (e.g.
# sleep) is not interrupted by run_stoppable.

STOP_EXIT_STATUS=${STOP_EXIT_STATUS:-0}
_stop_requested=""
_stoppable_pid=""

_on_stop_signal () {
  _stop_requested=1
  if [ -n "$_stoppable_pid" ]; then
    echo "Stop requested: cancelling the running command..."
    kill -INT "$_stoppable_pid" 2>/dev/null || true
  else
    echo "Stop requested."
    exit "$STOP_EXIT_STATUS"
  fi
}
trap _on_stop_signal TERM INT

# run_stoppable CMD [ARG]... : runs CMD and returns its exit status; exits the script with
# STOP_EXIT_STATUS instead when a stop was requested while it ran.
run_stoppable () {
  local rc=0
  "$@" &
  _stoppable_pid=$!
  wait "$_stoppable_pid" || rc=$?
  # a trapped signal makes wait return before the child has exited
  while kill -0 "$_stoppable_pid" 2>/dev/null; do
    rc=0
    wait "$_stoppable_pid" || rc=$?
  done
  _stoppable_pid=""
  if [ -n "$_stop_requested" ]; then
    echo "Stopped (command exit status ${rc})."
    exit "$STOP_EXIT_STATUS"
  fi
  return "$rc"
}
