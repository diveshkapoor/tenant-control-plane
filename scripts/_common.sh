# Shared helpers for the demo scripts. Sourced, not executed.
#
# Only curl and python3 are required -- no jq, so these run on a bare machine.

set -Eeuo pipefail

API_URL="${API_URL:-http://localhost:8080}"

BOLD=$'\033[1m'; DIM=$'\033[2m'; GREEN=$'\033[32m'; RED=$'\033[31m'; RESET=$'\033[0m'

step()  { printf '\n%s==> %s%s\n' "$BOLD" "$1" "$RESET"; }
note()  { printf '%s    %s%s\n' "$DIM" "$1" "$RESET"; }
good()  { printf '%s    %s%s\n' "$GREEN" "$1" "$RESET"; }
bad()   { printf '%s    %s%s\n' "$RED" "$1" "$RESET"; }

# Pretty-print JSON from stdin using only the standard library.
pretty() { python3 -m json.tool --indent 2; }

# Read one dotted path out of a JSON document on stdin.
#   echo "$body" | jsonpath status
jsonpath() {
  python3 -c '
import json, sys
value = json.load(sys.stdin)
for part in sys.argv[1].split("."):
    value = value[int(part)] if part.isdigit() else value[part]
print("" if value is None else value)
' "$1"
}

api() {
  local method="$1" path="$2" body="${3:-}"
  if [[ -n "$body" ]]; then
    curl -sS -X "$method" "$API_URL$path" -H 'content-type: application/json' -d "$body"
  else
    curl -sS -X "$method" "$API_URL$path"
  fi
}

require_api() {
  if ! curl -fsS "$API_URL/healthz" >/dev/null 2>&1; then
    bad "the control plane is not responding at $API_URL"
    note "start it first:  make up"
    exit 1
  fi
}

# Poll a tenant until it reaches a status, or give up.
#   await_status "$tenant_id" active 60
await_status() {
  local tenant_id="$1" expected="$2" attempts="${3:-60}" current=""
  for _ in $(seq 1 "$attempts"); do
    current="$(api GET "/v1/tenants/$tenant_id" | jsonpath status)"
    if [[ "$current" == "$expected" ]]; then
      good "tenant is $expected"
      return 0
    fi
    sleep 0.5
  done
  bad "tenant was still '$current' after $((attempts / 2))s, expected '$expected'"
  note "is the worker running?   docker compose ps worker"
  return 1
}

unique_slug() {
  # 3-28 chars, starts with a letter, ends alphanumeric.
  printf '%s-%s' "$1" "$(python3 -c 'import uuid;print(uuid.uuid4().hex[:8])')"
}
