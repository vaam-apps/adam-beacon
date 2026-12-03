# Shared by the tools/ci/ scripts: the repository root and small helpers. Sourced, not run.

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

export CARGO_TERM_COLOR="${CARGO_TERM_COLOR:-always}"

# A titled, foldable section: a group in the Actions log, a heading in a terminal.
step() {
  if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::endgroup::"; echo "::group::$*"; else printf '\n\033[1m==> %s\033[0m\n' "$*"; fi
}

# Fails with how to get a missing tool.
need() {
  local tool=$1 hint=$2
  command -v "$tool" >/dev/null 2>&1 && return 0
  echo "missing: $tool. $hint" >&2
  exit 1
}
