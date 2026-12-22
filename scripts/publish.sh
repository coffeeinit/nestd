#!/usr/bin/env bash
# Publish nestd to GitHub + cut the release, one command:
#   bash scripts/publish.sh              # real: repo+push+tag
#   bash scripts/publish.sh --dry-run    # print plan, change nothing
# Options: --repo owner/name (default coffeeinit/nestd)
#          --private           (default public)
#          --tag vX.Y.Z        (default v<vsn from nestd.app.src>)
#          --message "..."     (commit message)
# Tag push triggers .github/workflows/release.yml, which tests
# and creates the GitHub Release with zip + sha256.
# Safe checks: tools present, gh authed, tag matches vsn,
# existing remote/tag never overwritten.
set -euo pipefail
cd "$(dirname "$0")/.."

DRY=0; REPO="coffeeinit/nestd"; VIS="--public"; TAG=""; MSG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY=1 ;;
    --repo) REPO="$2"; shift ;;
    --private) VIS="--private" ;;
    --tag) TAG="$2"; shift ;;
    --message) MSG="$2"; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done

VSN="$(sed -n 's/.*{vsn, "\([^"]*\)"}.*/\1/p' src/nestd.app.src)"
[ -n "$TAG" ] || TAG="v$VSN"
[ -n "$MSG" ] || MSG="nestd $VSN"

run() {
  if [ $DRY -eq 1 ]; then echo "DRY-RUN: $*"; else echo "+ $*"; "$@"; fi
}
die() { echo "ERROR: $*" >&2; exit 1; }

# --- safe checks -------------------------------------------------
[ "$TAG" = "v$VSN" ] || die "tag $TAG != v$VSN (vsn in src/nestd.app.src)"
command -v git >/dev/null || die "git not installed"
if [ $DRY -eq 0 ]; then
  command -v gh >/dev/null || die "gh not installed (apt install gh)"
  gh auth status >/dev/null 2>&1 || die "gh not authed: run gh auth login"
fi
if [ -d .git ] && git remote get-url origin >/dev/null 2>&1; then
  ORIGIN="$(git remote get-url origin)"
  case "$ORIGIN" in
    *"$REPO"*) : ;;
    *) die "origin is $ORIGIN, not $REPO; refusing to overwrite" ;;
  esac
fi
if [ -d .git ] && git rev-parse "$TAG" >/dev/null 2>&1; then
  echo "note: local tag $TAG already exists, will not recreate"
fi

echo "repo=$REPO visibility=$VIS tag=$TAG dry_run=$DRY"

# --- code-mode gate: full run-all must be green first -------
# Refuse before commit/push/tag if any check fails. No skip.
if [ $DRY -eq 1 ]; then
  echo "DRY-RUN: python3 scripts/run-all.py (gate, must exit 0)"
else
  echo "== gate: python3 scripts/run-all.py =="
  python3 scripts/run-all.py || die "run-all not green; refusing to publish"
fi

# --- git init / commit ------------------------------------------
[ -d .git ] || run git init -b main
# Refuse non-main (incl. detached HEAD): never silently move
# HEAD or commit a release from the wrong branch.
if [ -d .git ]; then
  BRANCH="$(git symbolic-ref --short -q HEAD || echo DETACHED)"
  [ "$BRANCH" = "main" ] || die "on branch '$BRANCH', not main; refusing to publish"
fi
# Allowlist staging only: secrets/runtime artifacts can never be
# committed by publish (also covered by .gitignore).
ALLOW=(src test scripts bench bin assets docs deploy .github
       Makefile README.md CHANGELOG.md CONTEXT.md BUGS.md
       COMPARISON.md PARITY.md BENCHMARK.md BENCHMARK-CMDS.md
       EXTRAS.md FUTURE.md ISSUES.md RELEASE.md SOAK.md LICENSE
       Dockerfile docker-compose.yml nestd.yml.example
       .gitignore .dockerignore rebar.config)
run git add -- "${ALLOW[@]}"
if [ $DRY -eq 0 ]; then
  DIRTY="$(git status --porcelain --untracked-files=normal | grep -v '^.. ' || true)"
  UNSTAGED="$(git diff --name-only)"
  UNTRACKED="$(git ls-files --others --exclude-standard)"
  if [ -n "$UNSTAGED" ] || [ -n "$UNTRACKED" ]; then
    echo "unstaged: $UNSTAGED" >&2
    echo "untracked (not allowlisted/ignored): $UNTRACKED" >&2
    die "dirty tree outside allowlist; clean or extend ALLOW deliberately"
  fi
fi
if [ $DRY -eq 1 ]; then
  echo "DRY-RUN: git commit -m \"$MSG\" (if changes staged)"
elif ! git diff --cached --quiet; then
  git commit -m "$MSG"
else
  echo "nothing new to commit"
fi

# --- repo create / push -----------------------------------------
if [ -d .git ] && git remote get-url origin >/dev/null 2>&1; then
  run git push -u origin main
else
  run gh repo create "$REPO" "$VIS" --source=. --remote=origin --push
fi

# --- tag + release ----------------------------------------------
# Existing local/remote tag must point at HEAD exactly.
if [ -d .git ] && git rev-parse "$TAG" >/dev/null 2>&1; then
  TAG_SHA="$(git rev-list -n 1 "$TAG")"
  HEAD_SHA="$(git rev-parse HEAD)"
  [ "$TAG_SHA" = "$HEAD_SHA" ] || die "local tag $TAG at $TAG_SHA != HEAD $HEAD_SHA"
  echo "tag $TAG exists locally at HEAD"
else
  run git tag -a "$TAG" -m "nestd $VSN"
fi
if [ $DRY -eq 0 ] && git remote get-url origin >/dev/null 2>&1; then
  REMOTE_TAG="$(git ls-remote --tags origin "refs/tags/$TAG^{}" | awk '{print $1}')"
  if [ -n "$REMOTE_TAG" ] && [ "$REMOTE_TAG" != "$(git rev-parse HEAD)" ]; then
    die "remote tag $TAG at $REMOTE_TAG != HEAD; refusing to move it"
  fi
fi
run git push origin "$TAG"

if [ $DRY -eq 1 ]; then
  echo "DRY-RUN done: nothing changed."
else
  echo "pushed. Release workflow runs on tag $TAG:"
  echo "  gh run watch"
  echo "  gh release view $TAG"
fi
