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

# --- git init / commit ------------------------------------------
[ -d .git ] || run git init -b main
# Detached HEAD guard (v1.2.0): bundle checkouts land detached;
# committing there loses the commit from main. Force onto main.
if [ -d .git ]; then
  BRANCH="$(git symbolic-ref --short -q HEAD || echo DETACHED)"
  if [ "$BRANCH" != "main" ]; then
    echo "note: on '$BRANCH', switching to main (checkout -B main)"
    run git checkout -B main
  fi
fi
run git add . ':(exclude)erl_crash.dump' ':(exclude)*.dump'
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
if [ -d .git ] && git rev-parse "$TAG" >/dev/null 2>&1; then
  echo "tag $TAG exists locally"
else
  run git tag -a "$TAG" -m "nestd $VSN"
fi
run git push origin "$TAG"

if [ $DRY -eq 1 ]; then
  echo "DRY-RUN done: nothing changed."
else
  echo "pushed. Release workflow runs on tag $TAG:"
  echo "  gh run watch"
  echo "  gh release view $TAG"
fi
