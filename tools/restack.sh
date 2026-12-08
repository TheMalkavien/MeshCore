#!/usr/bin/env bash
#
# Maintains the patch stack this fork carries on top of upstream, and regenerates
# the integration branch from it.
#
#   ./tools/restack.sh check       what would move, and whether the merge still applies cleanly
#   ./tools/restack.sh sync        fast-forward the local mirror branch (dev) to upstream
#   ./tools/restack.sh rebase      sync, then restack every branch onto its parent
#   ./tools/restack.sh integrate   regenerate the integration branch from the stack
#                                  (--continue / --abort after a merge conflict)
#   ./tools/restack.sh push        force-push the whole set to origin, plus dev (asks first)
#   ./tools/restack.sh all         rebase, then integrate - never push
#   ./tools/restack.sh order       print the merge order, one per line (used by CI)
#
# The integration branch is REGENERATED, never merged into incrementally: its
# history is disposable, the branches are the source of truth. Dropping a feature
# means deleting one line from MERGE_ORDER below.
#
# rerere replays conflict resolutions you have already made. It replays them
# faithfully, including wrong ones - so a clean run proves nothing until the
# firmware actually builds. 'check' and 'integrate' never touch your branches.

set -euo pipefail

# This script switches branches while it runs, and it does not exist on every
# branch. Re-exec from a copy outside the working tree so bash cannot have the
# file pulled out from under it mid-run.
if [ -z "${RESTACK_DETACHED:-}" ]; then
  _copy=$(mktemp); cat "$0" > "$_copy"
  RESTACK_DETACHED=1 RESTACK_COPY="$_copy" exec bash "$_copy" "$@"
fi

# Removes what a run leaves behind, however it ends: the copy it runs from, and
# the scratch worktree 'check' merges in.
_check_worktree=""
_cleanup() {
  [ -z "$_check_worktree" ] || git worktree remove --force "$_check_worktree" 2>/dev/null || true
  [ -z "${RESTACK_COPY:-}" ] || rm -f "$RESTACK_COPY" 2>/dev/null || true
}
trap _cleanup EXIT

BASE=upstream/dev

# Local branch kept as a plain mirror of $BASE. The stack never uses it - it
# rebases straight onto $BASE - but branches started from it (sensor_tracker,
# the espnow ones) inherit whatever it was left at. It only ever fast-forwards:
# a mirror that has diverged has commits on it that belong on a feature branch.
MIRROR=dev

# The branch 'integrate' rewrites. Override to rehearse without touching the real
# one:  INTEGRATION=patch_public_test ./tools/restack.sh integrate
INTEGRATION=${INTEGRATION:-patch_public}

# branch : its IMMEDIATE parent. Parents must come before their children.
#
# Immediate, not the root of the chain: each branch is replayed with
# 'git rebase --onto <parent> <old base> <branch>', so only the commits that
# branch actually owns move. That is correct in both cases - upstream moved, or
# you amended a branch in the middle of a chain. Naming the root instead would
# replay the whole chain and silently drop an amendment made to a link above.
# See do_rebase() for why the old bases must be captured before anything moves.
STACK=(
  "feature/core-enhancements    : $BASE"
  # Activity/deadline reporting, calibration and IRQ hooks are shared with RXPS
  # and RP2040 in core-enhancements. LBT owns only the dispatch policy above them.
  "feature/lbt-collision-avoidance : feature/core-enhancements"
  "feature/repeater-ping        : feature/core-enhancements"
  "feature/repeater-flood-retry : feature/repeater-ping"
  # trace reuses ping's async CLI path and edits the same repeater files as flood
  # retry; chaining it here keeps those two from conflicting when merged.
  "feature/repeater-trace       : feature/repeater-flood-retry"
  "feature/rp2040-lowpower      : feature/core-enhancements"
  "feature/rxps-v2             : feature/core-enhancements"
  # ESP32 automatic light sleep (Heltec V4/V3 _idf envs). Sits on RXPS: it relies
  # on its radio wrappers, sleep hook and TCXO delay setting.
  "feature/esp32-lightsleep    : feature/rxps-v2"
  "feature/lora-ota             : feature/rp2040-lowpower"
  "tools/companion-tools        : feature/core-enhancements"
  "packaging/mlk-defaults       : feature/core-enhancements"
)

# Merge order into the integration branch. Order matters: the two chains must go
# in dependency order, and packaging stays last so its distribution defaults win.
# Merge shared interfaces before their consumers. No integration-only conflict
# resolution or local rerere cache is needed to reconstruct the stack in CI.
MERGE_ORDER=(
  feature/core-enhancements
  feature/lbt-collision-avoidance
  feature/repeater-ping
  feature/repeater-flood-retry
  feature/repeater-trace
  feature/rp2040-lowpower
  feature/lora-ota
  feature/rxps-v2
  feature/esp32-lightsleep
  tools/companion-tools
  packaging/mlk-defaults
)

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
ok()   { printf '  \033[32m%-34s %s\033[0m\n' "$1" "${2:-ok}"; }
bad()  { printf '  \033[31m%-34s %s\033[0m\n' "$1" "${2:-FAILED}"; }

require_clean_tree() {
  if ! git diff --quiet || ! git diff --cached --quiet; then
    echo "working tree has uncommitted changes - commit or stash first" >&2
    exit 1
  fi
}

branch_of() { echo "${1%%:*}" | xargs; }
parent_of() { echo "${1##*:}" | xargs; }

# Asks unless RESTACK_YES is set. Reads /dev/tty when there is one (a task runner
# does not always give you one), else stdin.
confirm() {
  [ -n "${RESTACK_YES:-}" ] && return 0
  printf '  %s [y/N] ' "$1"
  local answer=""
  # Prefer the terminal, so a piped stdin cannot answer for you. Falling back to
  # stdin covers task runners that give no tty. Anything but an explicit yes -
  # empty line, EOF, no input at all - aborts.
  # 2>/dev/null comes first on purpose: redirections apply left to right, so it
  # has to be in place before the /dev/tty open is attempted, or the failure
  # message escapes to the real stderr.
  if ! read -r answer 2>/dev/null </dev/tty; then
    read -r answer 2>/dev/null || answer=""
  fi
  case "$answer" in [yY]*) return 0 ;; *) echo "  aborted"; exit 1 ;; esac
}

# Prints the worktree that has <branch> checked out, if it is not this one.
worktree_of() {
  local here owner
  here=$(git rev-parse --show-toplevel)
  owner=$(git worktree list --porcelain | awk -v ref="branch refs/heads/$1" '
    /^worktree / { wt = substr($0, 10) }
    $0 == ref    { print wt }')
  [ "$owner" = "$here" ] || echo "$owner"
}

# Fast-forwards $MIRROR to $BASE. Expects $BASE to be freshly fetched. Refuses,
# before anything moves, when the mirror has commits upstream does not.
do_sync() {
  say "mirror $MIRROR"
  if ! git rev-parse --verify --quiet "$MIRROR" >/dev/null; then
    git branch --quiet --no-track "$MIRROR" "$BASE"
    ok "$MIRROR" "created at $(git rev-parse --short $BASE)"
    return 0
  fi
  local old behind
  old=$(git rev-parse --short "$MIRROR")
  if ! git merge-base --is-ancestor "$MIRROR" "$BASE"; then
    bad "$MIRROR" "has $(git rev-list --count "$BASE..$MIRROR") commit(s) not in $BASE"
    echo "  $MIRROR is a mirror; move those commits to a feature branch, then:"
    echo "    git branch -f $MIRROR $BASE"
    exit 1
  fi
  behind=$(git rev-list --count "$MIRROR..$BASE")
  if [ "$behind" -eq 0 ]; then
    ok "$MIRROR" "up to date"
    return 0
  fi
  local owner
  owner=$(worktree_of "$MIRROR")
  if [ -z "$owner" ] && [ "$(git symbolic-ref --quiet --short HEAD)" = "$MIRROR" ]; then
    owner=$(git rev-parse --show-toplevel)
  fi
  if [ -n "$owner" ]; then
    # Checked out somewhere: move it there, so that worktree's files follow.
    git -C "$owner" merge --quiet --ff-only "$BASE"
  else
    git branch --quiet -f "$MIRROR" "$BASE"
  fi
  ok "$MIRROR" "$old -> $(git rev-parse --short "$MIRROR") (+$behind)"
}

# Saves the given branches under refs/restack/backup/<stamp>/, so a run that goes
# wrong can be undone without digging through the reflog. Refs, not branches:
# they stay out of 'git branch' and are never pushed. The oldest sets are pruned.
backup_refs() {
  local stamp b
  stamp=$(date +%Y%m%d-%H%M%S)
  say "backup of the current tips: refs/restack/backup/$stamp/"
  for b in "$@"; do
    git rev-parse --verify --quiet "$b" >/dev/null || continue
    git update-ref "refs/restack/backup/$stamp/$b" "$b"
    printf '  %-34s %s\n' "$b" "$(git rev-parse --short "$b")"
  done
  echo "  restore one with: git branch -f <branch> refs/restack/backup/$stamp/<branch>"
  echo "  (for a branch checked out somewhere: git reset --hard <that ref>, in its worktree)"

  local keep=${RESTACK_KEEP_BACKUPS:-10} old
  git for-each-ref --format='%(refname)' refs/restack/backup | cut -d/ -f4 | sort -u |
    head -n -"$keep" | while read -r old; do
      git for-each-ref --format='delete %(refname)' "refs/restack/backup/$old/" | git update-ref --stdin
    done
}

# refs/restack/base/<branch> remembers the commit a branch's own commits start
# from: its parent's tip, as of the last time this script placed it. It is what
# lets a run be repeated after it stopped half-way, and what catches a parent
# amended since - two cases where 'git merge-base <parent> <branch>' falls back
# below the parent's old tip and would replay the parent's commits onto the child.
base_ref() { echo "refs/restack/base/$1"; }

# Prints the commit <branch>'s own commits start from. Of the remembered base and
# the plain merge base, takes whichever is still in the branch's history and
# leaves it the fewest commits: the remembered one wins when the parent has moved
# away, the merge base wins when the branch was re-placed by hand.
find_old_base() {
  local b=$1 p=$2 best="" best_n=0 c n
  for c in "$(git merge-base "$p" "$b")" \
           "$(git rev-parse --verify --quiet "$(base_ref "$b")^{commit}" || true)"; do
    [ -n "$c" ] || continue
    git merge-base --is-ancestor "$c" "$b" || continue
    n=$(git rev-list --count "$c..$b")
    if [ -z "$best" ] || [ "$n" -lt "$best_n" ]; then best=$c; best_n=$n; fi
  done
  echo "$best"
}

# True when <dir> has a rebase stopped half-way.
in_rebase() {
  [ -d "$(git -C "$1" rev-parse --path-format=absolute --git-path rebase-merge)" ] ||
  [ -d "$(git -C "$1" rev-parse --path-format=absolute --git-path rebase-apply)" ]
}

# A branch owns a fixed number of commits above its parent. A restack replays them;
# it must never change that count. When it does, commits from a parent have been
# duplicated onto the child - which compiles into duplicate declarations, or
# surfaces later as a merge conflict that makes no sense. Cheap to check, and the
# only reliable way to catch it early.
count_own_commits() {
  local entry b p
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry"); p=$(parent_of "$entry")
    printf '%s %s\n' "$b" "$(git rev-list --count "$p..$b")"
  done
}

do_rebase() {
  require_clean_tree
  local here orig entry b p owner
  here=$(git rev-parse --show-toplevel)
  orig=$(git symbolic-ref --quiet --short HEAD || git rev-parse HEAD)

  # A branch checked out in another worktree is rebased over there - git refuses
  # to move it from here. Check every tree involved before anything moves.
  if in_rebase "$here"; then
    echo "a rebase is still in progress here - finish it (git rebase --continue) or abort it first" >&2
    exit 1
  fi
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry"); owner=$(worktree_of "$b")
    [ -n "$owner" ] || continue
    if in_rebase "$owner"; then
      echo "$b: a rebase is still in progress in $owner - finish or abort it first" >&2
      exit 1
    fi
    if ! git -C "$owner" diff --quiet || ! git -C "$owner" diff --cached --quiet; then
      echo "$b is checked out in $owner, which has uncommitted changes" >&2
      echo "commit or stash them there first" >&2
      exit 1
    fi
  done

  backup_refs "${MERGE_ORDER[@]}"
  git fetch upstream --quiet
  do_sync

  # Every old base is computed BEFORE anything moves. This is the whole trick:
  # once a parent has been rebased, 'git rebase <parent> <branch>' picks a merge
  # base that is no longer the parent's previous tip - it falls back further down
  # - and silently replays the PARENT's commits a second time on top of the
  # already-rebased parent. Capturing the bases up front and rebasing with
  # --onto replays only the commits each branch actually owns.
  #
  # They are also written to refs/restack/base/ before anything moves, so that a
  # run interrupted by a conflict can simply be started again: the branches it
  # had not reached yet still find their real base there.
  local -A old_base
  local before=""
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry"); p=$(parent_of "$entry")
    old_base[$b]=$(find_old_base "$b" "$p")
    before+="$b $(git rev-list --count "${old_base[$b]}..$b")"$'\n'
  done
  before=${before%$'\n'}
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry")
    git update-ref "$(base_ref "$b")" "${old_base[$b]}"
  done

  say "restacking onto $(git rev-parse --short $BASE)"
  local log dir own rc
  log=$(mktemp)
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry"); p=$(parent_of "$entry")
    own=$(git rev-list --count "${old_base[$b]}..$b")
    if [ "$(git rev-parse "${old_base[$b]}")" = "$(git rev-parse "$p")" ]; then
      ok "$b" "already on $p ($own own)"
      continue
    fi
    # Both settings are forced off regardless of local config:
    #  - rerere.autoupdate would stage a replayed resolution and let the rebase
    #    carry on silently, which is how a stale one gets in.
    #  - rebase.updateRefs would move OTHER branches that happen to point inside
    #    the replayed range. This script places every branch explicitly with
    #    --onto; letting git also move them implicitly is how sibling branches
    #    end up carrying each other's commits.
    owner=$(worktree_of "$b"); dir=${owner:-$here}
    if [ -n "$owner" ]; then
      # HEAD is $b over there, so the branch argument is left out.
      git -C "$owner" -c rerere.autoupdate=false -c rebase.updateRefs=false \
          rebase --onto "$p" "${old_base[$b]}" >"$log" 2>&1 && rc=0 || rc=$?
    else
      git -c rerere.autoupdate=false -c rebase.updateRefs=false \
          rebase --onto "$p" "${old_base[$b]}" "$b" >"$log" 2>&1 && rc=0 || rc=$?
    fi
    if [ "$rc" -eq 0 ]; then
      git update-ref "$(base_ref "$b")" "$(git rev-parse "$p")"
      ok "$b" "onto $p ($own own)${owner:+ - in $owner}"
    elif in_rebase "$dir"; then
      bad "$b" "conflict"
      git -C "$dir" status --short | grep -E '^(UU|AA|DU|UD)' || true
      echo
      echo "  In $dir:"
      echo "    resolve, 'git add', 'git rebase --continue' - then run 'restack.sh rebase' again."
      echo "    The branches after this one are untouched and pick up from where it stopped."
      echo "    To give up on this branch instead: git rebase --abort"
      rm -f "$log"
      exit 1
    else
      # Not a conflict: git refused to start. Say why, rather than guess.
      bad "$b" "git refused to rebase"
      sed 's/^/    /' "$log"
      rm -f "$log"
      exit 1
    fi
  done
  rm -f "$log"
  # Leave this worktree where it was, not on whichever branch was replayed last.
  git checkout --quiet "$orig"

  local after
  after=$(count_own_commits)
  if [ "$before" != "$after" ]; then
    say "BROKEN: a branch changed how many commits it owns"
    join -j 1 <(echo "$before") <(echo "$after") | while read -r b n1 n2; do
      [ "$n1" = "$n2" ] || printf '  %-34s %s -> %s commits\n' "$b" "$n1" "$n2"
    done
    echo
    echo "  A restack replays a branch's own commits; it never changes their number."
    echo "  A parent's commits have been duplicated onto a child. Do NOT integrate."
    echo "  Recover from the backup refs printed above, then check 'git config rebase.updateRefs'."
    exit 1
  fi
}

# Rebuilds the integration branch on a detached HEAD, so a failure leaves the real
# branch untouched.
#
# A conflict stops it in the middle of a merge, on that detached HEAD. Starting
# over would hit the same conflict again, so the run is resumable instead:
#   integrate --continue   after resolving and committing the merge
#   integrate --abort      drop the half-built result and go back
# The state lives in this worktree's git dir, next to a copy of this script -
# tools/restack.sh does not exist in the half-merged tree until the last merge.
do_integrate() {
  local mode=${1:-} state script
  state=$(git rev-parse --path-format=absolute --git-path restack-integrate)
  script=$(git rev-parse --path-format=absolute --git-path restack.sh)

  if [ "$mode" = "--abort" ]; then
    [ -f "$state" ] || { echo "no interrupted integrate in this worktree" >&2; exit 1; }
    ! git rev-parse --verify --quiet MERGE_HEAD >/dev/null || git merge --abort
    require_clean_tree
    git checkout --quiet "$(sed -n 1p "$state")"
    rm -f "$state" "$script"
    echo "  integrate dropped; $INTEGRATION was never touched"
    return 0
  fi

  if [ "$mode" = "--continue" ]; then
    [ -f "$state" ] || { echo "no interrupted integrate in this worktree" >&2; exit 1; }
    if git rev-parse --verify --quiet MERGE_HEAD >/dev/null; then
      echo "the merge is not finished - resolve, 'git add', 'git commit', then --continue" >&2
      exit 1
    fi
    if git symbolic-ref --quiet HEAD >/dev/null ||
       ! git merge-base --is-ancestor "$(sed -n 2p "$state")" HEAD; then
      echo "HEAD is no longer the half-built integration - use 'integrate --abort' and start over" >&2
      exit 1
    fi
  elif [ -f "$state" ]; then
    echo "an earlier integrate stopped on a conflict in this worktree." >&2
    echo "  bash \"$script\" integrate --continue    (after resolving and committing)" >&2
    echo "  bash \"$script\" integrate --abort       (to drop it)" >&2
    exit 1
  fi
  require_clean_tree

  if [ "$mode" != "--continue" ] && git rev-parse --verify --quiet "$INTEGRATION" >/dev/null; then
    say "about to REWRITE $INTEGRATION"
    printf '  %s is at %s (%s)\n' "$INTEGRATION" \
      "$(git rev-parse --short "$INTEGRATION")" \
      "$(git log -1 --format=%s "$INTEGRATION" | cut -c1-60)"
    confirm "continue?"
  fi
  # git refuses to move a branch checked out in another worktree from here, so
  # when one owns it, the result is checked out over there instead - which also
  # keeps that worktree's files in step. That needs its tree clean too.
  local owner orig
  owner=$(worktree_of "$INTEGRATION")
  if [ -n "$owner" ] && { ! git -C "$owner" diff --quiet || ! git -C "$owner" diff --cached --quiet; }; then
    echo "$INTEGRATION is checked out in $owner, which has uncommitted changes" >&2
    echo "commit or stash them there first" >&2
    exit 1
  fi
  if [ "$mode" = "--continue" ]; then
    orig=$(sed -n 1p "$state")
    say "resuming the merge of ${#MERGE_ORDER[@]} branches"
  else
    orig=$(git symbolic-ref --quiet --short HEAD || git rev-parse HEAD)
    # The stack is merged as it stands. If the base has moved since the last
    # 'rebase' (a 'check' fetches too), say so: the result is still a valid
    # merge, but not the one a restack would give.
    if ! git merge-base --is-ancestor "$BASE" "${MERGE_ORDER[0]}"; then
      echo "  NOTE: ${MERGE_ORDER[0]} is not on the current $BASE - run 'rebase' first for a restacked result."
    fi
    # Build on a detached HEAD: a named scratch branch, left behind by an
    # interrupted run, would block every later one.
    git checkout --quiet --detach "$BASE"
    say "merging ${#MERGE_ORDER[@]} branches onto $(git rev-parse --short $BASE)"
  fi

  for b in "${MERGE_ORDER[@]}"; do
    if git merge-base --is-ancestor "$b" HEAD; then
      ok "$b" "already merged"
    elif git -c rerere.autoupdate=false merge --no-edit --no-ff "$b" >/dev/null 2>&1; then
      ok "$b"
    else
      bad "$b" "conflict"
      git diff --diff-filter=U --name-only | sed 's/^/    /'
      printf '%s\n%s\n' "$orig" "$(git rev-parse "$BASE")" > "$state"
      cat "$0" > "$script"
      echo
      echo "  $INTEGRATION is untouched. This worktree is left in the middle of the merge."
      echo "  Resolve, 'git add', 'git commit', then:"
      echo "    bash \"$script\" integrate --continue"
      echo "  or drop it (and fix the branch instead):"
      echo "    bash \"$script\" integrate --abort"
      exit 1
    fi
  done
  rm -f "$state" "$script"

  local result
  result=$(git rev-parse HEAD)
  backup_refs "$INTEGRATION"
  if [ -n "$owner" ]; then
    git -C "$owner" checkout --quiet -B "$INTEGRATION" "$result"
    git checkout --quiet "$orig"
    echo "  (checked out in $owner)"
  else
    git checkout --quiet -B "$INTEGRATION"
  fi
  say "$INTEGRATION regenerated at $(git rev-parse --short "$result")"
  echo "  NOTE: this rewrites $INTEGRATION. Branches that descend from it"
  echo "        (mqtt_espnow_multibridge, HTv4LowPower, ...) need re-basing too."
  echo "  NOTE: nothing is pushed, and nothing is built. Build before you trust it."
}

# Publishes the whole set. Deliberately NOT part of 'all': a push is the one step
# that cannot be undone for anyone who has already pulled, and it only makes sense
# once the integration has been built - which this cannot know.
do_push() {
  require_clean_tree
  git fetch origin --quiet

  local refs=("${MERGE_ORDER[@]}" "$INTEGRATION")
  local changed=0 b local_sha remote_sha

  say "to push to origin"
  for b in "${refs[@]}"; do
    local_sha=$(git rev-parse --short "$b")
    if git rev-parse --verify --quiet "origin/$b" >/dev/null; then
      remote_sha=$(git rev-parse --short "origin/$b")
    else
      remote_sha=""
    fi
    if [ -z "$remote_sha" ]; then
      printf '  %-34s %s  (new branch)\n' "$b" "$local_sha"; changed=1
    elif [ "$local_sha" = "$remote_sha" ]; then
      printf '  %-34s %s  unchanged\n' "$b" "$local_sha"
    else
      printf '  %-34s %s -> %s  (force)\n' "$b" "$remote_sha" "$local_sha"; changed=1
    fi
  done

  # The mirror is pushed separately and never forced: if origin's copy is not an
  # ancestor of it, something was committed there and the push should fail.
  local push_mirror=0 mirror_remote=""
  if git rev-parse --verify --quiet "$MIRROR" >/dev/null; then
    git rev-parse --verify --quiet "origin/$MIRROR" >/dev/null && mirror_remote=$(git rev-parse --short "origin/$MIRROR")
    local_sha=$(git rev-parse --short "$MIRROR")
    if [ "$local_sha" = "$mirror_remote" ]; then
      printf '  %-34s %s  unchanged\n' "$MIRROR" "$local_sha"
    else
      printf '  %-34s %s -> %s  (fast-forward)\n' "$MIRROR" "${mirror_remote:-new}" "$local_sha"
      push_mirror=1
    fi
  fi

  if [ "$changed" -eq 0 ] && [ "$push_mirror" -eq 0 ]; then
    echo
    echo "  nothing to push"
    return 0
  fi
  if [ "$changed" -eq 0 ]; then
    confirm "push $MIRROR?"
    git push origin "$MIRROR"
    return 0
  fi

  echo
  echo "  This rewrites published history. Anyone who cloned needs a reset, not a pull."
  echo "  It also cannot tell whether you have BUILT the integration. If you have not, stop."
  echo
  confirm "push?"
  # --force-with-lease alone protects nothing here: the fetch above has just
  # moved origin/* to whatever is on the remote, so the lease always holds.
  # --force-if-includes adds the real test - the remote tip must be something
  # this clone has already had in the branch (its reflog), i.e. a commit pushed
  # from another machine and never integrated here makes the push fail.
  # --atomic: all of the set or none, never a half-published stack.
  git push --atomic --force-with-lease --force-if-includes origin "${refs[@]}"
  [ "$push_mirror" -eq 0 ] || git push origin "$MIRROR"
}

# Read-only: does each branch still apply, and does the whole set still merge?
do_check() {
  git fetch upstream --quiet
  say "behind $BASE"
  if git rev-parse --verify --quiet "$MIRROR" >/dev/null; then
    printf '  %-34s %s commits%s\n' "$MIRROR (mirror)" "$(git rev-list --count "$MIRROR..$BASE")" \
      "$(git merge-base --is-ancestor "$MIRROR" "$BASE" || echo ' - DIVERGED, sync will refuse')"
  fi
  for b in "${MERGE_ORDER[@]}"; do
    printf '  %-34s %s commits\n' "$b" "$(git rev-list --count "$b..$BASE")"
  done

  say "merge dry-run onto $(git rev-parse --short $BASE)"
  local worktree
  worktree=$(mktemp -d)
  git worktree add --quiet --detach "$worktree" "$BASE"
  _check_worktree=$worktree   # removed by the EXIT trap, also on Ctrl-C
  (
    cd "$worktree"
    for b in "${MERGE_ORDER[@]}"; do
      # Same rerere setting as 'integrate', so both stop at the same place.
      if git -c rerere.autoupdate=false merge --no-edit --no-ff "$b" >/dev/null 2>&1; then
        ok "$b"
      else
        bad "$b" "would conflict"
        git diff --diff-filter=U --name-only | sed 's/^/    /'
        git merge --abort
        exit 1
      fi
    done
  ) || exit 1
  git worktree remove --force "$worktree"; _check_worktree=""
  echo
  echo "  clean - but rerere may have replayed a stale resolution. Build before trusting it."
}

# STACK and MERGE_ORDER are two hand-kept lists of the same branches. A branch
# in only one of them is either never restacked or never merged, silently.
check_lists() {
  local entry b p m found seen=" $BASE "
  for entry in "${STACK[@]}"; do
    b=$(branch_of "$entry"); p=$(parent_of "$entry")
    case "$seen" in *" $p "*) ;; *)
      echo "STACK: $b is listed before its parent $p" >&2; exit 1 ;;
    esac
    seen+="$b "
    found=0
    for m in "${MERGE_ORDER[@]}"; do [ "$m" != "$b" ] || found=1; done
    [ "$found" -eq 1 ] || { echo "$b is in STACK but not in MERGE_ORDER" >&2; exit 1; }
  done
  for m in "${MERGE_ORDER[@]}"; do
    case "$seen" in *" $m "*) ;; *)
      echo "$m is in MERGE_ORDER but not in STACK" >&2; exit 1 ;;
    esac
  done
}
check_lists

case "${1:-check}" in
  order)     printf '%s\n' "${MERGE_ORDER[@]}" ;;   # for CI - see stack-check.yml
  check)     do_check ;;
  sync)      git fetch upstream --quiet; do_sync ;;
  rebase)    do_rebase ;;
  integrate) do_integrate "${2:-}" ;;
  push)      do_push ;;
  all)       do_rebase; do_integrate ;;   # deliberately no push - see do_push()
  *)         sed -n '3,20p' "$0"; exit 1 ;;
esac
