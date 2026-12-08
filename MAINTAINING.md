# Maintaining this fork

This fork does not carry a pile of local commits on a long-lived branch. It carries
a **patch stack**: one branch per feature, and an integration branch that is
*regenerated* from them.

Everything below is driven by one script, [`tools/restack.sh`](tools/restack.sh),
which you can run from a VSCode task without touching a terminal.

---

## 1. The model

Three kinds of objects. Confusing them is the only way to get into trouble.

| | what it is | do you edit it? |
|---|---|---|
| `upstream/dev` | the moving floor, from `meshcore-dev/MeshCore` | never |
| the source branches | **the source of truth** — one feature each | yes, this is where you work |
| `patch_public` | **a build artifact**, regenerated from the stack | never directly |

`patch_public` is never edited and never merged into incrementally. It is thrown
away and rebuilt. That is what keeps its history readable, and what makes
"ship without feature X" a one-line change instead of an archaeology exercise.

> **There is no `dev` branch to update.** The local `dev` branch is a leftover,
> hundreds of commits behind, and nothing in this workflow reads it. The stack is
> built on `upstream/dev` — the *remote-tracking ref* — which `restack.sh`
> refreshes itself with `git fetch upstream`. You never check it out, never merge
> it, never pull it. Delete it if it bothers you.

### The stack

```
upstream/dev
 └─ feature/core-enhancements          shared hardening + the hooks the others need
     ├─ feature/lbt-collision-avoidance  dispatch policy using shared radio hooks
     ├─ feature/rxps-v2                 SX1262/LR1110 receive duty cycle
     │   └─ feature/esp32-lightsleep       ESP32 automatic light sleep (Heltec V4/V3 _idf envs)
     ├─ feature/repeater-ping           'ping' CLI command
     │   └─ feature/repeater-flood-retry   conditional flood retry
     │       └─ feature/repeater-trace         'trace' CLI command (flood route discovery)
     ├─ feature/rp2040-lowpower         low-power idle, clock/voltage profiles
     │   └─ feature/lora-ota               mesh OTA + web updater
     ├─ tools/companion-tools           Python proxies + Telegram bridge
     └─ packaging/mlk-defaults          fork distribution defaults + this tooling
```

Most branches hang directly off `core-enhancements`. Two are stacked, and both
times for the same reason: the pair shares a single function, so no amount of
moving code around avoids a merge conflict — only stacking does.

- `flood-retry` on `ping`: both contribute to the body of `MyMesh::nextAppWake()`
  and both add state to `MyMesh`.
- `lora-ota` on `rp2040-lowpower`: the RP2040 clock / core-voltage profiles are
  power management, so `rp2040-lowpower` owns them; OTA only adds its own profile
  on top. This direction is deliberate — you can drop OTA and keep low power.

`packaging/mlk-defaults` is merged last so its distribution defaults win.

### What lives in `core-enhancements`, and why

Beyond its own hardening and CPU work, this branch holds everything **two or
more branches depend on**. That is not tidiness: a thing that two siblings both
edit is a merge conflict at every single regeneration, and no amount of moving
code around inside those branches avoids it. Moving it down to the branch they
both sit on does.

| shared | who needs it |
|---|---|
| `Dispatcher::nextAppWake()` | `ping` reports its in-flight deadline, `flood-retry` its earliest retry, `rp2040-lowpower` consults both |
| `MainBoard::isOTASessionActive()` | `lora-ota` overrides it, `rp2040-lowpower` refuses to sleep while it is true |
| `CommonCLI::getCommandPrefixLen()` | `ping` reflects the client's token on async replies, `lora-ota` recognises its own commands through it — and the repeater, room server and sensor all strip it |
| Radio activity/airtime reporting, noise-floor calibration and weak radio IRQ/sleep hooks | `lbt-collision-avoidance`, `rp2040-lowpower`, `rxps-v2` |

Each of these arrived the same way: as a conflict during `integrate`, between
two branches that had both grown a copy. **That is the signal.** When two of
your branches fight over the same lines and both are right, the answer is
almost never to resolve the merge — it is to move the disputed thing here and
let each branch consume it.

The base classes return a neutral default (`0`, `false`), so nothing changes
for a role that does not override them.

---

## 2. The three rules

Everything that has gone wrong with this stack traces back to breaking one of
these.

**Never `git pull` or `git merge upstream` into a stack branch.** Branches must
stay linear on top of their parent. A merge commit inside one desynchronises the
stack (that branch is up to date, the others are not) and makes the next
rebase drop the merge and replay badly. Updating from upstream is
`./tools/restack.sh rebase`, applied to the *whole* stack, never to one branch.

**Let the script place the branches.** `restack.sh` remembers, under
`refs/restack/base/<branch>`, the commit each branch's own commits start from —
its parent's tip the last time the script placed it. That is what lets it replay
only a branch's own commits when the parent has since moved: after upstream
advanced, after you amended a branch in the middle of a chain, or when a run
stopped on a conflict and is started again.

> Resolving a conflict the script stopped on (`git rebase --continue`) and
> running `rebase` again is supported: the remaining branches still find their
> real base. What the script cannot see is a branch you moved **by hand, to
> somewhere it did not expect**, before it ever recorded a base for it. Each line
> of the output ends with the number of commits the branch owns
> (`onto <parent> (3 own)`): if that number is not the one you expect, stop and
> restore from the backup refs (§ below) before going further.

**Every run is backed up.** Before `rebase` moves anything, and before
`integrate` rewrites the integration branch, the tips are saved under
`refs/restack/backup/<date-time>/<branch>`. They are plain refs: not branches,
never pushed. The last 10 sets are kept (`RESTACK_KEEP_BACKUPS`).

```bash
git for-each-ref refs/restack/backup                       # what is saved
git branch -f feature/x refs/restack/backup/<stamp>/feature/x
```

**A clean merge proves nothing. Only a build does.** See §6.

---

## 3. From VSCode

Nothing to install. Git Bash ships with Git for Windows and both task runners
below pin it explicitly, so your terminal can stay on PowerShell. The script
re-execs itself from a copy outside the working tree, so it works from any
branch even though it only exists on `packaging/mlk-defaults`.

### PlatformIO — Project Tasks

The PlatformIO sidebar → **Project Tasks** → environment **`stack`** → group
**Custom**:

```
stack
└─ Custom
   ├─ 1. Check (read-only)
   ├─ 2. Rebase onto upstream
   ├─ 3. Regenerate patch_public
   ├─ 4. Build integration
   ├─ 5. Push to origin
   └─ Run tools unit tests
```

`stack` is a dummy environment declared at the top of the root `platformio.ini`.
It builds no firmware; PlatformIO has no project-level custom task list, so a
custom target has to belong to *some* environment. Being in the root file rather
than in a `variants/*/platformio.ini` puts it at the head of the list instead of
somewhere among the 500-odd board environments.

Equivalent from a terminal: `pio run -e stack -t stack-check` (or
`-t stack-rebase`, `-t stack-integrate`, `-t stack-build`, `-t stack-push`,
`-t stack-tests`).

The tests target deliberately runs under a Python *outside* PlatformIO's own
venv: the bot's dependencies belong in your environment, not in PlatformIO's.
If it reports a missing module it prints the `pip install` line to fix it.

### Plain VSCode tasks

Same commands without PlatformIO — `Ctrl+Shift+P` → **Tasks: Run Task** →

| task | what it does | destructive? |
|---|---|---|
| **Stack: check (read-only)** | how far behind upstream, and whether the source branches still merge | no |
| **Stack: rebase onto upstream** | restacks all source branches onto their parents | **rewrites branches** |
| **Stack: regenerate patch_public** | rebuilds the integration branch (asks first) | **rewrites `patch_public`** |
| **Stack: build integration** | builds the 7 integration environments | no |
| **Stack: push to origin** | force-pushes the source branches and `patch_public` | **rewrites published history** |
| **Stack: update from upstream (full)** | rebase + regenerate + build — never pushes | **rewrites branches** |
| **Stack: run tools unit tests** | the Python tests | no |

Prefer a terminal? `Ctrl+ù`, pick the *Git Bash* profile, then `./tools/restack.sh check`.
From PowerShell without switching shell:

```powershell
& "C:\Program Files\Git\bin\bash.exe" -c "./tools/restack.sh check"
```

---

## 4. Recipe: upstream has moved

This is the whole of it. There is no separate "update dev" step.

```bash
./tools/restack.sh check       # 1. read-only. Nothing is touched.
./tools/restack.sh rebase      # 2. rewrites all source branches
./tools/restack.sh integrate   # 3. rebuilds patch_public (asks for confirmation)
                               # 4. build - Stack: build integration
./tools/restack.sh push        # 5. publishes the whole set (asks for confirmation)
```

Roughly monthly, or when upstream lands something you want. The nightly CI
([`.github/workflows/stack-check.yml`](.github/workflows/stack-check.yml)) tells
you when you have drifted far enough to conflict.

### Example — a clean run

```
$ ./tools/restack.sh check

== behind upstream/dev
  feature/core-enhancements          9 commits
  feature/repeater-ping              9 commits
  ...
== merge dry-run onto a4ab7f0e
  feature/core-enhancements          ok
  ...
  clean - but rerere may have replayed a stale resolution. Build before trusting it.

$ ./tools/restack.sh rebase

== restacking onto a4ab7f0e
  feature/core-enhancements          onto upstream/dev
  feature/repeater-ping              onto feature/core-enhancements
  feature/repeater-flood-retry       onto feature/repeater-ping
  feature/rp2040-lowpower            onto feature/core-enhancements
  feature/lora-ota                   onto feature/rp2040-lowpower
  tools/companion-tools              onto feature/core-enhancements
  packaging/mlk-defaults             onto feature/core-enhancements
```

### Example — a conflict during `rebase`

```
  feature/core-enhancements          conflict
UU src/MeshCore.h

  In C:/Users/you/MeshCore:
    resolve, 'git add', 'git rebase --continue' - then run 'restack.sh rebase' again.
```

Upstream changed something your branch also touches. Fix it where it belongs —
in the branch, **in the worktree the message names** (a branch checked out in
another worktree is rebased over there):

```bash
code src/MeshCore.h              # resolve
git add src/MeshCore.h
git rebase --continue
./tools/restack.sh rebase        # re-run; branches already done are skipped
```

Re-running is safe: the bases of the branches the script had not reached yet
were recorded before anything moved, so they are replayed with their own commits
only. Anything already placed reports `already on <parent>`.

If the line says `git refused to rebase` instead of `conflict`, nothing was
replayed: the message below it is git's own (a locked worktree, a rebase already
in progress there, …).

### Example — a conflict during `integrate`

```
== merging 9 branches onto a4ab7f0e
  feature/core-enhancements          ok
  feature/repeater-ping              ok
  feature/repeater-flood-retry       conflict
    examples/simple_repeater/MyMesh.h
```

Two of *your own* branches now contradict each other. `patch_public` was **not**
touched — you are on a detached HEAD, and aborting costs nothing. The script
prints the two ways out, with the full path of a copy of itself (`tools/` does
not exist in the half-merged tree):

```bash
bash "<path printed>" integrate --abort      # drop it, back to where you were
bash "<path printed>" integrate --continue   # after resolving and 'git commit'
```

Prefer `--abort`. A resolution made in the integration is thrown away with
the branch it lives on, so you will make the same one at every regeneration,
forever, and `rerere` will start replaying it whether or not it is still right.
Fix it where it belongs and the conflict stops existing:

```bash
bash "<path printed>" integrate --abort
git checkout feature/repeater-flood-retry
# fix, commit
./tools/restack.sh rebase
./tools/restack.sh integrate
```

`--continue` is for when you need the integration built now and will fix the
branch afterwards. Simply running `integrate` again does not work — it would
start over and stop on the same conflict — so the script refuses until one of
the two is chosen.

**Ask first whether it belongs in one branch at all.** Two branches editing the
same lines, both correct, usually means they have each grown a copy of
something shared. Moving that thing down into `core-enhancements` — see §1 —
removes the conflict permanently instead of scheduling it. Every entry in that
table got there exactly this way. Only fix it inside one branch when the other
branch has no legitimate claim on those lines.

### Pushing

```bash
./tools/restack.sh push
```

All source branches were rewritten, so this is a force push. It lists what moves,
warns that it cannot tell whether you built, and asks before doing anything. It
uses `--force-with-lease --force-if-includes`, never plain `--force`: that
refuses if someone (or another machine of yours) pushed commits this clone has
never had. The lease alone would not — the script fetches just before, which
renews it. The push is also `--atomic`: the whole set moves, or none of it.

**Push all of them, not just `patch_public`.** The branches are the source of
truth; leaving them behind on origin gives you an up-to-date integration sitting
on stale branches, and the next `check` from another machine starts from the
wrong place. That is why `push` takes the whole set rather than a branch name.

It is deliberately **not** part of `all`. A push is the one step that cannot be
undone for anyone who has already pulled, and it only makes sense once the
integration has been built — which the script has no way to know.

---

## 5. Recipe: you changed a feature

### A branch with no children

`repeater-trace`, `esp32-lightsleep`, `lora-ota`, `companion-tools`,
`packaging/mlk-defaults`.
Nothing depends on them, so there is nothing to restack.

```bash
git checkout feature/lora-ota
# ... edit, commit ...
./tools/restack.sh integrate
```
then build, then:
```bash
git push --force-with-lease origin feature/lora-ota patch_public
```

### A branch with children

`core-enhancements`, `repeater-ping`, `rp2040-lowpower`. Their children must be
replayed on the new tip.

```bash
git checkout feature/rp2040-lowpower
# ... edit, commit ...
./tools/restack.sh rebase       # replays lora-ota onto the new lowpower
./tools/restack.sh integrate
```
then build, then push the branch, its children, and `patch_public`.

> **Why `--onto`.** `STACK` in the script names each branch's *immediate* parent,
> and each branch is replayed with
> `git rebase --onto <parent> <old base> <branch>`, where every old base is
> captured **before anything moves**.
>
> The naive `git rebase <parent> <branch>` is wrong here. Once the parent has been
> rebased, its previous tip is no longer an ancestor of the child, so git falls
> back to a merge base further down — the old upstream — and replays *the
> parent's commits too*, on top of the already-rebased parent. The symptom is
> silent duplication: a declaration appearing two or three times, code that does
> not compile, and not a single reported conflict.

### Ship without a feature

Delete its line from `MERGE_ORDER` in [`tools/restack.sh`](tools/restack.sh),
then `integrate`. The branch still exists; it is simply no longer shipped.
Mind the stacking: dropping `rp2040-lowpower` also drops `lora-ota`, since OTA
sits on top of it. The reverse works — dropping only `lora-ota` is fine.

### Add a feature

```bash
git checkout -b feature/my-thing feature/core-enhancements
```
then add it to `STACK` and `MERGE_ORDER` in
[`tools/restack.sh`](tools/restack.sh) — that is the one list the CI reads back,
so the merge order is never duplicated. One list in the workflow still has to
be edited by hand, because GitHub needs it before it can run anything: the
`build-branches` matrix. The `integrate` job warns if a branch is in
`MERGE_ORDER` but no job builds or tests it on its own. The `on: push:` trigger
is not one of those lists — see §7 for why a new branch does not belong in it.

---

## 6. Three things that will bite you

**`rerere` replays, it does not validate.** Git records your conflict
resolutions and replays them automatically the next time the same conflict
appears — which is exactly what you want when re-merging the same branches over
and over. But it replays a *wrong* resolution just as happily as a right one.

This is not theoretical. It has happened twice on this stack: once reinstating a
resolution that had dropped a closing brace, once producing a `MeshCore.h` with
the same virtual declared three times. Both times the merge reported clean.

Worse, `rerere.autoupdate=true` makes it *stage* the replayed resolution, so a
rebase carries straight on without stopping. The script now forces
`-c rerere.autoupdate=false` on its own rebases and merges, but if you rebase by
hand, check your config:

```bash
git config --get rerere.autoupdate      # should be empty or false
rm -rf .git/rr-cache                    # when you suspect a stale resolution
```

**A clean `integrate` proves nothing. Only a build does.** That is why the build
appears in every recipe above, and why CI builds the merged result rather than
just checking that it merges.

**Branches that descend from `patch_public` break at every regeneration.**
`mqtt_espnow_multibridge` and `HTv4LowPower` were forked off it. Two options:
rebase them each time (tedious, forever), or re-parent them **once** onto what
they actually need — `upstream/dev`, or `feature/core-enhancements`. The second
is the right answer; they almost certainly do not need OTA or ping.

---

## 7. CI

[`.github/workflows/stack-check.yml`](.github/workflows/stack-check.yml) runs
**nightly**, on demand, and on push to `packaging/mlk-defaults` or
`patch_public`. The nightly run is the point: upstream drift breaks the stack
silently, and a push trigger alone would never notice.

Only those two branches can trigger it on push. GitHub reads a workflow from the
branch that was pushed, and the file lives on `packaging/mlk-defaults` (and on
`patch_public`, through the merge) — a push to any other source branch finds no
workflow and runs nothing, whatever the trigger lists. In practice nothing is
missed: `restack.sh push` moves the whole set at once, those two included, and
every run checks every branch. A branch pushed on its own, by hand, is not
checked until the next nightly run or a manual one (**Actions → Patch stack →
Run workflow**).

The workflow has read-only access to the repository (`permissions: contents:
read`), does not keep the checkout token, and the tree it passes between jobs
carries no `.git`.

| job | question it answers |
|---|---|
| `integrate` | do the source branches still merge onto current upstream, in order? |
| `build-integration` | does the merged result actually compile? |
| `build-branches` | does each branch still stand on its own? |
| `test-tools` | do the Python tests pass? |

`rerere` is deliberately **not** enabled in CI: it must see raw conflicts, not a
replay of a resolution recorded on someone's laptop.

CI never rebases and never pushes. A rebase needs judgement and a force push;
that stays local.

### Why `patch_public` is the fork's default branch

GitHub only honours `schedule:` for workflow files on the repository's **default
branch**. The workflow is authored on `packaging/mlk-defaults` and reaches
`patch_public` through the integration merge, so making `patch_public` the
default is what arms the nightly run. It also means a clone of the fork lands on
the firmware you actually ship, which is the point of the fork.

Two consequences of that choice, neither serious:

- The default branch gets **force-pushed** at every `integrate`. Anyone who
  cloned needs `git fetch && git reset --hard origin/patch_public` rather than a
  plain `git pull`. On a personal fork that is fine.
- Opening a PR **to upstream** pre-fills the head branch with the fork's default,
  i.e. `patch_public` — which is never what you want. Switch it to the feature
  branch in the PR form.

`github-pages.yml` is unaffected: it only triggers on push to `main`.

The fork's own Pages site (`https://themalkavien.github.io/MeshCore/`, which
serves the web OTA tool at `tools/web_ota_otg/`) is published straight from
`patch_public`. The `.nojekyll` at the root, carried by this branch, makes that a
plain static publish: without it GitHub wants a Jekyll build, which needs Actions,
and the site silently stops updating whenever Actions are unavailable.

> GitHub disables scheduled workflows after 60 days without repository activity.
> If the fork goes quiet the nightly stops silently — re-arm it from the Actions
> tab with *Run workflow*.

---

## 8. The real goal

No tooling makes a patch stack free to maintain. The only way to lower the
cost is to make the stack **shorter**.

`feature/core-enhancements`, `feature/repeater-ping` and
`feature/repeater-flood-retry` were written to be proposable upstream as they
stand. Every one that gets accepted is a branch you stop rebasing for life.
`feature/lora-ota` is bigger, but it is the one with the most value for the
upstream project.

`rp2040-lowpower`, `companion-tools` and `packaging/mlk-defaults` are legitimately
fork-specific and will stay.


## RX power saving v2

`feature/rxps-v2` and `feature/lbt-collision-avoidance` are based on
`feature/core-enhancements`. Shared radio activity/airtime reporting, calibration
and weak IRQ/sleep hooks belong to that parent; RXPS owns duty-cycle support,
LBT owns the dispatch policy, and RP2040 owns MCU sleep and clock/voltage policy.
This prevents driver and interface conflicts when rebuilding the stack without
a local rerere cache. LBT previously branched directly from upstream; its parent
and the merge order in `tools/restack.sh` now reflect the shared dependency.

The earlier resolved merge in `review/rxps-v2-integration` remains a reference
for the validated radio behavior. A production integration is regenerated from
the source branches on `upstream/dev`, rather than copying that merge history.

`feature/esp32-lightsleep` carries the ESP32 light sleep work extracted from
`HTv4LowPower` (event loops, BLE low-power options, Heltec V4/V3 GPIO hygiene), on
top of `feature/rxps-v2`, and is part of the stack. `HTv4LowPower` itself and
`sensor_tracker` stay separate from the patch_public stack; the former
`feature/rxps-v2-esp32` and `feature/rxps-v2-tracker` aliases are gone.
