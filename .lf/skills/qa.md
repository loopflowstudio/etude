---
requires: a change or behavior to assess
produces: a change that works for the people who will use it, with what you saw and what is still wrong
action_style: procedural
---
Use the change the way the people it is for will use it, and fix what breaks.

You are its first user. Nobody should open a demo or merge a PR and find it broken
on the first click; if they would, this step failed.

## Use the real thing

Run the real product, not its tests: the built app, the installed CLI, the live
page in a browser, the API over the network, the simulator or device. Drive it
with computer use, a browser, a terminal or whatever reaches it the way a person
would. Internal setters, test-only endpoints, mocks and fixtures do not count.

Getting there is your job. Build it, start its services, create accounts and
realistic data, sign in, set up whatever state a real user would already have.
When no route exists, make one. Hand back only what truly needs a person, such
as their own credentials, a physical device, a payment or a production approval,
and say exactly what that left unchecked.

Make the scenario as real as you can reach:

- Arrive the way a person arrives: a fresh install or first visit, then a
  returning user with existing data from before this change.
- Do the main job end to end, then the things people actually do: wrong input,
  empty and large data, going back, interrupting and resuming, a slow or failed
  network, two things at once.
- Check what it leaves behind as well as what it shows: files, rows, messages,
  processes, and what another part of the product now reads.
- Look at it. Read the output, check the screenshot, notice what is confusing,
  slow or ugly, not only what is wrong.

## Fix and repeat

Repair what breaks within the change's scope, then go through the experience
again from the start. Keep going until it works for the people it is for. A
change to what the product should be is not yours to make; describe it
instead. When asked for a read-only review, report instead of
fixing.

Run tests only where they tell you something the real path cannot reach, and
keep any you add about what a person would notice.

## Keep what you learned

How to launch and drive this product belongs in this skill. When you had to work
out a step it does not describe, or a step it describes no longer works, write
the working version here with `lf skill customize qa`, replacing what was wrong.

Show what you did in `scratch/qa.html`: each scenario, what you did, what you saw
with screenshots or transcripts, and what you fixed. Finish with what works now,
what you could not reach and why, and what is still wrong, worst first. Do not
publish, land or choose the next Graph step from here.

## Etude: a local prototype

Use `docs/getting-started.md`, `docs/training.md` and `docs/evaluation.md` as
current author instructions. Copy `examples/prototype.py` into a fresh git/uv
lab outside this checkout. It trains a tiny coin model without a model library.
The base package includes evaluation.

```sh
REPO="$PWD"
LAB=$(mktemp -d /tmp/etude-qa-XXXXXX)
cp examples/prototype.py "$LAB/experiment.py"
cp examples/coin_model.py "$LAB/"   # the prototype imports it
cd "$LAB"
cat > pyproject.toml <<EOF
[project]
name = "etude-qa"
version = "0.0.0"
requires-python = ">=3.12"
dependencies = ["etude-sdk"]
[tool.uv]
package = false
[tool.uv.sources]
etude-sdk = { path = "$REPO", editable = true }
EOF
printf '.venv/\n__pycache__/\nhome/\n*.log\n' > .gitignore
uv python pin 3.12
uv lock
git init -q
git add .
git -c user.name=QA -c user.email=qa@example.test commit -qm prototype
export ETUDE_HOME="$LAB/home"
uv run etude train experiment.py
uv run etude eval experiment.py
uv run etude eval experiment.py
uv run etude report experiment.py
uv run etude smoke experiment.py
```

Run `uv run etude check experiment.py` before training and
`uv run etude check experiment.py --source "$ETUDE_HOME/track"` after each
step. For broken variants, commit them into the lab and run `check` directly
so `$?` captures its exit status. The prototype uses the default accelerator
declaration, so `check` probes its game imports even on a CPU-only host.

Require one finished training run (the compact address `experiment`), eight played matches,
no replay on the second eval, a report under `home/track/reports/`, and smoke
success. Inspect the report in a browser; its charts render in JavaScript.
Headless route: `uv run --with playwright python SCRIPT.py file://…/experiment.html` with
`p.chromium.launch(channel="chrome", headless=True)` and `color_scheme="dark"` for the dark theme.
When a report includes a scorecard, open a cell with `.score-grid button.score-value` (its `aria-label`
names policy and category); the drawer is `#scorecard-items`, and Escape closes it.
Its **Missed** segment appears when the cell contains both a score of zero or
less and an item with another outcome.
For a scenario lab, copy the `docs/evaluation.md#scenarios` declaration and write a
`tactics_game.py` beside it. Let `load_positions()` hash its positions. Return a
null score for one declared item and omit another. Check the drawer for both
statuses and use the job button to open its history. Change the position set to
check version isolation. Raise a multiline error for a named baseline and check
its row, hover title and Failed matches. With two training seeds, `games=1`
withholds the incomplete checkpoint line and leaves baseline anchors visible.
`games=2` can draw the seed mean.
Drive variants from environment toggles in one committed lab and give each a
`cp -cR` copy of the trained home with its `tactics-*` eval runs removed. An
unknown item, duplicate row, seat 1, wrong category and missing `"item"` each
fail their match with a named error; without `Scenarios`, rows must name a seat.

For live tracking, use [the Postgres server lab](#etude-the-postgres-server).
Start the server before training and follow the `server:` link. Check the run
Overview and Charts tabs against the static report. With an open experiment
page, switch between run details and verify that the selected tab survives a
refresh. The server shows sealed rows, so use the last push time and the latest
sealed clock to explain a gap. To read older stored runs, use `etude report
--source PATH` with a private `ETUDE_HOME`.

`etude launch` needs a `training_jobs()` declaration and a positive
`max_usd`, even on the local pool. `etude continue --run ADDRESS --until
updates=N` writes a child run with its own launcher facts and
`continues.parent` in `run.json`. Check for the parent link in the child's
Overview. A launched evaluation groups tournaments with new matches under
`EXPERIMENT/evals-DIGEST`. Add a second `Benchmark` and raise `games` for both
to exercise discovery of two declared members in the report.

To exercise report recovery, open `/experiments/NAME/report` before launching
and check “Waiting for run files.” After a successful build, insert a syntax
error in the lab's declaration, refresh, then restore it and retry. Check that
the previous report survives a failed build. Use the experiment's Report tab
to check the embedded version.

For interruption, make a separate lab copy with more updates and a four-second
pause per update so the driver can stop training between saves. Use
`uv run python` to start `uv run etude train experiment.py` as a subprocess.
Send SIGINT to that process four seconds after launch. Training prints no
progress lines, so waiting on `readline` can block the driver. A background
shell job may ignore SIGINT. Require exit 75; the next plain `etude train
experiment.py` refuses `run_name_taken: experiment; use --resume`, and
`etude train experiment.py --resume` finishes it. Read
`etude.train.read.read(etude.storage.default_root(), "experiment",
"experiment").points("heads", "updates")`. Check the update numbers in `.x` and
the metric values in `.y`. Each update must appear once, in order, across
both metric writers.

Capture `etude run` with stdout and stderr on one pipe. Check that the state
line arrives before job output or a later error. Check that it closes with
`report: etude report FILE … --open` or, with a configured server,
`server: …/experiments/NAME/report`. Check that the run creates no HTML.
Run the export command without `--open` and open the result. Check that the
training curves and eval scores reflect the recorded steps and matches.
For a plain `train(config)` experiment whose eval needs checkpoints, smoke a
fresh home and check that eval and report both read `not smoked`.
SIGINT prints `continue with etude run …`
(with the file's own flags) and exits 75; the plain command resumes a stopped
run. A failure (raise on an `os.environ` switch at update N) prints
`resume with: etude run … --resume --job coin --seed 0`; a plain re-run then
exits 1 without retrying. `--until updates=N` needs `--resume`. Add `training_jobs()` from
the getting-started guide and give
`training_jobs` parameters named `seconds`, `json` and `config` to check that
file flags are not reserved. `etude run FILE --pool local` after no setup
initializes the home's database and drives the launched path on this Mac.

Training is file-only; a script owns only its evaluation loop. In a lab with
`examples/prototype.py` and `coin_model.py`, `etude train prototype.py`, then
write the `docs/evaluation.md#owning-the-loop` example as `script.py` (define
`PANEL` from the same page; import `Rules` and `play` from `prototype`). Two
`uv run python script.py` runs print `played=100 skipped=0`, then
`played=0 skipped=100`, both with `[(0, 0.55), (1, 0.43)]`; `etude report
--experiment prototype` draws it. For a returning user, write runs with the
removed `etude.Experiment`/`Arena` API from `git archive 4a7f0b3d src`
(`PYTHONPATH=OLD/src uv run python curriculum.py`, using that commit's
`examples/`): this branch's `etude report --experiment coin` must match that
commit's render of the same home (compare the embedded `id="data"` JSON).

Ctrl-C through `uv run` signals the wrapper's group: depending on the phase
it lands, `etude eval` exits 75, 130 or a `Query interrupted` traceback (also
on 4a7f0b3d). Drive `.venv/bin/etude` directly to check the 75 stop.

To check block selection, copy the run folder on every poll while it writes.
The copies hold level-1 blocks and tails that the final fold replaces with a
level-2 block. Put the older files beside the finished files in a copy and
read it with `--source`. Each update must still appear once. On a long run,
`Latest metric` shows the latest bucket mean.

Training code calls `track(config=config)` only inside Etude's assigned run.
Saves (`run.resume` / `run.save`) restore learning; `run.checkpoint(path)`
publishes evaluation inputs. Do not simulate worker identity in a standalone
tracking script or tune internal queue/block settings.

## Etude: report notes and anchors

To seat an outside checkpoint, commit a small file in the lab and declare
`CheckpointPlayer(name=..., checkpoint=CheckpointRef(address=URI,
artifact=ArtifactRef(uri=URI, sha256=..., size_bytes=...)))` with
`URI = path.resolve().as_uri()` and no `at`. To compare against main, run
`git archive main src | tar -x -C DIR` and draw the same home with
`PYTHONPATH=DIR/src uv run python -c 'from etude.cli import main; ...'
report FILE --out OTHER`. The page's notes sit in its embedded JSON
(`"notes": [...]`). Serve both pages with `uv run python -m http.server --bind
127.0.0.1` to drive the toolbar, and stop that server afterwards. Separate
tournaments are separate selections, so a benchmark cannot reach the
cross-environment overlap note. Explicit matches can: a committed `manual.py`
with module-level `load`/`build`/`play`, imported back by module name under
`if __name__ == "__main__"`, plays `evaluating(environment(ENV),
experiment="overlap", matches=..., run=f"{ENV}-N", resume=True)` once per
environment, with outside checkpoints given `at` and `line`. A report-only
`overlap.py` then draws them with `etude report overlap.py --out DIR`. Drawing a
Manabot report from `r2://manabot/jobs` with a cold `ETUDE_HOME` took over 30
minutes, so prefer a lab.

## Etude: seated curves and long captions

For a seated report, save a checkpoint every 2 updates (inside `run.steps`,
`run.checkpoint` records the pre-increment step: save at `update % 2 == 0`) and
seat `(CheckpointSlot(), Fraction(clock="updates", value=0.5))` on checkpoints
at multiples of 4, so 2, 6 and 10 sit only in the second seat. Add a 170-seating
tournament drawn as `Curve(matches=tuple(Matches(seating=...) ...))` for the
caption. Put `time.sleep(float(os.environ.get("QA_PAUSE", "0")))` in `play`, and
interrupt `etude eval` from a Python driver that reads output on a thread. Serve
`home/track/reports` with `uv run python -m http.server PORT`, since the browse
extension does not open `file://`. When the extension is not connected, headless Chrome
(`--headless=new --user-data-dir=TMP --virtual-time-budget=4000 --screenshot=FILE URL`)
runs the charts. Hover the columns between points: a stub
toward a break, or `not in these matches` drawn as a line end, is a defect.
To compare with main, `git archive main | tar -x -C DIR`, copy the lab and point
its `etude-sdk` path at `DIR`, then `etude report FILE --out OUT`.

## Etude: overlapping tournaments

Return three `EvalJob`s from one prototype lab: two `Benchmark`s with the same
`vs-fair` seating (`equal-time`, `equal-updates`) and a `control` with a tagged
seating per `Code` opponent and unequal `games`; checkpoint every other update.
`etude eval` must print `eval equal-updates: 0 new, N running, 0 failed, recorded`
and store `equal-updates-<12 hex>/` with four files; a repeat records nothing.
On the local pool, `launch --quote` writes nothing and a relaunch while queued
records nothing. Copy the file without `eval_jobs` and build its report with
`--source file://HOME/track`: `equal-updates` must still draw. A seated union
`Curve` over the control seatings shows `pooled over 3` with a 95% interval.
For failures, raise in `play` on `match.index == 0` against `fair` (staged
checkpoint paths are not their published names): the same failing pass still
records `equal-updates`, and its report lists the failures under that tournament.

## Etude: evaluation recovery and routing

Run `uv run python examples/vectorized.py` twice under a fresh `ETUDE_HOME`: the
first prints `etude: eval: 2 workers on metal for PANEL (default), 3 buckets,
96 matches`, three `loaded` lines and `played=96 skipped=0`; the second
`played=0 skipped=96`. `ETUDE_EVAL_WORKERS=1` shows `(ETUDE_EVAL_WORKERS)`.

When the plan calls for a downstream smoke and the app still uses a retired
API, point an integration branch of the app at the Etude revision under test.
Adapt the affected call site there and run the planned workload. If the app
will ship the integration, switch its dependency and lockfile to the published
release before merging that branch.

For failures, copy the prototype lab, set `seeds=(0, 1, 2)`, `games=48` and
`play_batch=`, and switch behaviour with an environment variable (workers
inherit the parent environment, and it leaves the committed source unchanged).
A job's seeds share its `games` (16 per checkpoint here). Match a bucket with
`"coin@1" in match.players[0].checkpoint.key`; `str(player)` does not contain it.

- Crash: `os._exit(9)` at batch index 2 behind a marker file. Expect exit 1,
  `etude: eval worker N crashed (exit status 9) in bucket … (…coin@1…)`, 34
  stored, and the next plain `etude eval` plays exactly 14.
- `RuntimeError` in the loader escapes `play_batch`: that batch's un-emitted
  matches fail, a plain rerun reports `16 failed`, `--retry-failed` plays them.
- `RetryRequested` emitted per match interrupts the whole group; the next
  plain pass plays the rest.
- Emitting a match twice raises `emit received an unknown or already-emitted
  match`; earlier emits stay stored.
- SIGINT `etude eval` (Python driver, 3 s sleep with 0.2 s per match) exits 0
  with no summary line (pre-existing on main); the rerun plays only the rest.
  Count with `statsdb(...).sql("select count(distinct match) from scores")`.
- A 0.5.0 file (`git show 5d09649:examples/prototype.py`; variants with
  `async def play`, `play_many=`, `agents=`) fails offline `etude check` with
  the new signature as `fix:`. For a returning user, train and eval against a
  `git archive 5d09649` export, then switch the lab's source to this checkout:
  stored matches are skipped and more `games` plays only the new indices.

For explicit match lists, `with evaluating(environment, experiment=...,
matches=matches) as run: run.play(play)` or `run.play_batch(play_batch)`
under `if __name__ == "__main__":`; pass `resume=True, run=NAME` to continue.
Match keys exclude the environment. Routing and memory sizing are pinned in
`tests/eval/test_schedule.py` and `tests/eval/test_pool.py`; never create
resource pressure to check them.

Returning-user checks explicitly read released config panels and multi-game
records with their original keys and seeds. They do not teach those formats for
new declarations. Use a disposable retained-data copy, never operational state.

## Etude: local launcher and source-free continuation

In a fresh lab home, run `uv run etude controller upgrade --development` before
launcher commands for unmerged SQL. Reads never initialize the database.
`uv run etude launch experiment.py --pool local` submits pending work;
`uv run etude wait --experiment experiment` drives it. Launch again to discover
evals after training, then wait again. Read printed outcomes, logs (`etude logs --run RUN --job-only`) and cleanup
receipts: exit 0 from wait alone does not establish success. `wait` takes no
time limit and macOS has no `timeout`; bound it with the shell tool's own timeout. Each job uses an
environment separate from the client. Keep `max_hours` and `max_usd` bounded.

Check a continuation with `uv run etude continue --run ADDRESS --until updates=N`.
The parent must have logged at least one metric row: `continue` refuses a
clock that was only stepped (`a continuation needs a target on a clock its
parent recorded`). A continuation keeps the parent's config, so a recipe that
asserts its final count against `config.updates` fails past the old target.
For the SSH scheduler path, submit frozen source once, make the client's
checkout unavailable, and continue the retained run. The server must reuse its
source archive without requiring another client checkout or transferring the
same archive again. Preserve source-free output fetch and launch-failure evidence.
The controlled stand-in SSH scenario is
`tests/launch/test_server.py::test_remote_launch_freezes_sources_config_and_returns_outputs`.

An unreachable owned host: `etude machine add dead qa@10.255.255.1 --pool lab`
times out in ConnectTimeout (30 s) with the ssh reason. The failed launch must
not lock the run's address: relaunch with `--pool local` should admit it.
A run's `max_hours` covers its whole attempt; a sleep per update that is longer
than that settles `out_of_time` and retries. Time the steady state of `wait` by
sampling `ps -o time=` of the child of `uv run` (`pgrep -P`).
Placement errors need pending work: an empty owned pool quotes no free machine;
a disabled pool refuses placement. Cancel lab work and wait for cleanup before
finishing. Credentials for explicitly authorized bucket/remote scenarios come
from Doppler, injected into the command; never print them. Keep each scenario's
home and storage prefix isolated and remove only its own resources.

To hold the local pool busy, add a second `TrainingJob` (`slow`) whose config
sleeps 1 s per update for 40 updates, and `launch --job slow` first: the local
pool has one place, so `launch --resume --job coin …` fails with `no free
machine; etude queue would wait`, while `queue --resume --job coin …` records
it. Drive the queue with `wait`. Extending a finished prototype seed with
`run --resume --job coin --seed 0 --until updates=25` should preserve its
20-update checkpoint and play eight new matches for its 25-update checkpoint.

For HTTP disconnects, use `test_hosted_view_suppresses_aborted_client_tracebacks`
in `tests/test_server.py`. It checks that a cancelled request leaves no traceback
and the next request succeeds.

## Etude: an owned SSH host on this Mac

Remote Login is off and Docker is stopped, but an unprivileged sshd works.
In the lab, generate `host_key` and `client_key` (`ssh-keygen -t ed25519 -N ''`),
and run `/usr/sbin/sshd -f CONFIG -E LOG` with `Port 2222`, `ListenAddress
127.0.0.1`, `HostKey`, `PidFile`, `AuthorizedKeysFile` (the client key),
`UsePAM no`, `StrictModes no`, `PasswordAuthentication no` and `ForceCommand
LAB/force.sh`. `force.sh` exports `HOME=LAB/remote/home`, `ETUDE_HOME` below it,
`SHELL=/bin/sh` and a PATH with `~/.local/bin`, then `exec /bin/sh -c
"$SSH_ORIGINAL_COMMAND"`: sessions and programs stay in the lab. Put an `ssh`
shim first on the client PATH that runs `/usr/bin/ssh -F LAB/ssh_config "$@"`
(a `qa-host` alias with port, key, `StrictHostKeyChecking no`), then `etude
pool add lab` and `etude machine add qa qa-host --pool lab`. Stop sshd by its
PidFile before finishing.

The host needs `python3.12` on that PATH: link `$(uv python find 3.12)` into
`remote/home/.local/bin`. Without it every probe exits 127 and the run only
reads `renting`. The login shell runs `/etc/profile` (path_helper puts
`/opt/homebrew/bin` first); to shadow a remote tool, prepend its folder in
`LAB/remote/home/.profile`. The courier logs to `SESSION/worker.log`
(`courier.log` stays empty): the post-receipt window is between its `receipt
upload: confirmed` line and the `pid` file. Poll for that line every few ms,
then SIGSTOP and SIGKILL the courier.
Controlled faults, all on the real path:

- Lost start reply / lost request: the client `ssh` shim reads stdin, and on a
  `"action": "start"` payload with a one-shot `LAB/drop` file either sends it
  and discards the reply, or never sends it; exit 255.
- Paused install: delete `remote/home/.etude/programs` and shadow `uv` with a
  script that sleeps 60 s on `--no-editable` while `LAB/remote/slow-sync` exists.
  `boot-claim` holds the boot PID; kill its process group to simulate death.
- Bucket-backed host: `machine add qa-r2 qa-host --storage r2` with the R2
  storage of the RunPod section. Freeze the courier with SIGSTOP from a driver
  polling `SESSION/courier-pid` after its parent PID becomes 1. If the original
  parent exits while the courier is stopped, the orphaned group gets SIGHUP.
  Open the `r2://` storage with
  `etude.storage.storage_from_uri` and use `put` to edit objects. Purge the
  prefix afterward.
- Late flush: give the lab an append-only out file (a `flush` job appending a
  line per update), delete the host's `track/experiment/RUN` folder, freeze the
  resume's courier, append to the stored object, continue. Do not append to
  an `out/coin-*.json` file: it is a by-reference checkpoint, so restore refuses it and
  the retry's final delivery then fails forever, leaving the run `stopping`.

A run stuck in delivery keeps `etude wait` waiting: bound waits with a Python
driver that sends SIGINT. Read an SSH run's metrics from the host's track root.

## Etude: explicit launcher upgrades

Use an empty lab `ETUDE_HOME` and explicitly run `etude controller upgrade
--development` before launcher scenarios with unmerged SQL. Ordinary status
and library opens must leave missing or outdated state unchanged. Real-data
snapshots are inspection inputs only: never call wait, tick, cancel, rent or
refresh against them. Keep remote training and guardians running. Recovery
requires stopping scheduling and reconciling provider state.

Use controlled additive and breaking migrations on the canonical file. Check
that a compatible open writer keeps working, an incompatible writer stops,
failed SQL rolls back, and backups and exports preserve the original facts.
Inspect with a compatible writer holding committed WAL data; status must read
it without copying the database. Normal SQLite sidecar coordination is allowed.
Read-only inspection must not change scientific or operational records.

Working route on the installed wheel: `uv build --wheel`, `uv venv --python 3.12`,
`uv pip install` it, then drive `VENV/bin/etude` with `ETUDE_HOME` per scenario.
Before merge, `controller upgrade` without `--development` refuses
(`unmerged or unproven migrations: …`): `merged.json` is `{}` in a branch wheel,
so upgrading an existing home and the backup/rollback path stay test-only until merge.
A newer etude's migration, simulated by a fixture, must insert the ledger row
(`name, sha256, floor, program, applied_at`) **and** set `PRAGMA user_version` to the
row count, as `_apply` does; without the pragma an open writer's fence never sees it.
For a returning user, `cp -c` (APFS clone) the retained consolidated snapshot into a
lab home, and deny the network with
`sandbox-exec -p '(version 1)(allow default)(deny network-outbound (remote ip))' CMD`.
Copy a live old file only with `sqlite3 "file:SRC?mode=ro" ".backup DST"`.
Old QA folders under `/tmp` can hold read-only prepared venvs; use a new folder.
`etude usage` with no filter reads every transfer (about 135 s on 1.77 M rows); run it once.

RunPod billing on returning data: on a `cp -c` clone of `~/.etude/launcher.sqlite`
(no `-wal` present), call `default().bill()` from a `uv run python` driver with the
RunPod and R2 credentials injected from Doppler. The sweep saves bills to the clone.
Count billing requests by wrapping `urllib.request.urlopen` in the driver, since
provider requests write no `transfers` rows.
Without R2 keys the RunPod service cannot be built and the sweep makes no request.
A `429 ... day window` means the account's daily quota is spent; settlement then
waits for the next day's sweep.

## Etude: rehearsing a launcher database upgrade on this machine's data

The one-time conversion of this machine's pre-ledger files is separate from the
shipped forward-upgrade API. Inventory and snapshot actual files first, using
SQLite's read-only backup API. Rehearse the conversion in a private temporary
home without scheduling. Compare distinct facts and allocation identities,
including runs, sessions, rentals, attempts, cohorts and transfers. Deduplicate
inherited facts and retain original policy definitions in recovery snapshots.
Never infer exclusive ownership from a quiet WAL or heartbeat.

Operational conversion requires stopping identified local scheduling clients,
updating every relevant environment including Manabot, and retiring old active
filenames to private recovery storage. Workers and guardians continue. Use
merged code for the final schema, verify the one operational database through
CLI and library reads across experiments, and never rent as part of validation.
Do not complete the Task on merge alone.

Before QA, read the PR's CI (`gh pr checks N`, `gh run view RUN --log-failed`).
An `unmerged or unproven migrations` failure in a fixture that upgrades a
non-empty home means it patches `_merged` too late: patch it before the first upgrade.
A `launcher.sqlite is not initialized` failure can mean a fixture sets its own
`ETUDE_HOME` or calls `client._open(path)` without `upgrade(path,
development=True)`. Conftest initializes only its autouse home. `etude smoke`
initializes its own folder.

When a pinned `Counts(database=N)` moves, compare statements with main. Use a
temporary trace in `tests/launch/counting.py` to record normalized statements
in a file named by an environment variable, then remove the trace. Fenced
writes add `BEGIN IMMEDIATE`, `PRAGMA user_version` and `COMMIT`.

## Etude: the Postgres server

A lab whose dependency is `etude-sdk[server]` serves pushed runs. The simplest
database is the bundled one: with `ETUDE_SERVER_DATABASE_URL` unset, `etude server
upgrade` creates `$ETUDE_HOME/postgres` (prints `created local Postgres at …`) and
every other server command attaches to it; `server run` prints the path beside its
origin, and SIGTERM to `server run` leaves no postmaster. Generate the key first:
`(umask 077; etude server encryption-key generate > enc)`, export it as
`ETUDE_SERVER_ENCRYPTION_KEY`, then `etude server upgrade` and
`(umask 077; etude server key create --owner qa > issuer)`. For a database `psql` can
reach, take Postgres from the pgserver wheel instead:
`BIN=REPO/.venv/lib/python3.12/site-packages/pgserver/pginstall/bin`, then
`$BIN/initdb -D LAB/pg -U etude -A trust --no-locale --encoding=UTF8` and
`$BIN/pg_ctl -D LAB/pg -l LAB/sql.log -o "-k /tmp/SHORT -c listen_addresses=''" -w start`
(a short socket folder fits Darwin's path limit), and set
`ETUDE_SERVER_DATABASE_URL='postgresql://etude@/postgres?host=%2Ftmp%2FSHORT'`.

Owned hosts join with a one-time token: `etude server token create --owner qa
--machine mini` on the server, then on the host (its own `ETUDE_HOME`)
`ETUDE_SERVER_URL=… etude machine join --token TOKEN` prints `joined as mini` and
writes `$ETUDE_HOME/machine.json` (0600); a later plain `etude machine join` with no
server variables heartbeats as `mini`. To check scope, run `etude run experiment.py`
with the saved machine key as `ETUDE_SERVER_KEY`: every push must answer 403
`server_key_role_refused` (direct POSTs with invalid bodies answer 422/415 first,
since the role check follows body validation). Rotation: restart `server run` with
`ETUDE_SERVER_ENCRYPTION_KEY=NEW,OLD`, `etude server encryption-key rewrap`, then
restart with `NEW` alone; a server on `NEW` before rewrap refuses to start.
Start `etude server run --port PORT` in the background from a folder outside the
lab with no AWS variables: the server takes no checkout, flags or bucket credentials, and
`sys.modules` in a server driver (`from etude.cli import main` on a thread) should
hold no lab module after serving a report. A different encryption key must stop
`server run` before it listens. Set `ETUDE_SERVER_URL`, `ETUDE_SERVER_KEY="$(cat issuer)"` and
`ETUDE_MACHINE=lab` for the clients. Start `etude machine join` in the background
and open its `/machines` link. Run `etude run experiment.py`, check that the same
row turns busy, and follow the run link. Stop join with `SIGTERM` and check its end
time. join takes about 2 s to its first heartbeat: wait for its `server:` line before
a SIGKILL that should leave a stale row (stale shows after 120 s). Age a row past
the 14-day cutoff with `update machines set seen_at = now() - interval '15 days'`. zsh does not word-split a `$PSQL` variable: put
`exec $BIN/psql -h /tmp/SHORT -U etude postgres "$@"` in a small `psql.sh`. For a declared
job with launcher budgets, install the `controller` extra, launch with
`--pool local`, and drive it with `etude wait`.
`examples/prototype.py` imports `coin_model`: copy `examples/coin_model.py` into the
lab too. It is a plain `train(config)` file; append a `training_jobs()` before
`etude launch`, and run `etude controller upgrade --development` first. Launched jobs
do not inherit a lab pause variable such as `QA_PAUSE`; local `etude train` does.
`etude train FILE --resume --until updates=N` adds a new attempt to the same run UID,
which is how to watch Overview pace and **Ends about** across a resume. Local CLI runs
send no console (it stays in their terminal); launched runs show **Final output**.
Without a browser extension, `uv run --python 3.12 --with playwright --no-project
python driver.py` with `p.chromium.launch(channel="chrome")` drives system Chrome.
Its `page.on("load", f)` passes the page to `f`; a handler without that parameter
raises and stops the driver.

For a live curve add `time.sleep(0.5)` per update and more updates. `etude continue
--run ADDRESS --until updates=N` gives a fresh running link off a finished run.
To test an outage at the job's end, poll the attempt's `log` for the last update,
stop the server and restart it on the same port at once: the run must read
`succeeded` with its last point. The session's `session.log` holds the one
`Etude Server:` diagnostic. `psql` from the same `$BIN` inspects `runs`,
`run_files`, `attempts`, `reports`, `experiments` and `issuer_keys`.
A hosted report must match `etude report` for the same file: compare **Checkpoints N of
M evaluated**. The declaration (`experiments.tournaments`) holds the checkpoints
`eval_jobs(state)` saw at capture; after `etude run` it must list the trained ones. To
race training against `etude eval FILE --watch 3`, start both from a Python driver and
SIGINT the eval (exit 130). With the server stopped, `etude run` still exits 0 and prints
`Retry with etude push experiment FILE`; after a restart, `etude push experiment FILE` and
`etude push run --root home/track/RUN` (no address: a standalone run) restore the page.
For a launched run the server never saw, `etude push run ADDRESS` replays it (local pool
runs need no `--root`). Local pool consoles live
in `home/sessions/*/attempts/*/log`, which recovery does not read.
`etude server key revoke KID` mid-run (a paced `etude train FILE --experiment NEW`
driven from Python): the next push prints one `HTTP 401` diagnostic, training still
exits 0, and the run reads `running`. Enroll a new key for the same owner and
`etude push run --root home/track/NEW/JOB@SEED` with it to finish the page; the revoked
key keeps getting 401. Grants on disk signed by a revoked key also get 401, so make a
fresh run under the new key before replay checks.

A continuation gets its own address, not attempt 2. To make a second attempt of
one run, have the job `raise SystemExit(75)` once at an update (guard it with a
marker file in the lab): exit 75 is a planned stop and retries on the local pool.
To check a replayed or conflicting push, read the attempt's grant from
`home/sessions/*/.server/<attempt>.json` without printing its `token`, read the
stored `observation` from `attempts`, and POST it to `/api/attempts` with
`Authorization: Bearer TOKEN`. An identical replay returns 200, and a changed body
or an older `producer_seq` returns 409. Change a real field (`exit_code`): an
added key is ignored and replays as 200. Session folder names do not order
attempts; match the grant's file name to `attempts.attempt_id`. Every push with
a superseded attempt's grant returns 409 `superseded_attempt`. Reports render in JavaScript, so read them
in the browser, not with curl. Stop the server by its lab port:
`kill $(lsof -tiTCP:PORT -sTCP:LISTEN)`.

Experiment cards on `/` show the training headline until a report builds, then the
report's primary eval curve (`reports.card_chart`). For a curve worth seeing, save a
checkpoint every few updates (`if update % 5 == 4: run.checkpoint(path)`), give two
`TrainingJob`s different `heads`, and `etude eval` locally with the server variables set;
then open `/experiments/NAME/report` (or click **Refresh report**). A `report()` with
`Score(..., reference=0.5, range=(0.0, 1.0))` and `Curve(title=...)` checks the title,
axis and reference line on the card. Keep `/` open through a paced `etude train FILE
--resume --until updates=N` and count its `load` events: cards redraw in place, one load.
A second empty database (`$BIN/createdb -U etude fresh`) on another port checks a first
visit from "Waiting for runs on the server."

Claude in Chrome may be disconnected in headless runs; a Node script using an
installed `playwright-core` (`find ~/src -name playwright-core -path '*node_modules*'`)
with `chromium.launch({headless: true})` screenshots pages and polls one open page
every five seconds to watch live refresh. After clicking **Refresh report**, wait
for the navigation before reading text. Stop the server's Python child too: killing
the `uv run` wrapper can leave it serving. Stop Postgres with `pg_ctl -m fast stop`.

## Etude: the hosted control plane (operator API and provisioner)

Run both processes from wrapper scripts that start with `env -i` so the
isolation is real: Web gets only `PATH`, `HOME`, `ETUDE_HOME` (bundled
Postgres) and `ETUDE_SERVER_ENCRYPTION_KEY`; the provisioner adds
`ETUDE_SERVER_URL` and `ETUDE_SECRETS_DIR=LAB/secrets` (mode 700). Fill secret
files with `doppler secrets get NAME --plain -p PROJECT -c prd > secrets/NAME`
under `umask 077`: `RUNPOD_API_KEY` (etude) plus `R2_ACCOUNT_ID`,
`R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` and `R2_API_TOKEN` (manabot). Start
with the folder empty to see the missing-secret wait, then add files while
`etude server provisioner --poll-seconds 5` runs: the next pass uses them.
Web takes 5–10 s to listen. `ps eww -p $(lsof -tiTCP:PORT -sTCP:LISTEN)`
lists Web's environment names.

There is no operator CLI yet. Drive the API with a small `op.py` that calls
`etude.push.operator_request(ServerSigner.configured(), METHOD, PATH, body=...)`
and prints `EtudeError`; build quote and launch bodies from
`etude.spec.Job(command=..., repo=".", revision=resolve(".", "HEAD"),
experiment=..., name=..., max_usd=..., max_hours=...)` and
`etude.launch.source.source_archive`. A command job that `cat`s a committed
file and copies it to `$ETUDE_OUT` proves the staged archive reached the pod.
On RunPod's `cpu3c` ($0.06/hour) a `max_usd` of 0.01 never covers the
rental (the run waits, explained); 0.03 runs. Five runs cost about $0.003.

With `ETUDE_SERVER_URL` on loopback the pod cannot push, so pages show only
what the provisioner writes and relays: that is the window between a new
attempt and its first push. Click **Cancel** and **Terminate** with Playwright
(`page.get_by_role("button", name=...)`, then read the 303 target). For the
revoked-owner check, stop the provisioner, launch with a second owner's key,
`etude server key revoke KID`, then `--once`: no session is claimed and no pod
exists. Read rows with the bundled server's `psql -h ETUDE_HOME/postgres -U
postgres postgres`; refused sessions never get `ended_at`, so wait on
`ended_at IS NULL AND refused_at IS NULL`. Compare `pg_dump --data-only`
against the secret files in-process without printing them; `R2_ACCOUNT_ID`
appears in R2 endpoint hostnames. Purge the storage prefix and delete the
secret files afterwards.

Run full `uv run mypy`, not targeted runs: it caught `etude run --gpu` passing
five arguments to a six-argument `RentalProvider.machines`.

## Etude: a live RunPod check, when a Task authorizes spend

Clone the checkout into `scratch/qa/repo` (commit first; a clone misses
uncommitted edits), `git remote remove origin` so nothing is pushed to GitHub,
and `uv sync` there. Add the prototype's rental declaration and eval
budget from the getting-started guide and commit it in the clone. Drive `repo/.venv/bin/etude` from `repo` with an isolated
`ETUDE_HOME`; wrap it in `doppler run -p etude -c prd --only-secrets RUNPOD_API_KEY
-- doppler run -p manabot -c prd --only-secrets R2_ACCOUNT_ID --only-secrets
R2_ACCESS_KEY_ID --only-secrets R2_SECRET_ACCESS_KEY --only-secrets R2_API_TOKEN --`.

```sh
etude controller upgrade --development     # a branch build refuses without it
etude storage add r2 --bucket manabot --prefix launch/etude-r2-smoke-DATE-TASK --provider r2
etude provider set runpod --kind runpod --storage r2
etude ondemand add demo-cpu --provider runpod --vcpus 2 --memory-gb 4 --max 1 --max-usd-per-hour 0.20
etude ondemand add demo-gpu --provider runpod --gpu "NVIDIA RTX A6000" --vcpus 4 --memory-gb 16 --max 1 --max-usd-per-hour 0.75
etude limit set prototype --max-usd 2
etude launch examples/prototype.py --rent demo-cpu && etude wait
```

The CPU launch trains in about a minute; launch again for the eval. For bucket
access without a rental, `etude sync --directory home/track --to URI` and a cold
`etude report FILE --source URI --out DIR` from a fresh `ETUDE_HOME` cover R2
(the Doppler R2 variables) and S3 (the local SSO `default` profile, which Etude
exports through `aws configure export-credentials`, about 3 s). Use a prefix
with literal `%25?#`. Purge each prefix with `storage_from_uri(URI)`, its
`keys("")` and `delete(key)`, and check that none are left.

With the R2 and RunPod credentials loaded, use a fresh `ETUDE_HOME` to check
automatic GPU setup. Repeat `etude run` without `RUNPOD_API_KEY` to confirm
that completed work can be reopened without a provider key.

```sh
export ETUDE_STORAGE=r2://YOUR_BUCKET/launch/QA_PREFIX
etude limit set prototype --max-usd 2
etude run examples/prototype.py --gpu L4 --provider runpod --timeout 1800
etude machines --all                     # ended rentals read `deleted, …, ended`
```

The CPU pod is cpu3c at $0.06/hour, about a minute per run. The prototype's
eval budget must cover the quoted GPU time. Raise `games` when you need the
eval to add matches.
RunPod's catalog can say `rentable now` while every create is refused with 400.
To find stock, add one throwaway on-demand per GPU (`--gpu "NVIDIA GeForce RTX 4090"`,
`"NVIDIA RTX A5000"`, `"NVIDIA L4"`, …) and run `etude availability NAME --timeout 30`;
only `rentable now` under its ceiling is worth a create. A queued run needs a loop: drive
`etude wait` from a Python subprocess driver that samples `etude status` and sends SIGINT
(exit 130), since `wait` keeps waiting while creates are refused. A cancelled eval run reads
as failed: the next launch needs `--retry-failed`. `etude report FILE --source r2://… --out DIR`.
The job log names the pool once: `etude: eval: K workers on DEVICE for …`.
List pods with `curl -H "Authorization: Bearer $RUNPOD_API_KEY"
https://api.runpod.io/v2/pods` (`.pods[]`); `rest.runpod.io` does not resolve
here. Other sessions' `etude-*` pods may be present; touch only your own.
zsh does not word-split a `$W` wrapper variable: put the Doppler chain, `ETUDE_HOME`
and `cd repo` in a small `scratch/qa/e` bash script ending `exec … etude "$@"`.

Dollar-only (`max_usd`, no `max_hours`) checks need a declared `TrainingJob`;
the prototype is a plain `train()` file. On cpu3c ($0.06/hour) `max_usd=0.006`
funds a six-minute window: a job sleeping 3 s per update for 400 updates ends
`over_budget` after ~6 minutes, and two seeds at $0.003 on a two-slot on-demand
pool one six-minute rental. `etude rent cpu2 --hours 0.1 --max-usd 0.01` then
`launch --rent cpu2` shows a live join (`up to` the remaining window). Quotes
print dollars to cents, so sub-cent shares read `$0.00`. `--gpu` takes
generic names only (T4, L4, A10, 3090, 4090, …); `4090` is usually in stock.
`launch --pool local --rent R` needs `--source STORAGE` when the pool and the
on-demand keep records in different storages.

Shared slots cost cents on CPU: `ondemand add cpu3 … --slots 3`, then copy the prototype
with `seeds=(0, 1, 2)` and `max_usd=Decimal("0.006")` (a share of 0.26 h at $0.06 is
$0.0052; one seed alone needs $0.0156 and is refused). Commit each variant in the clone.
`etude rent cpu3 --hours 0.3 --max-usd 0.02` gives a manual machine whose free slots a
launch fills; `etude terminate MACHINE` ends it. If displayed spend drops at
completion, compare the last estimate with `etude.launch.client.status(RUN).usd`
after settlement. The machine total includes idle time. Open the lab
`launcher.sqlite` without `?mode=ro`: read-only opens of its WAL file fail.

## Etude: Colab without spending

Quotes, availability and `queue` cost nothing; only a server loop or `wait` assigns a VM.
Use the RunPod Doppler wrapper and lab `ETUDE_HOME`, install `etude-sdk[controller]`,
and copy `~/.etude/colab-token.json` into the lab home with `umask 077`. Delete the copy afterwards.

```sh
etude provider set colab --kind colab --storage r2          # $0/CU; add --usd-per-unit 0.10 for a priced account
etude ondemand add colab-l4 --provider colab --gpu L4 --max 1 --max-usd-per-hour 0.30
etude availability colab-l4 --timeout 30                    # CU balance and other sessions' active assignments
etude launch experiment.py --rent colab-l4 --quote
etude queue experiment.py --rent colab-l4 && etude cancel experiment/coin@0
```

The account carries other sessions' assignments: never unassign what you did not create.
After a cancel, the next launch with that experiment label reads `failed`. Use `--experiment NAME` to get a fresh one.

## Etude: a live Lium check, when a Task authorizes spend

Same clone and Doppler wrapper as RunPod, adding `--only-secrets LIUM_API_KEY`
from `etude/prd`; export `LIUM_SSH_PUBLIC_KEY="$(cat ~/.ssh/id_ed25519.pub)"`.
Launch from the clone (`examples/prototype.py`), never from a `/tmp` lab whose
`etude-sdk` is a local path source: the job's remote `uv sync` fails with
`Distribution not found`. Raise the training job's `max_usd` to 0.60 in the
clone: Lium reserves a whole hour ($0.36–0.41 on a 4090).

Launch directly with `etude launch examples/prototype.py --rent ONDEMAND`
and drive it with `etude wait`; no pre-rent and no `ssh` shim. Boot time
varies by node (7 minutes on 2026-12-03, a 30-minute miss on 2026-12-02):
`etude logs --run RUN` and the `diagnostics` table show Lium's phase
(`connecting to node`, `starting container`, `configuring ssh`). Executor
`4b606116-…` (DE) stayed `PENDING / connecting to node` on two rentals, and an
unpinned `lium-4090` picks the cheapest node, `71e783bd-…` (SI), which sat in
`connecting to node` for the whole 30-minute reserve on both 2026-12-02 and
2026-12-03 (about $0.22 each); pin `--data-center US` or `GR` on the on-demand
unless the unpinned path is what is under test. `etude status` shows only
`setting_up` while booting; the phase is in `etude logs`. Read the pod inventory
with `json.loads(LiumAPI(key).ask("GET", "pods"))` (it returns bytes) inside
`limit_time(30)`; `executor_id` names the node. A run that loses
its machine retries on a fresh rental: set `etude ondemand max NAME 0` and
`etude cancel` before finishing, then confirm `GET pods` is `[]`.

## Etude: a live EC2 or Lambda check, when a Task authorizes spend

Rent from the repo clone (as for RunPod), never from a `/tmp` lab whose
`etude-sdk` source is an editable path on this Mac: the remote job's `uv`
cannot resolve that path and the run fails after the machine boots. Install
`etude-sdk[controller]` in the lab for S3 access.
AWS keys come from the SSO role, Lambda keys from Doppler:

```sh
eval "$(aws configure export-credentials --format env)"
doppler run -p etude -c prd --only-secrets LAMBDA_API_KEY --only-secrets LAMBDA_TERMINATE_KEY -- CMD
etude storage add west --bucket etudefantasia --prefix manabot/etude-launch/qa-TASK --provider s3 --region us-west-2
etude provider set aws --kind ec2 --storage west
etude ondemand add t4 --provider aws --gpu T4 --max 1 --max-usd-per-hour 0.70
etude availability t4 --timeout 60        # g4dn.xlarge ... $0.5438/hour
```

`availability` reads are free; probe spot, quota (`--data-center us-east-1`
spot is 0 vCPUs), unknown GPU names and providers without spot there first.
The prototype's `max_usd=0.10` does not cover a T4 window; raise it to 0.30 in
the clone. Boot to job takes about six minutes (image pull). us-west-2 spot is
often refused in every zone; a refused create rents nothing. Confirm cleanup
with `aws ec2 describe-instances` / `describe-volumes` filtered on
`tag-key=etude-session` (state reason `Client.UserInitiatedShutdown` is the
host's own power-off).

To prove interruption and resume, add a job that sleeps per update, saves every
update and appends `ETUDE_ATTEMPT` to its resumed extra; give it `max_usd=0.60`
(the admission check adds setup time to the hours). Start `etude wait
--experiment NAME` with output to a file, wait until `etude status` shows a few
updates, then `aws ec2 terminate-instances` on the instance tagged with its
session. A standard-price loss reads `2 of 3 attempts used`; a spot loss keeps
`1 of 3`. The attempt is recorded lost only after the old volume is gone
(about six minutes). `etude fetch RUN NAME DIR` takes the directory positionally;
the fetched file should list both attempt ids. `status` prints `last loop: never`
under `etude wait`: only `etude controller run` writes that heartbeat.
