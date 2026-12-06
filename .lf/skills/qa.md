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

## Etude: `etude server up`

Clone the committed checkout into a short `/tmp` folder, `uv sync --extra server`
there, and give each scenario its own `ETUDE_HOME`. Signals matter, so run `up`
in a real terminal: `tmux -L qa` (a private socket), `send-keys C-c`, and
`kill-session` for a closed window. Group `SIGTERM` through `uv run` is its own
case, since uv forwards it a second time. After each stop, require no process
mentioning the lab (children and `postgres -D LAB/…`), an empty
`HOME/postgres/.handle_pids.json` and a free port. `kill -9` of `up` leaves its
children running: kill those you started. The printed key export reads
`server/admin.key`; require that no capture contains an `etudekey_` value.

With `--join`, a plain `train(config)` file launches nothing: append the
getting-started `training_jobs()`, commit, then `etude launch`, `etude wait
--experiment prototype`, and launch again with `--source HOME/machine/track` for
the evals. Use a fixed `--port` to restart with the same membership. Screenshot
run and report pages with headless Chrome (`--headless=new --screenshot=PNG
--virtual-time-budget=8000` and a throwaway `--user-data-dir`); stop the process
once the file exists.

## Etude: a joined pool on this Mac

Every remote command talks to Etude Server; there is no local launcher database,
`etude controller`, `machine add` or SSH host any more. A lab whose dependency is
`etude-sdk[server]` runs all three processes. Port 8765 is often taken here: pick
another. Run Web and the provisioner from `env -i` wrapper scripts (see the
hosted control plane section) so neither inherits lab variables:

```sh
(umask 077; ETUDE_HOME=LAB/srv/home etude server encryption-key generate > srv/enc)
ETUDE_HOME=LAB/srv/home ETUDE_SERVER_ENCRYPTION_KEY="$(cat srv/enc)" etude server upgrade
(umask 077; ... etude server key create --owner qa --role admin > srv/issuer)
srv/web.sh &   # etude server run --port 8791
srv/prov.sh &  # etude server provisioner --poll-seconds 3, plus ETUDE_SERVER_URL
etude pool add mini --slots 1
(umask 077; ... etude server token create --owner qa --machine mac-mini --pool mini > srv/jointoken)
etude machine join --token "$(cat srv/jointoken)" --label m4 &   # its own ETUDE_HOME
```

Put the client's `ETUDE_HOME`, `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` in a
`cli.sh` ending `exec .venv/bin/etude "$@"`. Put `uv` on the join wrapper's
PATH. Append the getting-started
`training_jobs()` to the prototype and commit; give each scenario its own
`--experiment NAME`. `etude run experiment.py --pool mini` trains in about 15 s.
Have `train` print `sorted(k for k in os.environ if k.startswith('ETUDE_SERVER'))`
to stderr: the job console must show `[]`.

A pool without storage keeps checkpoints on the joined host
(`JOIN_HOME/machine/track`). A launch from the laptop names those runs and plays
nothing; `--source JOIN_HOME/machine/track` places the eval on that host.
`etude pools` says which (`files stay on each machine` or `stores to NAME`).
`pool add` on an existing name updates it, including clearing `--storage`.
Launched jobs do not inherit lab variables: drive a pause from a committed
`pause` file beside the experiment. With a 1 s pause, `etude cancel` ends the
job in about 8 s (exit status 143), and the logs read `session started` /
`session end confirmed`. `etude machine off mac-mini` leaves work `queued
(waiting for mini: no free machine)` until `machine on`. To check an outage,
start `etude wait` from a bash script, kill Web for 8 s and restart it: wait must
print `cannot reach Etude Server at ETUDE_SERVER_URL: …; still waiting` once and
exit 0. A provisioner exception kills the process; `etude status` then shows
only `setting_up`, so read the provisioner log when nothing moves. Inspect rows
with a `psql.sh` around the bundled server's socket (`-h LAB/srv/home/postgres
-U postgres postgres`); `run_files` holds each run's pushed checkpoints.

Pool commands (`pool add`, `storage add`, `provider set`) need an `--role admin`
issuer key; a default member key answers `server_key_role_refused`.
Shared packing: `pool add mini --usable-vcpus 8 --usable-ram-gb 64` (a repeat
`pool add` replaces the capacity, none clears it) and a `training_jobs()` of
`Resources(ram_gb=40, vcpus=6)` beside `Resources(vcpus=2, ram_gb=4)` seeds. The
job writes its `ETUDE_ALLOCATED_*` and `*_NUM_THREADS` to `run.out`; read them
under `JOIN_HOME/machine/track/EXP/RUN/out`. This Mac reports no GPU memory, so
`Resources(vram_gb=...)` runs one at a time until the pool has `--usable-vram-gb`.
`etude launch FILE --pool mini --quote` prints reservations and costs nothing.
Cancel one co-packed run and poll `sessions` and `launcher_attempts` for the
neighbours to stay open. macOS has no `timeout`: time a command from Python.
A RunPod quote needs a non-loopback HTTPS `ETUDE_SERVER_URL` on the provisioner
(`availability` says `none available` otherwise), so a loopback lab can quote
only explicit-capacity refusals (`409 capacity_exceeded`).

Check continuations with `etude continue --run ADDRESS --until updates=N`; the
parent must have logged a metric row on that clock.

## Etude: the Postgres server

A lab whose dependency is `etude-sdk[server]` serves pushed runs. The simplest
database is the bundled one: with `ETUDE_SERVER_DATABASE_URL` unset, `etude server
upgrade` creates `$ETUDE_HOME/postgres` (prints `created local Postgres at …`) and
every other server command attaches to it; `server run` prints the path beside its
origin, and SIGTERM to `server run` leaves no postmaster. Generate the key first:
`(umask 077; etude server encryption-key generate > enc)`, export it as
`ETUDE_SERVER_ENCRYPTION_KEY`, then `etude server upgrade` and
`(umask 077; etude server key create --owner qa --role admin > issuer)` (the default role is `member`, which cannot configure anything). For a database `psql` can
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
job with launcher budgets, use [a joined pool](#etude-a-joined-pool-on-this-mac).
`examples/prototype.py` imports `coin_model`: copy `examples/coin_model.py` into the
lab too. It is a plain `train(config)` file; append a `training_jobs()` before
`etude launch`. Launched jobs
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

## Etude: a server upgrade with existing data

Export the base release with `git archive BASE | tar -x -C LAB/old`, `uv sync
--all-extras` it, and give both builds a wrapper `oe|ne ROLE ARGS` that sets
`ETUDE_HOME=LAB/ROLE`, the shared encryption key, server URL and issuer key.
Don't name a wrapper after the export folder. Run the old Web, provisioner and
joins, finish some work, leave one long run going with another queued behind it,
then `ne server server upgrade`. When crossing `admin_member_roles_and_cleanup`,
verify that old keys are revoked, reissue owner keys before restarting the
provisioner, and rejoin owned machines with fresh tokens. Restart Web before
the provisioner. The bundled database answers `psql -h LAB/server/postgres -U
postgres`.

A storage-less pool records no `transfers` and no upload receipts. For those,
add an R2 pool (storage on an isolated `manabot` prefix) and run its provisioner
and join under the Doppler `manabot/prd` R2 variables; delete the prefix after
(`uv run --no-project --with boto3`; the venv has no `boto3`). Use a
`training_jobs()` file: `etude run FILE --pool P` on the plain-`train(config)`
prototype submitted no training (seen on 99bd70c5), though local `run` trains it.

For retention, `server provisioner --once --transfer-retention-hours 0` sweeps
now; a small fraction such as `0.02` (72 s) checks the window in real time. A
looping provisioner re-sweeps a caught-up table only every five minutes. Then
fetch from, continue and `--resume` runs whose archives are gone, and empty a
join's `JOIN_HOME/machine/sources` to force a fresh source download.

## Etude: the hosted control plane (control-plane API and provisioner)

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

There is no separate admin CLI. Drive the API with a small `op.py` that calls
`etude.push.control_request(ServerSigner.configured(), METHOD, PATH, body=...)`
and prints `EtudeError`; build quote and launch bodies from
`etude.spec.Job(command=..., repo=".", revision=resolve(".", "HEAD"),
experiment=..., name=..., max_usd=..., max_hours=...)` and
`etude.launch.source.source_archive`. A command job that `cat`s a committed
file and copies it to `$ETUDE_OUT` proves the staged archive reached the pod.
On RunPod's `cpu3c` ($0.06/hour) a `max_usd` of 0.01 never covers the
rental (the run waits, explained); 0.03 runs. Five runs cost about $0.003.

Rentals join Etude Server over HTTPS, so a provisioner whose
`ETUDE_SERVER_URL` is loopback rents nothing: `availability`, `launch --quote`
and queued runs all name the provisioner's origin as the reason, and RunPod
`/v2/pods` stays `[]`. A live rental needs a public HTTPS origin for Web; this
Mac has none without opening a public tunnel, which needs its own approval. Click **Cancel** and **Terminate** with Playwright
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
# needs Etude Server and its provisioner holding these credentials (see above)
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
`"NVIDIA RTX A5000"`, `"NVIDIA L4"`, …) and run `etude availability NAME`;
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
after settlement. The machine total includes idle time.

## Etude: issuer roles and upgrading a server

Roles: `admin`, `member` (the `key create` default), `machine`. Give each key its own
file under `srv/` and a `c.sh KEY args...` wrapper that cds into the lab and sets
`ETUDE_HOME=home-KEY`, `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY="$(cat srv/KEY)"`. Drive the
real CLI: a member's `limit set`, `pool add`, `machine off`, `rent` and `terminate` each
print `server_key_role_refused` with a `fix:` line; `cancel` or a `--resume --until N`
launch of another owner's run prints `run_owner_mismatch`; a machine key reads nothing.
`etude machine join` with a member key says `cannot send machine heartbeats`. A pool
needs a join token (`server token create --owner hosts --machine mini --pool mini`), not
a key, for `etude machine join`; rejoining revokes that machine's earlier keys.

To check an upgrade, `git archive $(git merge-base HEAD origin/main)` into a second lab
whose `etude-sdk` path points there, run its `server upgrade` and keys (`operator`), queue
runs with the pool's machine off, cancel one, join a host and finish a few, stop
everything, `cp -cR srv/home srv/home-preupgrade`, then run the new lab's `server upgrade`.
Expect every old key `revoked` (`etude server key list`), `server_key_revoked` from old
keys, history, limits and `etude logs --run` still reading, and a queued run whose owner
has no new key failing at dispatch (read `etude logs --run`; a new key plus `launch --resume`
recovers it). A launch refused for spending leaves no run when `etude launch FILE` quotes
first: make one by calling `etude.launch.client.server().launch(Job(...), rent=ONDEMAND)`
under a tiny `limit set`, then read `etude logs --run EXPERIMENT/NAME@0`. Experiment cards
on `/` must read `1 cancelled` for a run cancelled before it started, and redraw from
`queued` in about four seconds with one page load.

## Etude: Colab without spending

Quotes and availability do not assign a VM. A plain `launch` queues work the
provisioner may place immediately, so use only `--quote` in this check.
Use the RunPod Doppler wrapper and lab `ETUDE_HOME`, install `etude-sdk[server]`,
and copy `~/.etude/colab-token.json` into the lab home with `umask 077`. Delete the copy afterwards.

```sh
etude provider set colab --kind colab --storage r2          # $0/CU; add --usd-per-unit 0.10 for a priced account
etude ondemand add colab-l4 --provider colab --gpu L4 --max 1 --max-usd-per-hour 0.30
etude availability colab-l4                                 # latest cached offer
etude launch experiment.py --rent colab-l4 --quote
```

The account carries other sessions' assignments: never unassign what you did not create.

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
`etude-sdk[server]` in the lab for S3 access.
AWS keys come from the SSO role, Lambda keys from Doppler:

```sh
eval "$(aws configure export-credentials --format env)"
doppler run -p etude -c prd --only-secrets LAMBDA_API_KEY --only-secrets LAMBDA_TERMINATE_KEY -- CMD
etude storage add west --bucket etudefantasia --prefix manabot/etude-launch/qa-TASK --provider s3 --region us-west-2
etude provider set aws --kind ec2 --storage west
etude ondemand add t4 --provider aws --gpu T4 --max 1 --max-usd-per-hour 0.70
etude availability t4                     # g4dn.xlarge ... $0.5438/hour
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
the fetched file should list both attempt ids.
