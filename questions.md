# Task f4109f — open questions (Round 5: DX, API surface, CLI, positioning)

Page: [scratch/explore.html](explore.html) (source `scratch/explore.page.html`). Nothing is decided;
the choice is open.

## The five worlds

Transport (EXP-77, `6db832`, `fddc05`) held fixed. Round 4's decorators, convention-inferred jobs
and CLI collapse were deliberately not repeated.

1. **Nothing New To Learn** — PettingZoo/Gymnasium envs are games via a shipped `play_many`; a
   wandb-shaped shim is tracking; an outsider writes only `load`. Medium.
2. **The Lab Notebook** — one `Experiment` object over `etude.launch.client` and
   `etude.eval.query`; CLI becomes its shadow; Colab hero demo. Medium.
3. **Receipts** — gallery of runnable experiments, each with a published report and bill, rerun
   on a schedule; `etude new NAME`. Small, plus running cost.
4. **The Agent's Runner** — the CLI's reader is a coding agent: `etude check` with fixes in the
   errors, a person-set standing allowance, JSON reads. Small.
5. **Open Arena (radical)** — a game author publishes `play`, anyone enters with `load` on their
   own machine; paired seeds make every lab's results joinable. Large; leans on Design 2.

## Recommendation (mine, not a decision)

Build World 1, show it through World 3, add World 4's `etude check` and standing allowance as
riders, and keep World 5 as the direction the others must not block. Weakest point: World 1 does
nothing for Manabot and bets on which ecosystem to adopt first.

## Open questions

1. Which world first (or which combination)?
2. Who is the first outside user: PettingZoo/CleanRL, PufferLib/vector envs, LLM-agent evals,
   a robotics lab, or Manabot only for now? Decides World 1's first adapter and World 3's lead.
3. Is the CLI's primary reader a person, their agent, or both with the person first?
4. If agents write most experiment files, does the 123-line explicit file still need to shrink,
   or does it need to be checkable?
5. May Etude ship game-stepping code (an adapter owning `reset`/`step`, taking the author's
   `act`), given "you own the game rules"?
6. Should reports be publishable to etude.gg as an explicit command: for users, for Etude's own
   gallery only, or not at all?
7. Which sentence should a stranger repeat? (five candidates on the page)
8. If receipts are kept true by scheduled reruns, how many dollars a week may that use?

## Assumptions made while drafting

- Mock outputs and gallery figures on the page are illustrative, not measured.
- "Cannot overspend" (World 4) and receipts (World 3) are worded against `docs/limits.md`: caps
  bound admitted rental allocations, not provider bills. Either wording follows that or the
  guarantee is tightened; not assumed either way.
- `scratch/explore-neon.html` appeared during this run from elsewhere; left untouched.
