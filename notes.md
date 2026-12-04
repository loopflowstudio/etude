# Task f4109f — Working Notes (Exploration)

## Recorded direction & remarks (Jack Heart)

- **2026-11-26 (Task brief):**
  > "Looking at how Modal inference has succeeded, can we make it so that Etude is kind of a similar thing? If you're designing evals you have a single version of the product, always, that may only work for RL agents or something like that. Maybe more specific but you basically implement the one-play, play-many function and then we do batch inference. Maybe it's two functions: you implement train and play-many so you implement train and inference or something.
  >
  > I think it's not that different than us but what can we learn from Modal's success in terms of:
  > - what to make the developer experience like on Etude
  > - how to market what we built
  > - what do we need to build in order to be as useful as them?"

- **2026-11-26 (after Round 1):**
  > "what is the equivalent if the fast loafing fileststemnthat modal built to make eval inference really fast, on a level rhat can only be matched with a hige infra project, ahaf does it take specifovallt *multi agent rl* maybe multi agent robotics speciciallg"
  > "give this plan a report card first"
  > "what does the robot inference space look like right now"
  > "For robotics lab, would this multi-simulator be infra because they may want to use a mix themselves, or mor likely each lab picks one and better to get the best fit for their stack"
  > "lets go for round 2 of exploren ow"

- **2026-11-26 (after Round 2):**
  > "ok. lets focus on Zero-Copy Rollout Plane for now"

- **2026-11-26 (after Round 3):**
  > "for pure manabot, whic of 2 an 3 actually elps the most"
  > "ok, so lets start with design 1 but look at design 2 as the current goal?"

- **2026-11-27 (Synthesis / Softmax & Cloud App discussion):**
  > "which of these visiosn fit best with teh etude cloud app"
  > "Vision III looks like it competes the most with softmax's vision?"
  > "that said, a world of \"submit your own manabot and compete in magic tournaments with your agents\" is kinda cool"
  > "which of htese lead to possible futures: - multi-agent RL eval infra - training and eval system for real times music AIs"
  > "the thing i definitely want to differentiate from softmax on is:
  > (a) they think that llm systems are living beings. i dont. i am turned off by their head-up-their-own-ass philosophy not grounded in any real reality
  > (b) they seem to have pivoted to mostly encouraging people to have coding agents write player scripts rather than actually training custom agents RLs"
  > "so now produce another doc that goes through all hte ideas, grouped in whatever way makes sense given what we've talkeda bout as the future overall direction for etude (with teh biggest emphasis on the experiment-data-model work planning app with an auto reserach lab, and lesser emphasis on the diverge from softmax / music / robotics possible further specializations) and the tradeoffs of incluing the min the mediumterm roadmap. dont worry about cost to build."
  > "so for phase 1 do we already have the tasks we need or is there more to file for step1"
  > "i think step 2 was what i initially intendedthis task to be acoyr" → clarified: "the latter" (filing all 6 missing Phase 1 DX / auto-research / cloud-hub / receipts Tasks as children of `f4109f`).
  > "GPU loop implies just keeping a GPU rented at all times. I kind of agree that, for the right customer, that could be an appealing policy but I don't think it's the right thing for us right now" → abandoned `03553c` (`etude dev --gpu --idle 15m`).
  > "Okay which of those should we start now?" → "start tose two" (`b2fca5` `etude check` + `etude guide`, and `EXP-61` standing experiment spending limit).
  > "ok, ready to laucnch the next batch?" → "ok launch the first two" (`4b5103` minimal author surface & imperative `Experiment`/`Arena`, and `a3b541` zero-config `etude run`).

## Exploration rounds

- **Round 1:** Broad product bets (Two-Function Eval Engine vs Modal DX on BYO GPUs vs Always-Warm Shared Arena vs Managed Etude Cloud).
- **Round 2:** Deep-infra moat bets (Zero-Copy Rollout Plane vs Smart Adaptive Arena vs Deterministic RTC VLA Runtime vs Unified Fused-World Cloud).
- **Round 3 (`scratch/explore.html`):** Deep dive holding **Zero-Copy Rollout Plane** fixed and comparing four distinct transport / process-topology / API designs.

## Open threads (not yet decided)

- Exact transport mechanism for Zero-Copy Rollout Plane (in-process vs POSIX SHM ring vs dual SHM + CUDA IPC/DLPack vs standalone `etude-bus`).
- Whether cross-venv isolation (e.g., PyTorch sim ↔ JAX policy) is required in v1.
- Exact author tensor schema contract (fixed-shape typed buffers vs variable/ragged observations vs arbitrary Python fallback).
- Positioning & onboarding path once the eval plane is chosen.
- **Round 5 (`scratch/explore.html`, source `scratch/explore.page.html`):** DX / API surface / CLI / positioning with transport held fixed. Five worlds by mechanism: Nothing New To Learn (adapters), Lab Notebook, Receipts, Agent's Runner, Open Arena (radical). Recommendation and open questions in `scratch/questions.md`; no choice made.
