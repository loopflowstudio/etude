# Etude Design

One visual and interaction language for `lab.manabot.gg`, `etude server`,
published Markdown/notebook reports (`etude.awesome-reports`), and
self-contained `etude report` HTML exports. Every CSS value lives in
`src/etude/page_assets/page.css` (and the chart canvas tokens read by
`src/etude/page_assets/charts.js`).

Built on the discipline of `loopflow/DESIGN.md`, `manabot/academy/ui/DESIGN.md`,
and the anti-pattern catalog at `impeccable.style/slop/`. Every rule here is
concrete enough to audit visually or enforce in `tests/test_design.py`.

```permitted
families: Libre Baskerville, Atkinson Hyperlegible Next, Spline Sans Mono
fallbacks: Baskerville, Georgia, serif, -apple-system, BlinkMacSystemFont, sans-serif, ui-monospace, SFMono-Regular, Menlo, monospace
sizes: 12/16, 13/18, 14/20, 17/29, 22/28, 28/34, 34/42
weights: 400, 500, 600, 700
radii: --radius-xs, --radius-sm, --radius-md, --radius-full
shadows: --shadow-tip, --shadow-drawer
```

---

## 1. Product context and two surfaces

`lab.manabot.gg` serves two distinct reader tasks inside one calm architecture:

1. **Read (`/reports` and `/reports/<slug>`):** Long-form scientific findings
   compiled from Markdown, `.py` notebooks, or Colab `.ipynb` files. The reader
   wants uninterrupted prose (`64ch` measure), crisp tables, wide self-described
   live figures, and reproducible code tucked behind a disclosure until needed.
2. **Inspect & Operate (`/`, `/experiments/<name>`, `/runs/<uid>`, `/machines`):**
   Live evaluation curves, matchup heat matrices, population standings, training
   diagnostics, and — only when diagnosing an attempt — raw run tables and
   retained console logs.

Both surfaces share one **Velvet Spine** shell: a quiet deep-velvet left
navigation rail paired with a flat, hairline-divided reading and figure sheet.
No rounded SaaS cards, no trapped `80vh` report iframes, no competing chrome.

---

## 2. Visual hierarchy and attention budget

Every screen has **one primary focal point**. Spend scale, whitespace, and
position to establish hierarchy; spend colour last.

### Four hierarchy levels

1. **Subject:** The page title (`34/42` upright serif) and the primary
   evaluation curve or heat matrix. On `/`, the active experiment's primary
   curve sits front and center rather than hidden inside a small grid card.
2. **Explanation:** One to two plain sentences immediately below each heading
   (`14/20` sans, `--ink-2`, max `66ch`) telling the reader what is compared,
   what the axes measure, and what the reference line or colour ramp means.
3. **Structure:** Secondary figures, heat matrices, findings lists, and data
   tables separated by a single `1px solid var(--border)` hairline rule and
   generous vertical breathing room.
4. **Quiet metadata and escape hatches:** Dates, match counts, *"Explore all
   metrics"*, *"Show Python query"*, and raw run diagnostics. Set in `--ink-3`
   (still ≥ 4.5:1 contrast for readable text) so they never compete with the
   data.

### Hierarchy laws

- **Prefer graphs and heat matrices over disembodied numbers.** Never display an
  oversized standalone KPI (`0.598`, `1248`, `99.9%`) detached from its curve,
  distribution, confidence interval, or reference baseline.
- **Human meaning on the surface; machine IDs on demand.** Show plain titles,
  human schedule labels (`Annealed cooldown (τ = 0.5)`), and concise takeaways
  on overview and report pages. Keep raw run UIDs, commit hashes, and
  parameterized run slugs (`evals-3907a91c681e`, `cooldown-from-10k-tau05@68101`)
  inside **Runs & console** and collapsed provenance blocks.
- **Never stack kickers or badges above a heading.** No uppercase eyebrow
  labels, tiny numbered prefixes (`01`, `02`), or status pills sitting above
  `h1`/`h2`. Put status calmly beside or below the title in plain words.
- **Strict heading progression.** `h1` → `h2` → `h3`; never skip levels to pick
  a font size.
- **Law of Proximity.** Every heading has at least **2× more space above it than
  below it** (e.g. `40px` above an `h2`, `12px` below it), so headings always
  visually belong to the content they introduce, never to the previous section.
- **Balanced wraps, no orphan stubs.** Apply `text-wrap: balance` on headings
  (`h1, h2, h3`) and `text-wrap: pretty` on body paragraphs. Never use
  `text-align: justify`.

---

## 3. Selection, navigation, and interactive states

Selection must be unmistakable without shouting. **Colored leading-edge stripes
(`border-left: 2px/3px solid ...`) are banned everywhere** — on sidebar rows,
selected table rows, report findings, and alert banners. They are the clearest
AI-slop tell and create visual noise beside clean typography.

Each control family has one exact state contract:

| Control | Rest | Hover | Current / Selected | Focus (keyboard) |
|---|---|---|---|---|
| **Velvet spine nav (`#experiment-rail a`)** | `--velvet-muted`, weight `400`, transparent ground, no border | `--velvet-ink`, subtle `--velvet-hover` fill (`--radius-sm`) | `--velvet-ink`, weight `600`, quiet `--velvet-active` tonal fill (`--radius-sm`), **zero border or stripe** | `2px solid var(--brass)` offset `2px` |
| **Horizontal tabs (`nav.tabs a`)** | `--ink-2`, transparent `2px` bottom rule | `--ink` | `--ink`, weight `600`, `2px` bottom rule in `--accent` seated on the `1px` bar divider | `2px solid var(--accent)` offset `2px` |
| **Segmented control (`.seg button`)** | `--ink-2` on `--surface-muted` track (`1px solid var(--border)`, `--radius-sm`) | `--ink` | `--ink`, weight `600`, solid `--surface` fill (`--radius-xs`, `1px solid var(--border)` subtle edge) | `2px solid var(--accent)` offset `-2px` |
| **Series legend toggle** | Inline swatch + `--ink` label (no bordered box) | Subtle underline on label | Dimmed (`opacity: 0.35`) when hidden; full opacity when visible | `2px solid var(--accent)` offset `2px` |
| **Selectable table row** | Transparent ground, `1px solid var(--border)` bottom rule | `--surface-tint` fill | `--accent-soft` fill + weight `600` on row's primary link (**zero left stripe**) | Row link focus ring |
| **Action link** | `--accent-ink` with quiet bottom underline (`text-underline-offset: 3px`) | Full-strength underline | — | `2px solid var(--accent)` offset `2px` |
| **Button (default / primary)** | Default: `--surface`, `1px solid var(--border-strong)`, `--ink`, `--radius-sm`, `30px` min height. Primary (max one per view): `--velvet` / `--velvet-ink` (Day) or `--accent` / `--on-accent` (Evening) | Default: `--surface-tint`. Primary: slight contrast step | Pressed / disabled: `opacity: 0.6` | `2px solid var(--accent)` offset `2px` |

### Findings, notes, and warnings (no side-tab stripes)

- **Report Finding lead (`.finding-lead`):** Set apart by typography and
  horizontal hairline framing — `18/30` upright serif, `24px` vertical padding,
  `1px solid var(--border-strong)` top rule and `1px solid var(--border)` bottom
  rule, zero left border, zero background box.
- **Operational notes and warnings (`.note`, `p[role=status]`, `.provisioner-warning`):**
  Quiet `1px` bordered surface (`--warn-wash` or `--bad-wash` fill with a
  matching `1px` tinted border, `--radius-sm`, `10px 14px` padding) and a plain
  bold sentence-case lead word (**Note**, **Warning**, **Error**). Never a thick
  `3px` left accent stripe.

---

## 4. Typography

Two visible editorial voices across every page, plus monospace confined strictly
to code and console output:

1. **Library serif — `Libre Baskerville`** (bundled SIL OFL WOFF2 `400`, `700`,
   `400 italic`; fallback `Baskerville, Georgia, serif`):
   - Brand wordmark, page titles (`h1`), section/figure titles (`h2`), and
     long-form report prose.
   - **Always upright Roman for headings.** Never italic serif display titles.
   - Chosen for its 1757 British Enlightenment scientific-press authority, crisp
     vertical stress beside hairline rules, and screen legibility on dark velvet.
2. **Quiet interface sans — `Atkinson Hyperlegible Next`** (bundled SIL OFL
   variable `400–600` + italic, reused from Loopflow; fallback `-apple-system,
   BlinkMacSystemFont, sans-serif`):
   - Navigation, figure explanations, chart axes and tick labels, legends,
     tables, dates, scores, Elo intervals, segmented controls, and buttons.
   - `body` sets `font-variant-numeric: tabular-nums` so columns of scores,
     clocks, and live timestamps align without switching to monospace.
3. **Code voice — `Spline Sans Mono`** (bundled SIL OFL, reused from Loopflow;
   fallback `ui-monospace, SFMono-Regular, Menlo, monospace`):
   - **Only** inside collapsed Python/SQL code disclosures, config blocks,
     retained console tails, and explicit copyable file keys or run UIDs inside
     the Runs inspector.
   - **Never** for dates, percentages, win rates, Elo numbers, matrix cells,
     axis labels, prose, headings, or navigation.

### Voice scale (7 steps, minimum `12px`)

| Voice | Family & Weight | Size / Line | Role |
|---|---|---|---|
| `type-title` | Libre Baskerville 400 | `34/42` | Primary page title (`h1`, max one per screen) |
| `type-heading` | Libre Baskerville 400 | `28/34` | Secondary page title or major report section |
| `type-figure` | Libre Baskerville 400 | `22/28` | Figure title, heat matrix heading, `h2` |
| `type-prose` | Libre Baskerville 400 | `17/29` | Long-form report body text (`max-width: 64ch`) |
| `type-body` | Atkinson Next 400 / 600 | `14/20` | Default UI text, figure descriptions, table cells |
| `type-label` | Atkinson Next 500 / 600 | `13/18` | Sidebar links, tabs, buttons, table headers, legends |
| `type-caption` | Atkinson Next 400 | `12/16` | Chart axis ticks, ramp legends, footnotes |
| `type-code` | Spline Sans Mono 400 | `12/16` | Code blocks, console output, config, raw keys |

- **Sentence case everywhere** (`Open experiments`, `Matchup win rate`, `Runs
  and console`). Never `text-transform: uppercase`. Capitalize only true
  acronyms (`UTC`, `GPU`, `VRAM`, `KL`, `Elo`, `FDN`).
- **No wide tracking on body or UI text.** Leave sans tracking at `0`; keep
  serif display tracking between `0` and `-0.015em`.

---

## 5. Colour system — Velvet Green

Adapted from `manabot.growth/.lf/scratch/essay-velvet.html` so `manabot.gg` and
`lab.manabot.gg` belong to the same London-library world. Two first-class rooms,
following `prefers-color-scheme` with an explicit persisted toggle
(`data-theme="light|dark"`). **Flat, honest grounds only — zero ambient
radial-gradient halos or spotlights.**

### Grounds, velvet spine, inks, and accents

| Token | Day (Moss Paper) | Evening (Velvet Library) | Role |
|---|---|---|---|
| `--velvet` | `#142c23` | `#0d1d17` | Velvet left spine ground |
| `--velvet-hover` | `#1b392e` | `#142a21` | Spine link hover wash |
| `--velvet-active` | `#224538` | `#1b382c` | Spine current item wash (no border/stripe) |
| `--velvet-border` | `#274c3e` | `#214034` | Hairline divider inside/beside spine |
| `--velvet-ink` | `#f0f4f1` | `#eef3ef` | Primary ink on velvet (≥ 12:1 on `--velvet`) |
| `--velvet-muted` | `#bfd2c7` | `#b4c7bc` | Secondary ink on velvet (≥ 8:1 on `--velvet`, green-tinted — never muddy gray) |
| `--page` | `#f6f8f5` | `#11241d` | Outer canvas ground (whisper moss, zero beige) |
| `--surface` | `#ffffff` | `#162e25` | Primary reading & figure sheet |
| `--surface-tint` | `#eff3ee` | `#132820` | Table row hover, subtle recessed band |
| `--surface-muted` | `#e8efe7` | `#0d1c16` | Segmented control track, code/console wells |
| `--border` | `#d8e0d7` | `#244437` | Standard 1 px structural hairline |
| `--border-strong` | `#b6c4b5` | `#376150` | Table header underline, control edges, figure rules |
| `--ink` | `#161f1a` | `#ebf0ec` | Primary reading ink (≥ 14:1 on `--surface`) |
| `--ink-2` | `#3c4a42` | `#b6c5bc` | Secondary prose, figure descriptions (≥ 7:1) |
| `--ink-3` | `#5a6960` | `#8da397` | Quiet captions, axis ticks, timestamps (≥ 5:1) |
| `--accent` | `#1b4332` | `#8ec9a8` | Active tab rule, focus ring, primary action |
| `--accent-ink` | `#1b4332` | `#9ed4b6` | Interactive link text (≥ 7:1) |
| `--accent-soft` | `#e4eee8` | `#1b382c` | Selected table row & active segment tint |
| `--on-accent` | `#f0f4f1` | `#0d1d17` | Text on solid accent fills |
| `--brass` | `#8a6c2e` | `#d2b26e` | Reference lines on charts, keyboard focus on velvet |

### Semantic status and data-visualization tokens

- **Status (`--live`, `--good`, `--warn`, `--bad`, each with `-ink` and `-wash`):**
  Rendered as a `7px` circle beside a plain sentence-case word (`Open`,
  `Promoted`, `Failed`). Never loud pill columns; rejected experiments are normal
  science and stay calm.
- **Job series (`--j1`–`--j8`):** Archival, colourblind-considerate pigments
  assigned strictly in declared job order (never by rank). Baseline job is drawn
  dotted in its own hue.
  - Day: `--j1 #1b4332` (velvet pine), `--j2 #b55928` (burnt sienna), `--j3 #245a8a`
    (Prussian blue), `--j4 #8a6c2e` (antique brass), `--j5 #7a4576` (plum),
    `--j6 #216e6b` (verdigris), `--j7 #6b5847` (umber), `--j8 #48698c` (slate).
  - Evening: lifted pastel-mineral equivalents holding ≥ 4.5:1 against `#162e25`.
- **Heat matrices (`--div-neg`, `--div-mid`, `--div-pos`, `--seq-hi`):** Cells
  whose 95% interval spans the reference fade toward `--div-mid`; cell ink is
  chosen automatically for ≥ 4.5:1 contrast (`inkOn()`).
- **WUBRG bookmark thread (`--pip-hairline`):** The `2px` smooth printed-mana
  hairline (`#efe3b6 → #a9c7ec → #b9aec3 → #eba98c → #a7d29b`) appears **once**
  per screen — directly beneath the brand header in the velvet spine — tying
  `lab.manabot.gg` to `manabot.gg` and `academy.manabot.gg`.

---

## 6. Space, shape, elevation, and motion

- **4 px grid** (`4, 8, 12, 16, 20, 24, 32, 40, 48`). Avoid monotonous equal
  spacing: bind related items at `4–8px`, headings to content at `12–16px`, and
  major horizontal bands at `32–44px`.
- **Hairline geometry, zero nested cards:** Major bands, figure plates, and
  tables are bounded by `1px solid var(--border)` rules (`border-radius: 0`).
  Radii are reserved for small interactive controls:
  - `--radius-xs: 2px` — matrix cells, histogram bars, active segment inner pill
  - `--radius-sm: 4px` — buttons, inputs, sidebar active wash, segmented tracks, notes
  - `--radius-md: 6px` — floating chart tooltips
  - `--radius-full: 9999px` — `7px` status dots only
- **Elevation law:** Nothing flat on the page casts a shadow. Only two floating
  layers cast shadows, and both are **100% opaque** (`var(--surface)`):
  - `--shadow-tip` (chart hover tooltip)
  - `--shadow-drawer` (modal slide-over scorecard drawer)
  Zero `backdrop-filter: blur(...)` anywhere.
- **Motion:** `100ms ease-out` for colour/opacity transitions; `180ms
  cubic-bezier(0.2, 0, 0, 1)` for drawer entrance. Zero spring/bounce overshoot,
  zero infinite or pulsing animations, zero layout shift on 5-second refreshes.
  `@media (prefers-reduced-motion: reduce)` removes all motion.

---

## 7. Data visualization and self-described figures

- **Every figure explains itself:** Title (`22/28` serif) + 1–2 sentence plain
  explanation (`14/20` sans) directly above the canvas or matrix.
- **Explicit axes and references:** Both X and Y axes carry legible `12px`
  `Atkinson Hyperlegible Next` labels and tick values. Reference lines use
  dashed `--brass` with a direct inline label (*"50% even vs native-v4"*).
- **Front-and-center open experiments:** Open experiments on `/` render as
  full-width figure bands (`250px` plot height) with clean human legend labels;
  completed experiments follow calmly below.
- **Self-contained exports:** `etude server` serves bundled WOFF2 fonts from
  `/static/fonts/` (`Cache-Control: public, max-age=31536000, immutable`).
  Offline `etude report` single-file exports reference the same `@font-face`
  declarations and fall back cleanly to system `Baskerville` / system sans with
  zero external CDN calls.

---

## 8. Anti-slop bans (audited against `impeccable.style/slop/`)

Rejected unconditionally across `page.css`, `pages.py`, `charts.js`, and
`page.html`:

- **Visual details:** Side-tab accent borders (`border-left: 2px/3px solid` on
  rows, findings, or alerts); `backdrop-filter` glassmorphism; `1px` border
  paired with wide drop shadow; cards inside cards; hard offset shadows; extreme
  card radii; decorative grid/dot backgrounds; rough inline SVG illustrations.
- **Typography:** Eyebrow/kicker labels above headings; badges above headlines;
  tiny numbered section labels (`01`, `02`); italic serif display headlines;
  sub-`12px` text; skipped heading levels; flat type hierarchy; `text-transform:
  uppercase`; wide tracking on body/UI text; justified text; single font for
  everything; Inter/Roboto defaults.
- **Colour & contrast:** Ambient radial-gradient halos or spotlights on dark
  grounds; purple/blue gradients or neon glow; gradient text; muddy gray text on
  coloured backgrounds; reflex cream/beige palettes; raw colour literals or
  `!important` outside `:root` / `@media print`.
- **Layout & copy:** Disembodied hero KPI blocks; identical card grids for
  unequal content; monotonous spacing; headings closer to the previous section;
  prose wider than `66ch`; trapped `80vh` report iframes; pulsing status dots;
  bounce/elastic easing; em-dash overuse; Unicode status glyphs (`⚠`, `✓`, `✗`)
  where plain words or crisp geometry belong.

---

## 9. Automated enforcement

`tests/test_design.py` enforces this document on every `uv run pytest`:

1. Parses the `permitted` block above and verifies every `font-family`,
   `font-size`, `font-weight`, `border-radius`, and `box-shadow` in
   `src/etude/page_assets/page.css`.
2. Fails on any raw colour literal (`#hex`, `rgb()`, `hsl()`, named colours)
   outside `:root` token definitions, and on any `!important` outside
   `@media print`.
3. Fails on banned anti-slop patterns: `backdrop-filter`, `text-transform:
   uppercase`, `border-left` / `border-inline-start` accent stripes ≥ `2px`,
   `radial-gradient`, infinite animations, and sub-`12px` sizes.
4. Verifies WCAG 2.1 AA contrast (≥ 4.5:1) for every text-on-ground token pair
   in both **Day (Moss Paper)** and **Evening (Velvet Library)** rooms.
5. Visual sign-off at `1440×900`, `1280×800`, and `390×844` in both rooms before
   shipping UI changes.
