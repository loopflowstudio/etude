// Visible tabs refresh the rail and the page from one observation.
(() => {
  const hasRail = Boolean(document.getElementById("experiment-rail"));
  const {id, dataset: {refresh, version: initialVersion}} = document.querySelector("[data-refresh]:not(#experiment-rail)")
    || document.getElementById("experiment-rail");
  const railOnly = id === "experiment-rail";
  const error = document.getElementById("status-error");
  const statusPath = location.pathname.replace(/\/$/, "") + "/status";
  const path = railOnly || initialVersion ? location.pathname : statusPath;
  let submitting;

  document.addEventListener("submit", event => {
    if (!event.target.matches("form.control")) return;
    if (submitting) {
      event.preventDefault();
      return;
    }
    submitting = event.submitter;
    if (submitting) submitting.disabled = true;
  });
  window.addEventListener("pageshow", () => {
    if (submitting) submitting.disabled = false;
    submitting = undefined;
  });

  function replace(current, next) {
    const focus = document.activeElement;
    const inside = current.contains(focus);
    const href = inside && focus.getAttribute("href");
    const focusedId = inside && focus.id;
    const {scrollLeft, scrollTop} = current;
    current.replaceWith(next);
    if (focusedId) next.querySelector("#" + CSS.escape(focusedId))?.focus({preventScroll: true});
    else if (href) next.querySelector(`a[href=${CSS.escape(href)}]`)?.focus({preventScroll: true});
    next.scrollTo(scrollLeft, scrollTop);
  }

  const experimentTabs = document.getElementById("experiment-tabs");
  const charts = id === "experiment-status" && typeof drawCardCharts === "function";
  const draw = () => (experimentTabs ? drawRunCurves : drawCardCharts)(document.getElementById(id));

  function isDark() {
    const root = document.documentElement;
    if (!root) return false;
    if (root.dataset?.theme === "dark") return true;
    if (root.dataset?.theme === "light") return false;
    return Boolean(typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: dark)").matches);
  }
  function syncThemeButton() {
    const btn = document.getElementById("theme-toggle");
    if (btn) btn.textContent = isDark() ? "Day room" : "Evening room";
  }
  syncThemeButton();
  document.addEventListener("click", event => {
    if (!event.target || event.target.id !== "theme-toggle") return;
    const next = isDark() ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("etude-theme", next); } catch {}
    syncThemeButton();
    if (charts && typeof destroyCharts === "function") {
      destroyCharts();
      draw();
    }
    const iframe = document.getElementById("report");
    if (iframe && iframe.contentDocument?.documentElement) {
      iframe.contentDocument.documentElement.dataset.theme = next;
    }
  });

  function refreshCards(current, next) {
    const mounted = [...current.querySelectorAll(".experiment-card")];
    const incoming = [...next.querySelectorAll(".experiment-card")];
    const byName = new Map(mounted.map(card => [card.dataset.experiment, card]));
    const sameLayout = mounted.length === incoming.length && incoming.every((card, i) =>
      card.dataset.experiment === mounted[i].dataset.experiment &&
      card.closest("section").id === mounted[i].closest("section").id
    );
    for (const card of incoming) {
      const old = byName.get(card.dataset.experiment);
      if (!old) continue;
      byName.delete(card.dataset.experiment);
      if (old.dataset.chartVersion === card.dataset.chartVersion) {
        replace(old.querySelector(".card-status"), card.querySelector(".card-status"));
        if (!sameLayout) card.replaceWith(old);
      } else {
        destroyChart(old.querySelector(".card-plot"));
        if (sameLayout) replace(old, card);
      }
    }
    for (const card of byName.values()) destroyChart(card.querySelector(".card-plot"));
    if (sameLayout) current.dataset.version = next.dataset.version;
    else replace(current, next);
  }

  function showExperimentTab() {
    const report = document.getElementById("report");
    report.hidden = location.hash !== "#report";
    if (!report.hidden && !report.hasAttribute("src")) report.src = report.dataset.src;
    for (const link of experimentTabs.querySelectorAll("a")) {
      if (link.hash === (report.hidden ? "#status" : "#report")) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    }
  }

  function rememberSelection() {
    const pick = document.querySelector(".run-detail nav a[aria-current]");
    if (pick && location.search !== pick.search) history.replaceState(null, "", pick.search + location.hash);
  }

  if (experimentTabs) {
    showExperimentTab();
    rememberSelection();
    window.addEventListener("hashchange", () => {
      showExperimentTab();
      if (location.hash !== "#report") draw();
    });
  }

  if (charts) {
    draw();
    let frame;
    window.addEventListener("resize", () => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(draw);
    });
  }
  const output = document.getElementById("retained-output");
  if (output) output.scrollTop = output.scrollHeight;

  async function fragment(url) {
    const response = await fetch(url);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const template = document.createElement("template");
    template.innerHTML = await response.text();
    return template.content.firstElementChild;
  }

  async function check() {
    let navigating = false;
    try {
      if (document.hidden || submitting) return;
      const current = document.getElementById(id);
      const {version} = current.dataset;
      const params = new URLSearchParams(location.search);
      if (railOnly || version) params.set("observe", "1");
      const mounted = experimentTabs && document.querySelector(".run-curves");
      if (mounted) params.set("curves", mounted.dataset.generation);
      let next = await fragment(params.size ? path + "?" + params : path);
      if (!railOnly && (next?.id !== id || (version && !next.dataset.version))) throw new Error("Invalid observation");
      // Changed experiment cards are fetched whole and redrawn in place; other versioned pages reload.
      const changed = version && next.dataset.version !== version;
      if (changed && charts) {
        next = await fragment(statusPath);
        if (next?.id !== id || !next.dataset.version) throw new Error("Invalid observation");
      }
      if (document.hidden || submitting) return;

      if (hasRail) {
        const nav = next.nextElementSibling;
        if (nav?.id !== "experiment-rail") throw new Error("Missing navigation");
        replace(document.getElementById("experiment-rail"), nav);
        syncThemeButton();
      }
      if (version && !charts) {
        if (changed) {
          location.reload();
          navigating = true;
          return;
        }
        current.textContent = next.textContent;
      } else if (version) {
        refreshCards(current, next);
        if (changed) draw();
      } else if (!railOnly) {
        const curves = next.querySelector(".run-curves");
        const keep = mounted && curves && curves.dataset.generation === mounted.dataset.generation;
        if (keep) curves.replaceWith(mounted);
        const oldOutput = current.querySelector("#retained-output");
        const follow = !oldOutput || oldOutput.scrollHeight - oldOutput.clientHeight - oldOutput.scrollTop < 2;
        const scroll = oldOutput?.scrollTop;
        replace(current, next);
        if (experimentTabs) rememberSelection();
        if (charts && !keep) draw();
        const tail = next.querySelector("#retained-output");
        if (tail) tail.scrollTop = follow ? tail.scrollHeight : scroll;
      }
      error.textContent = "";
    } catch (cause) {
      error.textContent = `Status refresh failed: ${cause.message}. Showing the last observation.`;
    } finally {
      if (!navigating) setTimeout(check, Number(refresh));
    }
  }
  setTimeout(check, Number(refresh));
})();
