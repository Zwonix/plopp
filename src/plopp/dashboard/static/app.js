(() => {
  "use strict";

  const I18N = {
    sv: {
      auth_title: "Autentisering krävs",
      auth_sub: "Ange dashboard-token för att öppna denna läsvy.",
      auth_error: "Ogiltigt token, försök igen.",
      auth_submit: "Lås upp",
      readonly_badge: "LÄSLÄGE",
      reconnecting: "Återansluter...",
      simple: "Enkel",
      advanced: "Avancerat",
      show_happening: "Händer just nu",
      export_btn: "Exportera",
      tab_overview: "Översikt",
      tab_arena: "Orderbok & Simulator",
      tab_telemetry: "Telemetri & Avbrott",
      tab_research: "Forskning & Mål",
      empty_title: "Inga data än, recordern startar...",
      loading_obs: "Läser in observatoriets realtidsdata...",
      empty_sub: "Väntar på att de första marknadsflödena ska sparas.",
      system_status: "SYSTEMSTATUS",
      uptime_24h: "Upptid 24h",
      since_incident: "Senaste problem",
      quality_lbl: "Datakvalitet",
      live_window_chip: "AKTIVT FÖNSTER",
      just_now_title: "Bitcoin 15-minutersmarknad",
      up_down_explain: '"Up" betyder att BTC-priset slutar högre (eller lika) vid fönstrets slut än vid start.',
      time_left: "kvar",
      price_to_beat: "Pris att slå",
      current_btc: "Aktuellt BTC-pris",
      diff_lbl: "Skillnad mot mål",
      traj_title: "BTC-rörelse & marknadens Up-chans",
      leg_strike: "Målpris",
      recording_goal: "Inspelningsmål (minst 21 dagar, mål 28)",
      days_unit: "dagar",
      leg_complete: "Komplett",
      leg_partial: "Pågående",
      leg_gaps: "Luckor",
      holdout_flag: "75% gräns · Orörd holdout",
      feeds_title: "Datakällor & hälsa",
      feeds_sub: "Pulsen visar inkommande meddelanden i realtid. Hovra eller klicka på termer med streckad underlinje.",
      collected_title: "Insamlat hittills",
      collected_sub: "Sammanställning av inspelade fönster och mekanisk kvalitet enligt Amendment 1.",
      cnt_markets: "15m marknader",
      cnt_resolved: "Avgjorda utfall",
      cnt_book_updates: "Orderboksuppdateringar",
      cnt_trades: "Avslut i buffert",
      outcomes_tally: "Utfall hittills (Up vs Down)",
      power_title: "Statistisk styrka (Module J)",
      honest_disclaimer: "Tidiga siffror är INTE bevis på en edge. Slutsatser dras först efter avslutad inspelning och ett enda test på orörd holdout-data.",
      sim_title: "Interaktiv kostnads- & djupkalkylator",
      sim_sub: 'Simulerar vad som händer om du köper "UP" direkt i den riktiga orderboken just nu (inklusive avgift).',
      sim_order_size: "Orderstorlek:",
      sim_avg_fill: "Snittpris (book walk)",
      sim_slip: "Prisglidning (slippage)",
      sim_fee: "Taker-avgift",
      sim_breakeven: "Krävd vinstchans",
      ob_title: "Live orderbok (kumulativt djup)",
      ob_tip: "Så här mycket kan du köpa eller sälja vid varje prisnivå.",
      poly_ob_lbl: "Polymarket (Up-kontrakt)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      ladder_title: "Polymarket Orderboksstege (Topp 8 nivåer)",
      ladder_sub: "Visar antal kontrakt på bästa köp- och säljbud.",
      tape_title: "Live-avslut (Senaste affärer)",
      tape_sub: "Strömmade avslut från Polymarket & Binance.",
      timing_title: "Hastighet & tidssynk",
      timing_why: "Mäter hur snabbt vår server når börserna — avgör om prisändringar hinner utnyttjas innan andra reagerar.",
      clock_dial_title: "Klockavvikelse (NTP)",
      safe_zone: "Säker zon (±50ms)",
      incidents_title: "Luckor & avbrottsradar",
      incidents_sub: "Klicka på en markering i tidslinjen för att se vad som hände och hur det åtgärdades.",
      inc_total: "Avbrottshändelser",
      inc_repaired: "Auto-reparerade",
      inc_downtime: "Total avbrottstid",
      now_lbl: "Nu",
      growth_title: "Datatillväxt & diskutrymme",
      disk_used_lbl: "Använd disk",
      pipeline_title: "Forskningsprotokoll · Var vi är just nu",
      pipeline_sub: "Strikt förregistrerad metod för att förhindra önsketänkande och överanpassning.",
      research_title: "Forskning (Offline-simulering)",
      research_sub: "Registrerade hypoteser, globalt antal försök och ärligaste resultat med 95% konfidensintervall.",
      res_experiments: "Körda experiment",
      res_trials: "Globalt antal försök",
      res_best_roi: "Bästa ärliga ROI",
      res_best_ci: "95% CI (klustrat)",
      th_hyp: "Hypotes",
      th_trades: "Affärer",
      th_brier: "Brier (M / Mkt)",
      th_date: "Datum",
      backtest_warning: "Backtest-resultat är övre gränser, inte prognoser. Inget resultat får styra riktig handel utan godkänt framåtblickande holdout-test.",
      help_title: "Så fungerar det här & Ordlista",
      guide_title: "Studien i 5 enkla steg",
      step1_t: "Spela in (28 d)",
      step1_d: "Systemet sparar alla publika orderböcker och avslut dygnet runt utan handel.",
      step2_t: "Verifiera kvalitet",
      step2_d: "Fönster med luckor > 5 s eller klockfel > 100 ms sorteras bort mekaniskt.",
      step3_t: "Analysera 75%",
      step3_d: "Modeller och kostnader testas endast på data före freeze-datum.",
      step4_t: "Holdout EN gång",
      step4_d: "Orörd framåtdata avgör om en verklig netto-edge finns.",
      step5_t: "Beslut",
      step5_d: "GO / PIVOT / EXTEND / STOP — att stoppa vid noll edge sparar kapital.",
      glossary_title: "Ordlista (enkla förklaringar)",
      happening_title: "Vad som händer just nu",
      ago_prefix: "för",
      ago_suffix: "sedan",
      never_seen: "aldrig mottagen",
      none_yet: "Inga avbrott",
    },
    en: {
      auth_title: "Authentication required",
      auth_sub: "Enter dashboard token to unlock this read-only observatory.",
      auth_error: "Invalid token, please try again.",
      auth_submit: "Unlock",
      readonly_badge: "READ-ONLY",
      reconnecting: "Reconnecting...",
      simple: "Simple",
      advanced: "Advanced",
      show_happening: "Live feed",
      export_btn: "Export",
      tab_overview: "Overview",
      tab_arena: "Order Book & Sim",
      tab_telemetry: "Telemetry & Gaps",
      tab_research: "Research Lab",
      empty_title: "No data yet, recorder starting...",
      loading_obs: "Loading observatory telemetry...",
      empty_sub: "Waiting for the first market feeds to persist data.",
      system_status: "SYSTEM STATUS",
      uptime_24h: "24h Uptime",
      since_incident: "Last incident",
      quality_lbl: "Data quality",
      live_window_chip: "ACTIVE WINDOW",
      just_now_title: "Bitcoin 15-minute market",
      up_down_explain: '"Up" means BTC finishes higher (or equal) at expiry than at window start.',
      time_left: "left",
      price_to_beat: "Price to beat",
      current_btc: "Current BTC price",
      diff_lbl: "Distance vs strike",
      traj_title: "BTC trajectory & implied Up %",
      leg_strike: "Target",
      recording_goal: "Recording goal (min 21 days, target 28)",
      days_unit: "days",
      leg_complete: "Complete",
      leg_partial: "Active",
      leg_gaps: "Gaps",
      holdout_flag: "75% cutoff · Untouched holdout",
      feeds_title: "Data feeds & health",
      feeds_sub: "Waveforms reflect live message flow. Hover or click underlined technical terms.",
      collected_title: "Collected so far",
      collected_sub: "Recorded 15-minute windows and Amendment 1 mechanical quality check.",
      cnt_markets: "15m markets",
      cnt_resolved: "Resolved outcomes",
      cnt_book_updates: "Book updates",
      cnt_trades: "Buffered trades",
      outcomes_tally: "Outcomes so far (Up vs Down)",
      power_title: "Statistical power (Module J)",
      honest_disclaimer: "Early numbers are NOT proof of an edge. Conclusions come only from one final test on untouched holdout data.",
      sim_title: "Interactive Cost & Depth Simulator",
      sim_sub: 'Walks the real live "UP" ask book at your chosen size (including Polymarket fees).',
      sim_order_size: "Order size:",
      sim_avg_fill: "Avg fill (book walk)",
      sim_slip: "Price slippage",
      sim_fee: "Taker fee",
      sim_breakeven: "Break-even win %",
      ob_title: "Live order book (cumulative depth)",
      ob_tip: "How much size rests at each bid/ask price level.",
      poly_ob_lbl: "Polymarket (Up contract)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      ladder_title: "Polymarket Depth Ladder (Top 8 levels)",
      ladder_sub: "Resting share size at best bid and ask tiers.",
      tape_title: "Live Trade Tape (Latest fills)",
      tape_sub: "Streamed trades across Polymarket & Binance.",
      timing_title: "Speed & clock sync",
      timing_why: "Measures how fast our server reaches exchanges — determines whether price moves can be acted on.",
      clock_dial_title: "Clock drift (NTP)",
      safe_zone: "Safe zone (±50ms)",
      incidents_title: "Gaps & incident radar",
      incidents_sub: "Click any blip along the timeline to inspect root cause and recovery.",
      inc_total: "Total incidents",
      inc_repaired: "Auto-repaired",
      inc_downtime: "Total downtime",
      now_lbl: "Now",
      growth_title: "Data growth & storage",
      disk_used_lbl: "Disk used",
      pipeline_title: "Research Protocol · Where we are",
      pipeline_sub: "Strict pre-registered workflow preventing hindsight bias and overfitting.",
      research_title: "Research (Offline Simulation)",
      research_sub: "Registered hypotheses, global trial counter, and best honest result with 95% confidence interval.",
      res_experiments: "Experiments run",
      res_trials: "Global trial counter",
      res_best_roi: "Best honest ROI",
      res_best_ci: "95% CI (clustered)",
      th_hyp: "Hypothesis",
      th_trades: "Trades",
      th_brier: "Brier (M / Mkt)",
      th_date: "Date",
      backtest_warning: "Backtest results are upper bounds, not forecasts. Real trading is blocked unless forward holdout passes.",
      help_title: "How this works & Glossary",
      guide_title: "The study in 5 simple steps",
      step1_t: "Record (28d)",
      step1_d: "Continuously persists public order books and trades with zero trading code.",
      step2_t: "Verify quality",
      step2_d: "Windows with gaps > 5 s or clock drift > 100 ms are mechanically excluded.",
      step3_t: "Analyze 75%",
      step3_d: "Models and fees are evaluated only on pre-freeze discovery data.",
      step4_t: "Holdout ONCE",
      step4_d: "Untouched forward holdout tests whether a real net edge exists.",
      step5_t: "Decide",
      step5_d: "GO / PIVOT / EXTEND / STOP — stopping at zero edge saves capital.",
      glossary_title: "Glossary (plain language)",
      happening_title: "What is happening right now",
      ago_prefix: "",
      ago_suffix: "ago",
      never_seen: "never received",
      none_yet: "None",
    },
  };

  const GLOSSARY = {
    orderbook: {
      sv: ["Orderbok", "Lista över aktiva köp- (bids) och säljbud (asks) just nu, sorterade efter pris."],
      en: ["Order book", "Live resting buy (bids) and sell (asks) offers sorted by price."],
    },
    spread: {
      sv: ["Spread", "Skillnaden mellan högsta köppris och lägsta säljpris — en omedelbar kostnad vid marknadsköp."],
      en: ["Spread", "Gap between best bid and best ask — an immediate cost when crossing the book."],
    },
    rtt: {
      sv: ["Latens (RTT)", "Round-Trip Time: millisekunder det tar att nå börsen och få svar."],
      en: ["Latency (RTT)", "Round-Trip Time in milliseconds to reach an exchange and return."],
    },
    sequence_gap: {
      sv: ["Sequence gap (lucka)", "Saknade sekvensnummer i prisflödet. Plopp sparar en tydlig luckmarkör och hämtar ny ögonblicksbild."],
      en: ["Sequence gap", "Missing message IDs in the feed; Plopp logs a marker and re-syncs from REST."],
    },
    oracle: {
      sv: ["Oracle (Chainlink)", "Referenspriset (60 s TWAP) som formellt avgör om marknaden stänger Up eller Down."],
      en: ["Oracle (Chainlink)", "Authoritative reference price feed (60s TWAP) settling Up vs Down."],
    },
    brier: {
      sv: ["Brier score", "Mäter träffsäkerheten i sannolikhetsprognoser mot verkliga utfall; lägre siffra är bättre."],
      en: ["Brier score", "Mean squared forecast error vs outcomes; lower values are better."],
    },
    holdout: {
      sv: ["Holdout (25%)", "Framtida eller avskild data som hålls helt orörd tills det enda sluttestet."],
      en: ["Holdout (25%)", "Data quarantined cleanly until the single final out-of-sample evaluation."],
    },
    power: {
      sv: ["Statistisk styrka", "Antalet oberoende marknader som behövs för att skilja verklig edge från brus."],
      en: ["Statistical power", "Independent markets required to separate real edge from random noise."],
    },
  };

  const qs = new URLSearchParams(window.location.search);
  const state = {
    lang: localStorage.getItem("plopp_lang") || "sv",
    viewMode: qs.get("view") || localStorage.getItem("plopp_view") || "simple",
    activeTab: localStorage.getItem("plopp_tab") || "overview",
    theme: localStorage.getItem("plopp_theme") || "dark",
    animPaused: localStorage.getItem("plopp_anim") === "paused",
    incWindow: "24h",
    simSizeUsd: 100,
    data: null,
    prevBtc: null,
    charts: {},
    renderedCounters: {},
    sse: null,
  };

  function esc(v) {
    return String(v ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function t(key) {
    return (I18N[state.lang] || I18N.sv)[key] || key;
  }

  function fmtAge(sec) {
    if (sec === null || sec === undefined) return t("never_seen");
    const s = Number(sec);
    let txt;
    if (s < 60) txt = `${s.toFixed(1).replace(".", state.lang === "sv" ? "," : ".")} s`;
    else if (s < 3600) txt = `${Math.floor(s / 60)} min`;
    else if (s < 86400) txt = `${(s / 3600).toFixed(1)} h`;
    else txt = `${Math.floor(s / 86400)} d`;
    return `${t("ago_prefix")} ${txt} ${t("ago_suffix")}`.trim();
  }

  function fmtDurationHuman(sec) {
    if (sec === null || sec === undefined) return t("none_yet");
    const s = Math.max(0, Math.floor(sec));
    if (s < 60) return `${s} s`;
    if (s < 3600) return `${Math.floor(s / 60)} min`;
    return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
  }

  function animateCounter(el, targetVal) {
    if (!el || targetVal === null || targetVal === undefined) return;
    const id = el.id;
    const prev = state.renderedCounters[id] ?? 0;
    state.renderedCounters[id] = targetVal;
    if (document.body.classList.contains("no-anim") || prev === targetVal) {
      el.textContent = Number(targetVal).toLocaleString("sv-SE");
      return;
    }
    const start = performance.now();
    const dur = 420;
    function step(now) {
      const p = Math.min(1, (now - start) / dur);
      const val = Math.round(prev + (targetVal - prev) * p);
      el.textContent = val.toLocaleString("sv-SE");
      if (p < 1) requestAnimationFrame(step);
    }
    requestAnimationFrame(step);
  }

  function applyStaticTranslations() {
    document.documentElement.lang = state.lang;
    document.querySelectorAll("[data-i18n]").forEach((el) => {
      el.textContent = t(el.dataset.i18n);
    });
    const gList = document.getElementById("glossary-list");
    if (gList) {
      gList.innerHTML = Object.entries(GLOSSARY)
        .map(([, pair]) => {
          const [title, desc] = pair[state.lang] || pair.sv;
          return `<div class="gloss-item"><strong>${esc(title)}</strong><span>${esc(desc)}</span></div>`;
        })
        .join("");
    }
  }

  function applyModes() {
    document.documentElement.setAttribute("data-theme", state.theme);
    document.body.classList.toggle("no-anim", state.animPaused);
    document.getElementById("btn-anim").classList.toggle("active", state.animPaused);
    document.getElementById("btn-anim").innerHTML = state.animPaused ? "&#9654;" : "&#10074;&#10074;";
    document.getElementById("btn-simple").classList.toggle("active", state.viewMode === "simple");
    document.getElementById("btn-advanced").classList.toggle("active", state.viewMode === "advanced");
    document.querySelectorAll("[data-lang]").forEach((b) => b.classList.toggle("active", b.dataset.lang === state.lang));

    const tabsNav = document.getElementById("adv-tabs");
    const tabKey = state.viewMode === "advanced" ? state.activeTab : "overview";
    tabsNav.classList.toggle("hidden", state.viewMode !== "advanced");
    document.querySelectorAll(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tabKey));
    document.querySelectorAll(".tab-pane").forEach((p) => {
      const show = p.dataset.pane === tabKey;
      p.classList.toggle("hidden", !show);
      p.classList.toggle("active", show);
    });
  }

  function themeColors() {
    const light = state.theme === "light";
    return {
      tick: light ? "#475569" : "#94a3b8",
      grid: light ? "rgba(15,23,42,0.08)" : "rgba(148,163,184,0.10)",
    };
  }

  function upsertChart(canvasId, cfgBuilder) {
    if (typeof window.Chart === "undefined") return;
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    if (state.charts[canvasId] && state.charts[canvasId].canvas !== canvas) {
      state.charts[canvasId].destroy();
      delete state.charts[canvasId];
    }
    const built = cfgBuilder();
    if (state.charts[canvasId]) {
      const ch = state.charts[canvasId];
      ch.data = built.data;
      if (built.options?.scales) ch.options.scales = built.options.scales;
      ch.options.animation = state.animPaused ? false : { duration: 240 };
      ch.update("none");
    } else {
      built.options = built.options || {};
      built.options.animation = state.animPaused ? false : { duration: 280 };
      state.charts[canvasId] = new window.Chart(canvas.getContext("2d"), built);
    }
  }

  function renderArenaChart(live, mkt) {
    const hist = (live?.price_history || []).filter((p) => p.btc_mid != null);
    if (!hist.length) return;
    const strike = mkt?.price_to_beat ?? hist[hist.length - 1]?.price_to_beat ?? null;
    const labels = hist.map((p) => new Date(p.ts_ms).toISOString().slice(11, 19));
    const btcVals = hist.map((p) => Number(p.btc_mid));
    const probVals = hist.map((p) => (p.poly_up_mid != null ? Number(p.poly_up_mid) * 100.0 : null));
    const tc = themeColors();

    const datasets = [
      {
        label: "BTC ($)",
        data: btcVals,
        yAxisID: "yBtc",
        borderColor: "#38bdf8",
        backgroundColor: "rgba(56, 189, 248, 0.14)",
        fill: true,
        tension: 0.25,
        pointRadius: 0,
        borderWidth: 2.2,
      },
      {
        label: "UP %",
        data: probVals,
        yAxisID: "yProb",
        borderColor: "#22c55e",
        backgroundColor: "transparent",
        tension: 0.25,
        pointRadius: 0,
        borderWidth: 2,
      },
    ];
    if (strike != null) {
      datasets.push({
        label: t("leg_strike"),
        data: labels.map(() => Number(strike)),
        yAxisID: "yBtc",
        borderColor: "#f59e0b",
        borderDash: [6, 5],
        pointRadius: 0,
        borderWidth: 1.6,
        fill: false,
      });
    }

    upsertChart("chart-live-arena", () => ({
      type: "line",
      data: { labels, datasets },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { maxTicksLimit: 5, color: tc.tick, font: { size: 10 } }, grid: { display: false } },
          yBtc: {
            position: "left",
            ticks: { maxTicksLimit: 5, color: tc.tick, font: { size: 10 }, callback: (v) => `$${Number(v).toLocaleString("en-US")}` },
            grid: { color: tc.grid },
          },
          yProb: {
            position: "right",
            min: 0,
            max: 100,
            ticks: { stepSize: 25, color: "#22c55e", font: { size: 10 }, callback: (v) => `${v}%` },
            grid: { display: false },
          },
        },
      },
    }));
  }

  function renderDepthChart(canvasId, book, decimals) {
    if (!book || (!book.bids?.length && !book.asks?.length)) return;
    const bids = [...(book.bids || [])].sort((a, b) => a.price - b.price);
    const asks = [...(book.asks || [])].sort((a, b) => a.price - b.price);

    let cum = 0;
    const bidVals = [];
    for (let i = bids.length - 1; i >= 0; i--) {
      cum += bids[i].size;
      bidVals.unshift({ p: bids[i].price, c: cum });
    }
    cum = 0;
    const askVals = asks.map((a) => {
      cum += a.size;
      return { p: a.price, c: cum };
    });

    const tc = themeColors();
    const labels = [...bidVals.map((x) => x.p.toFixed(decimals)), ...askVals.map((x) => x.p.toFixed(decimals))];
    const bidData = [...bidVals.map((x) => x.c), ...askVals.map(() => null)];
    const askData = [...bidVals.map(() => null), ...askVals.map((x) => x.c)];

    upsertChart(canvasId, () => ({
      type: "line",
      data: {
        labels,
        datasets: [
          {
            label: "Bids",
            data: bidData,
            borderColor: "#22c55e",
            backgroundColor: "rgba(34,197,94,0.22)",
            fill: true,
            stepped: true,
            pointRadius: 0,
            borderWidth: 2,
          },
          {
            label: "Asks",
            data: askData,
            borderColor: "#fb7185",
            backgroundColor: "rgba(251,113,133,0.22)",
            fill: true,
            stepped: true,
            pointRadius: 0,
            borderWidth: 2,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { maxTicksLimit: 6, color: tc.tick, font: { size: 10 } }, grid: { display: false } },
          y: { ticks: { maxTicksLimit: 4, color: tc.tick, font: { size: 10 } }, grid: { color: tc.grid } },
        },
      },
    }));
  }

  function renderSparkline(canvasId, values, color) {
    const pts = (values || []).slice(-30);
    if (!pts.length) return;
    upsertChart(canvasId, () => ({
      type: "line",
      data: {
        labels: pts.map((_, i) => i),
        datasets: [
          {
            data: pts,
            borderColor: color,
            backgroundColor: "rgba(56,189,248,0.12)",
            fill: true,
            tension: 0.35,
            pointRadius: 0,
            borderWidth: 1.8,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false }, tooltip: { enabled: false } },
        scales: { x: { display: false }, y: { display: false } },
      },
    }));
  }

  function buildEcgSvg(status, rate) {
    let d;
    if (status === "error") {
      d = "M 0 11 L 180 11";
    } else if (rate === null || rate === undefined || rate <= 0) {
      d = "M 0 11 L 70 11 L 76 9 L 82 13 L 88 11 L 180 11";
    } else {
      d = "M 0 11 L 28 11 L 34 4 L 40 18 L 46 6 L 52 15 L 58 11 L 105 11 L 111 4 L 117 18 L 123 6 L 129 15 L 135 11 L 180 11";
    }
    return `<div class="ecg-wrap"><svg class="ecg-svg" viewBox="0 0 180 22" preserveAspectRatio="none"><path class="ecg-path" d="${d}"></path></svg></div>`;
  }

  function runOrderSimulator(mkt) {
    const sizeUsd = state.simSizeUsd;
    document.getElementById("sim-size-val").textContent = `$${sizeUsd.toLocaleString("en-US")}`;
    const upOb = mkt?.outcomes?.Up;
    const asks = [...(upOb?.asks || [])].sort((a, b) => a.price - b.price);
    const avgEl = document.getElementById("sim-avg-px");
    const slipEl = document.getElementById("sim-slippage");
    const feeEl = document.getElementById("sim-fee");
    const beEl = document.getElementById("sim-breakeven");
    const verdEl = document.getElementById("sim-plain-verdict");

    if (!asks.length) {
      avgEl.textContent = "--";
      slipEl.textContent = "--";
      feeEl.textContent = "--";
      beEl.textContent = "--";
      verdEl.textContent = state.lang === "sv" ? "Väntar på orderboksdata för simulering." : "Waiting for live book depth.";
      return;
    }

    let feeRate = 0.05;
    let feeExp = 1.0;
    try {
      if (mkt?.fee_schedule_json) {
        const fs = JSON.parse(mkt.fee_schedule_json);
        if (fs.rate != null) feeRate = Number(fs.rate);
        if (fs.exponent != null) feeExp = Number(fs.exponent);
      }
    } catch (_) {}

    let remUsd = sizeUsd;
    let totShares = 0;
    let totSpent = 0;
    const topAsk = Number(asks[0].price);

    for (const lvl of asks) {
      const px = Number(lvl.price);
      const sz = Number(lvl.size);
      if (px <= 0 || sz <= 0) continue;
      const lvlUsd = px * sz;
      const takeUsd = Math.min(remUsd, lvlUsd);
      totShares += takeUsd / px;
      totSpent += takeUsd;
      remUsd -= takeUsd;
      if (remUsd <= 1e-6) break;
    }

    if (totShares <= 0) {
      avgEl.textContent = "--";
      return;
    }

    const avgPx = totSpent / totShares;
    const slipCents = Math.max(0, (avgPx - topAsk) * 100);
    const feeUsd = totShares * feeRate * avgPx * Math.pow(Math.max(0, 1 - avgPx), feeExp);
    const feePct = (feeUsd / Math.max(1e-9, totSpent)) * 100;
    const totalCostPerShare = (totSpent + feeUsd) / totShares;
    const breakEvenPct = Math.min(99.9, totalCostPerShare * 100);
    const unfilled = remUsd > 1.0;

    avgEl.textContent = `${(avgPx * 100).toFixed(2)}¢`;
    slipEl.textContent = `+${slipCents.toFixed(2)}¢`;
    feeEl.textContent = `$${feeUsd.toFixed(2)} (${feePct.toFixed(2)}%)`;
    beEl.textContent = `${breakEvenPct.toFixed(1)}%`;

    if (state.lang === "sv") {
      verdEl.textContent = unfilled
        ? `Orderboken rymmer bara $${totSpent.toFixed(0)} av $${sizeUsd} just nu. Du behöver minst ${breakEvenPct.toFixed(1)}% träffsäkerhet för break-even.`
        : `För $${sizeUsd} köper du ${totShares.toFixed(1)} UP-kontrakt till snittpris ${(avgPx * 100).toFixed(2)}¢ (avgift + bokdjup kräver ${breakEvenPct.toFixed(1)}% vinstchans för break-even).`;
    } else {
      verdEl.textContent = unfilled
        ? `Top levels only hold $${totSpent.toFixed(0)} of $${sizeUsd}. You need at least ${breakEvenPct.toFixed(1)}% win rate to break even.`
        : `At $${sizeUsd}, you receive ${totShares.toFixed(1)} UP shares @ avg ${(avgPx * 100).toFixed(2)}¢ (fees + depth require ${breakEvenPct.toFixed(1)}% win rate to break even).`;
    }
  }

  function renderOrderbookLadder(upOb) {
    const el = document.getElementById("ob-ladder");
    if (!el) return;
    if (!upOb || (!upOb.bids?.length && !upOb.asks?.length)) {
      el.innerHTML = `<div class="muted">--</div>`;
      return;
    }
    const asks = [...(upOb.asks || [])].sort((a, b) => a.price - b.price).slice(0, 5).reverse();
    const bids = [...(upOb.bids || [])].sort((a, b) => b.price - a.price).slice(0, 5);
    const maxSz = Math.max(1, ...asks.map((x) => x.size), ...bids.map((x) => x.size));

    const askRows = asks
      .map((a) => {
        const w = Math.min(100, (a.size / maxSz) * 100).toFixed(1);
        return `<div class="ob-row ask"><div class="ob-depth-fill" style="width:${w}%"></div><span class="text-down">${(a.price * 100).toFixed(1)}¢</span><span class="r">${a.size.toFixed(1)}</span><span class="r muted">$${(a.price * a.size).toFixed(1)}</span></div>`;
      })
      .join("");
    const bidRows = bids
      .map((b) => {
        const w = Math.min(100, (b.size / maxSz) * 100).toFixed(1);
        return `<div class="ob-row bid"><div class="ob-depth-fill" style="width:${w}%"></div><span class="text-up">${(b.price * 100).toFixed(1)}¢</span><span class="r">${b.size.toFixed(1)}</span><span class="r muted">$${(b.price * b.size).toFixed(1)}</span></div>`;
      })
      .join("");
    const spr = upOb.spread != null ? `${(upOb.spread * 100).toFixed(1)}¢` : "--";
    el.innerHTML = `${askRows}<div class="ob-divider">SPREAD: ${esc(spr)}</div>${bidRows}`;
  }

  function renderTradeTape(trades) {
    const el = document.getElementById("trade-tape");
    if (!el) return;
    const rows = (trades || []).slice(0, 20);
    if (!rows.length) {
      el.innerHTML = `<div class="muted">${esc(t("empty_sub"))}</div>`;
      return;
    }
    el.innerHTML = rows
      .map((tr) => {
        const ts = new Date(Number(tr.ts_ms)).toISOString().slice(11, 19);
        const side = String(tr.side || "").toUpperCase();
        const cls = side === "BUY" ? "text-up" : "text-down";
        const px = tr.source === "binance" ? `$${Number(tr.price).toFixed(2)}` : `${(Number(tr.price) * 100).toFixed(1)}¢`;
        return `<div class="tape-row"><span class="muted">${ts}</span><span>${esc(tr.source)}</span><strong class="${cls}">${esc(side)}</strong><span>${esc(px)}</span><span class="r">${Number(tr.size).toFixed(2)}</span></div>`;
      })
      .join("");
  }

  function renderDashboard(d) {
    state.data = d;
    document.getElementById("skeleton-state").classList.add("hidden");
    document.getElementById("top-region-pill").textContent = d.region || "--";

    const modeBadge = document.getElementById("mode-pill");
    const liveBadge = document.getElementById("live-stream-pill");
    if (d.mode === "demo") {
      modeBadge.textContent = state.lang === "sv" ? "DEMO · SIMULERAD" : "DEMO · SIMULATED";
      liveBadge.classList.add("hidden");
    } else if (d.mode === "live") {
      modeBadge.textContent = t("readonly_badge");
      liveBadge.classList.remove("hidden");
    } else {
      modeBadge.textContent = state.lang === "sv" ? "HISTORISK" : "HISTORICAL";
      liveBadge.classList.add("hidden");
    }

    const hasAnyData = (d.markets?.total || 0) > 0 || (d.live?.feeds || d.feeds || []).length > 0;
    document.getElementById("empty-state").classList.toggle("hidden", hasAnyData);
    document.getElementById("app-content").classList.toggle("hidden", !hasAnyData);
    if (!hasAnyData) return;

    // 1. Hero Banner
    const b = d.banner || {};
    const hero = document.getElementById("hero-banner");
    hero.className = `glass hero-banner level-${b.level || "ok"}`;
    document.getElementById("hero-icon").innerHTML = b.level === "error" ? "&#10007;" : b.level === "warn" ? "&#9888;" : "&#10003;";
    document.getElementById("hero-headline").textContent = state.lang === "sv" ? b.headline_sv : b.headline_en;
    document.getElementById("hero-reason").textContent = state.lang === "sv" ? b.reason_sv : b.reason_en;
    document.getElementById("hero-uptime").textContent = b.uptime_24h_pct != null ? `${Number(b.uptime_24h_pct).toFixed(2)}%` : "--%";
    document.getElementById("hero-since").textContent = fmtDurationHuman(b.time_since_last_incident_s);
    const col = d.collected || {};
    document.getElementById("hero-quality").textContent = `${col.quality_score_pct ?? 100}%`;

    // 2. Live Arena & Dual Chart
    const live = d.live;
    const bin = live?.binance || {};
    const mkt = (live?.active_markets || [])[0];
    document.getElementById("live-slug-pill").textContent = mkt ? mkt.slug : (d.markets_list?.[0]?.slug || "--");
    const strike = mkt?.price_to_beat ?? d.markets_list?.[0]?.price_to_beat;
    const btcMid = bin.mid_price;
    document.getElementById("now-strike").textContent =
      strike != null ? `$${Number(strike).toLocaleString("en-US", { maximumFractionDigits: 2 })}` : "--";

    const btcEl = document.getElementById("now-btc");
    const arrowEl = document.getElementById("now-btc-arrow");
    if (btcMid != null) {
      btcEl.textContent = `$${Number(btcMid).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
      if (state.prevBtc !== null && btcMid !== state.prevBtc) {
        const up = btcMid > state.prevBtc;
        arrowEl.innerHTML = up ? "&#9650;" : "&#9660;";
        arrowEl.className = `tick-arrow ${up ? "text-up" : "text-down"}`;
        btcEl.classList.remove("flash-up", "flash-down");
        void btcEl.offsetWidth;
        btcEl.classList.add(up ? "flash-up" : "flash-down");
      }
      state.prevBtc = btcMid;
    } else {
      btcEl.textContent = "--";
      arrowEl.textContent = "";
    }

    const basisEl = document.getElementById("now-basis");
    const verdPill = document.getElementById("live-verdict-pill");
    if (btcMid != null && strike != null) {
      const diff = btcMid - strike;
      const pct = strike > 0 ? (diff / strike) * 100 : 0;
      basisEl.textContent = `${diff >= 0 ? "+" : ""}${diff.toFixed(1)} $`;
      basisEl.className = `stat-box-val mono ${diff >= 0 ? "text-up" : "text-down"}`;
      verdPill.className = `pill mono ${diff >= 0 ? "pill-ok" : "pill-err"}`;
      verdPill.textContent =
        state.lang === "sv"
          ? `${diff >= 0 ? "Leder mot UP" : "Lutar mot DOWN"} (${diff >= 0 ? "+" : ""}${pct.toFixed(2)}%)`
          : `${diff >= 0 ? "Leading UP" : "Leaning DOWN"} (${diff >= 0 ? "+" : ""}${pct.toFixed(2)}%)`;
      document.body.classList.remove("aura-up", "aura-down", "aura-warn", "aura-err", "aura-neutral");
      document.body.classList.add(b.level === "error" ? "aura-err" : b.level === "warn" ? "aura-warn" : diff >= 0 ? "aura-up" : "aura-down");
    } else {
      basisEl.textContent = "--";
      verdPill.className = "pill pill-muted";
      verdPill.textContent = state.lang === "sv" ? "Väntar på pris" : "Waiting for spot";
      document.body.classList.remove("aura-up", "aura-down", "aura-warn", "aura-err", "aura-neutral");
      document.body.classList.add(b.level === "error" ? "aura-err" : b.level === "warn" ? "aura-warn" : "aura-neutral");
    }

    const upOb = mkt?.outcomes?.Up;
    const dnOb = mkt?.outcomes?.Down;
    const upMid = upOb?.mid_price;
    const dnMid = dnOb?.mid_price;
    document.getElementById("now-up-pct").textContent = upMid != null ? `${(upMid * 100).toFixed(1)}%` : "--%";
    document.getElementById("now-down-pct").textContent = dnMid != null ? `${(dnMid * 100).toFixed(1)}%` : "--%";
    const upWidth = upMid != null ? Math.max(2, Math.min(98, upMid * 100)) : 50;
    document.getElementById("gauge-up").style.width = `${upWidth.toFixed(1)}%`;
    document.getElementById("gauge-down").style.width = `${(100 - upWidth).toFixed(1)}%`;
    document.getElementById("gauge-pin").style.left = `${upWidth.toFixed(1)}%`;
    document.getElementById("now-spread-pill").textContent =
      upOb?.spread != null ? `Spread: ${(upOb.spread * 100).toFixed(1)}¢` : "Spread: --";
    document.getElementById("now-fee-pill").textContent = mkt?.fee_type ? "5%/15m taker curve" : "";
    tickCountdown();
    renderArenaChart(live, mkt);

    // 3. Progress & Interactive 28d Calendar
    const prog = d.progress || {};
    const pPct = Math.min(100, prog.progress_pct || 0);
    document.getElementById("prog-ring-fill").style.strokeDashoffset = (314.16 * (1 - pPct / 100)).toFixed(2);
    document.getElementById("prog-days").textContent = `${prog.days_recorded ?? 0} / ${prog.target_days ?? 28}`;
    document.getElementById("holdout-marker").style.left = `${((prog.holdout_ratio ?? 0.75) * 100).toFixed(1)}%`;

    const calDays = prog.calendar || [];
    const calStrip = document.getElementById("calendar-strip");
    calStrip.innerHTML = calDays
      .map((day, idx) => {
        const cls = `cal-day ${day.status}${day.is_holdout ? " holdout" : ""}`;
        const title = `${day.date_utc} · ${day.markets_count} mkts · ${day.gap_count} gaps`;
        return `<button type="button" class="${cls}" data-cidx="${idx}" title="${esc(title)}">${day.day_number}</button>`;
      })
      .join("");
    const readoutEl = document.getElementById("cal-hover-readout");
    const activeDay = [...calDays].reverse().find((x) => x.status !== "future") || calDays[0];
    if (readoutEl && activeDay) {
      readoutEl.textContent =
        state.lang === "sv"
          ? `Senaste inspelade dygn: ${activeDay.date_utc} · Dag ${activeDay.day_number} · ${activeDay.markets_count} marknader · ${activeDay.gap_count} luckor`
          : `Latest recorded day: ${activeDay.date_utc} · Day ${activeDay.day_number} · ${activeDay.markets_count} mkts · ${activeDay.gap_count} gaps`;
    }
    calStrip.querySelectorAll(".cal-day").forEach((el) => {
      const showDay = () => {
        const day = calDays[Number(el.dataset.cidx)];
        if (!day) return;
        const zone = day.is_holdout
          ? (state.lang === "sv" ? "Holdout (orörd)" : "Holdout (quarantined)")
          : (state.lang === "sv" ? "Discovery (75%)" : "Discovery (75%)");
        readoutEl.textContent =
          `${day.date_utc} · ${state.lang === "sv" ? "Dag" : "Day"} ${day.day_number} · ${day.markets_count} mkts · ${day.gap_count} gaps · ${zone}`;
      };
      el.addEventListener("mouseenter", showDay);
      el.addEventListener("click", showDay);
    });

    // 4. Feed Health Grid + SVG ECG Waveforms
    const cards = d.feed_cards || [];
    document.getElementById("feeds-summary-pill").textContent = `${cards.length} ${state.lang === "sv" ? "källor" : "feeds"}`;
    document.getElementById("feed-health-grid").innerHTML = cards
      .map((c) => {
        const label = state.lang === "sv" ? c.label_sv : c.label_en;
        const expl = state.lang === "sv" ? c.explanation_sv : c.explanation_en;
        const act = state.lang === "sv" ? c.action_sv : c.action_en;
        const badgeCls = c.status === "error" ? "pill-err" : c.status === "warn" ? "pill-warn" : "pill-ok";
        const iconChar = c.status === "error" ? "&#10007;" : c.status === "warn" ? "!" : "&#10003;";
        const sparkHtml = c.sparkline?.length ? `<div class="chart-box chart-spark"><canvas id="spark-${esc(c.id)}"></canvas></div>` : "";
        return `<article class="feed-card status-${esc(c.status)}">
          <div class="feed-top">
            <span class="feed-name">${esc(label)}</span>
            <span class="pill ${badgeCls} mono">${iconChar} ${esc(c.value_text)}</span>
          </div>
          ${buildEcgSvg(c.status, c.rate_per_s)}
          ${sparkHtml}
          <div class="feed-meta mono"><span>${esc(fmtAge(c.last_age_s))}</span></div>
          <p class="feed-expl">${esc(expl)}${act ? ` <strong>${esc(act)}</strong>` : ""}</p>
        </article>`;
      })
      .join("");
    cards.forEach((c) => {
      if (c.sparkline?.length) renderSparkline(`spark-${c.id}`, c.sparkline, c.status === "error" ? "#f43f5e" : "#38bdf8");
    });

    // 5. Collected So Far
    document.getElementById("quality-score-badge").textContent =
      `${state.lang === "sv" ? "Datakvalitet" : "Data quality"}: ${col.quality_score_pct ?? 100}%`;
    animateCounter(document.getElementById("cnt-markets"), col.total_markets ?? 0);
    animateCounter(document.getElementById("cnt-resolved"), col.resolved_markets ?? 0);
    const totalUpdates = (d.feeds || []).reduce((a, f) => a + (f.total_messages || 0), 0);
    animateCounter(document.getElementById("cnt-updates"), totalUpdates);
    animateCounter(document.getElementById("cnt-trades"), (live?.recent_trades || []).length);

    const upC = col.up_count || 0;
    const dnC = col.down_count || 0;
    const totOut = Math.max(1, upC + dnC);
    document.getElementById("outcomes-ratio").textContent = `${upC} Up / ${dnC} Down`;
    document.getElementById("out-up-bar").style.width = `${((upC / totOut) * 100).toFixed(1)}%`;
    document.getElementById("out-down-bar").style.width = `${((dnC / totOut) * 100).toFixed(1)}%`;
    document.getElementById("power-ratio").textContent = `${col.resolved_markets ?? 0} / ${col.power_target_markets ?? 400}`;
    document.getElementById("power-bar-fill").style.width = `${col.power_pct ?? 0}%`;
    document.getElementById("power-caption").textContent =
      state.lang === "sv"
        ? `Du har ${col.resolved_markets ?? 0} av ca ${col.power_target_markets ?? 400} oberoende marknader som behövs för att börja skönja en effekt.`
        : `You have ${col.resolved_markets ?? 0} of ~${col.power_target_markets ?? 400} independent markets needed.`;

    // Events drawer
    document.getElementById("plain-events-list").innerHTML = (d.plain_events || [])
      .map((ev) => {
        const ts = new Date(ev.ts_ms).toISOString().slice(11, 19);
        const msg = state.lang === "sv" ? ev.text_sv : ev.text_en;
        return `<div class="plain-ev ${esc(ev.severity)}"><strong>${ts}</strong> · ${esc(msg)}</div>`;
      })
      .join("") || `<p class="muted">${esc(t("empty_sub"))}</p>`;

    // Advanced Tab Data
    if (state.viewMode === "advanced") {
      // Tab 2: Arena & Book Simulator
      document.getElementById("ob-spread-badge").textContent =
        upOb?.spread != null ? `Spread: ${(upOb.spread * 100).toFixed(1)}¢` : "Spread: --";
      document.getElementById("poly-ob-mid").textContent = upMid != null ? `Mid: ${upMid.toFixed(3)}` : "Mid: --";
      document.getElementById("bin-ob-mid").textContent = btcMid != null ? `Mid: $${btcMid.toFixed(2)}` : "Mid: --";
      runOrderSimulator(mkt);
      renderOrderbookLadder(upOb);
      renderTradeTape(live?.recent_trades || []);
      renderDepthChart("chart-ob-poly", upOb, 3);
      renderDepthChart("chart-ob-bin", bin, 1);

      // Tab 3: Telemetry & Latency & Growth
      document.getElementById("timing-region-pill").textContent = `Region: ${d.region}`;
      const lats = d.latency_detail || [];
      document.getElementById("latency-cards").innerHTML = lats
        .map((l) => {
          const v = state.lang === "sv" ? l.verdict_sv : l.verdict_en;
          const bCls = l.badge === "ok" ? "pill-ok" : l.badge === "warn" ? "pill-warn" : "pill-err";
          return `<div class="lat-item">
            <div class="lat-top">
              <strong class="mono">${esc(l.target)}</strong>
              <div class="lat-badges mono">
                <span class="pill pill-muted">p50: ${l.p50_ms}ms</span>
                <span class="pill pill-muted">p95: ${l.p95_ms}ms</span>
                <span class="pill ${bCls}">${esc(v)}</span>
              </div>
            </div>
            <div class="chart-box chart-spark"><canvas id="lat-${esc(l.target)}"></canvas></div>
          </div>`;
        })
        .join("");
      lats.forEach((l) => renderSparkline(`lat-${l.target}`, l.sparkline, "#38bdf8"));

      const driftMs = d.clock_drift?.latest?.offset_ms;
      document.getElementById("clock-drift-badge").textContent = driftMs != null ? `${Number(driftMs).toFixed(2)} ms` : "-- ms";
      if (driftMs != null) {
        const clamped = Math.max(-100, Math.min(100, Number(driftMs)));
        const angle = (clamped / 100) * 80;
        const rad = ((angle - 90) * Math.PI) / 180;
        document.getElementById("dial-needle").setAttribute("x2", (100 + 72 * Math.cos(rad)).toFixed(1));
        document.getElementById("dial-needle").setAttribute("y2", (102 + 72 * Math.sin(rad)).toFixed(1));
      }
      const cdStats = d.clock_drift?.stats || {};
      const cdRowEl = document.getElementById("clock-stats-row");
      if (cdRowEl) {
        const srcTxt = d.clock_drift?.latest?.source || "--";
        const maxAbs = cdStats.max_abs_ms != null ? `${Number(cdStats.max_abs_ms).toFixed(1)} ms` : "--";
        const nSamples = cdStats.n ?? 0;
        cdRowEl.innerHTML = `<div class="clock-mini"><span>${state.lang === "sv" ? "Källa" : "Source"}</span><strong>${esc(srcTxt)}</strong></div>` +
          `<div class="clock-mini"><span>Max |drift|</span><strong>${esc(maxAbs)}</strong></div>` +
          `<div class="clock-mini"><span>${state.lang === "sv" ? "Mätningar" : "Probes"}</span><strong>${esc(nSamples)}</strong></div>`;
      }

      renderIncidentTimeline(d);

      const g = d.data_growth || {};
      const eta = g.projected_days_left != null ? `${g.projected_days_left} d` : "--";
      document.getElementById("disk-eta-pill").textContent =
        state.lang === "sv" ? `Disken full om ca ${eta}` : `Disk full in ~${eta}`;
      document.getElementById("growth-rate-sub").textContent =
        state.lang === "sv"
          ? `Tillväxt: ${g.growth_mb_per_day ?? 0} MB/dag · Totalt ${d.disk?.raw_data_mb ?? 0} MB`
          : `Growth: ${g.growth_mb_per_day ?? 0} MB/day · Total ${d.disk?.raw_data_mb ?? 0} MB`;
      document.getElementById("growth-disk-pct").textContent = `${d.disk?.used_percent ?? 0}%`;
      document.getElementById("growth-disk-fill").style.width = `${Math.min(100, d.disk?.used_percent ?? 0)}%`;
      document.getElementById("source-files-list").innerHTML = (g.by_source || [])
        .map((s) => `<div class="source-row"><span>${esc(s.source)}</span><span>${s.files} filer · ${s.size_mb} MB</span></div>`)
        .join("");

      const gSeries = g.series || [];
      const tc = themeColors();
      if (gSeries.length) {
        upsertChart("chart-growth", () => ({
          type: "line",
          data: {
            labels: gSeries.map((x) => x.label),
            datasets: [
              {
                label: "MB",
                data: gSeries.map((x) => x.total_mb),
                borderColor: "#38bdf8",
                backgroundColor: "rgba(56,189,248,0.20)",
                fill: true,
                tension: 0.25,
                pointRadius: 2,
              },
            ],
          },
          options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
              x: { ticks: { maxTicksLimit: 6, color: tc.tick }, grid: { display: false } },
              y: { ticks: { color: tc.tick }, grid: { color: tc.grid } },
            },
          },
        }));
      }

      // Tab 4: Research Lab & Experiments Table
      const res = d.research || {};
      document.getElementById("res-trials-pill").textContent =
        `${res.global_trials ?? 0} ${state.lang === "sv" ? "försök" : "trials"}`;
      const powerPill = document.getElementById("res-power-pill");
      if (powerPill) {
        const isUp = res.is_underpowered !== false;
        powerPill.className = `pill ${isUp ? "pill-warn" : "pill-ok"} mono`;
        const bestN = res.best?.n_trades ?? 0;
        const reqN = res.n_req_2pp ?? 4900;
        powerPill.textContent = isUp
          ? (state.lang === "sv" ? `PILOT · UNDERDIMENSIONERAD (${bestN}/${reqN})` : `PILOT · UNDERPOWERED (${bestN}/${reqN})`)
          : `POWERED (${bestN}/${reqN})`;
      }
      animateCounter(document.getElementById("res-exp-cnt"), res.experiments_count ?? 0);
      animateCounter(document.getElementById("res-trial-cnt"), res.global_trials ?? 0);
      const best = res.best;
      if (best && best.net_roi != null) {
        const pilotTag = res.is_underpowered !== false ? " [PILOT]" : "";
        document.getElementById("res-best-roi").textContent = `${best.hypothesis_id}: ${(best.net_roi * 100).toFixed(1)}%${pilotTag}`;
        document.getElementById("res-best-ci").textContent = `[${(best.ci_low * 100).toFixed(0)}%, ${(best.ci_high * 100).toFixed(0)}%]`;
      } else {
        document.getElementById("res-best-roi").textContent = "--";
        document.getElementById("res-best-ci").textContent = "--";
      }

      const expBody = document.getElementById("res-exp-rows");
      const recents = res.recent || [];
      expBody.innerHTML = recents.length
        ? recents
            .map((r) => {
              const roiTxt = r.net_roi != null ? `${(r.net_roi * 100).toFixed(2)}%` : "--";
              const ciTxt = r.ci_low != null && r.ci_high != null ? `[${(r.ci_low * 100).toFixed(1)}%, ${(r.ci_high * 100).toFixed(1)}%]` : "--";
              const brTxt = r.brier_model != null && r.brier_market != null ? `${Number(r.brier_model).toFixed(4)} / ${Number(r.brier_market).toFixed(4)}` : "--";
              const dtTxt = r.created_utc ? String(r.created_utc).slice(0, 16).replace("T", " ") : "--";
              return `<tr><td><strong>${esc(r.hypothesis_id)}</strong></td><td>${r.n_trades ?? 0}</td><td>${roiTxt}</td><td>${ciTxt}</td><td>${brTxt}</td><td class="muted">${esc(dtTxt)}</td></tr>`;
            })
            .join("")
        : `<tr><td colspan="6" class="muted" style="text-align:center;padding:18px">${state.lang === "sv" ? "Inga offline-experiment har körts i denna miljö ännu." : "No offline experiments have run in this environment yet."}</td></tr>`;
    }
  }

  function renderIncidentTimeline(d) {
    const hours = state.incWindow === "7d" ? 168 : 24;
    const nowNs = Date.now() * 1e6;
    const startNs = nowNs - hours * 3600 * 1e9;
    const events = (d.gap_events_recent || []).filter((e) => Number(e.recv_ts_ns) >= startNs);

    document.getElementById("inc-cnt-total").textContent = String(events.length);
    document.getElementById("inc-cnt-repaired").textContent = String(events.length);
    const totMs = events.reduce((a, e) => a + (e.gap_duration_ms || 0), 0);
    document.getElementById("inc-cnt-dur").textContent = `${(totMs / 1000).toFixed(1)} s`;
    document.getElementById("tl-start").textContent = state.incWindow === "7d" ? "-7d" : "-24h";
    document.getElementById("tl-mid").textContent = state.incWindow === "7d" ? "-3.5d" : "-12h";

    const tl = document.getElementById("incident-timeline");
    tl.innerHTML = events
      .map((e, idx) => {
        const pct = Math.max(1, Math.min(99, ((Number(e.recv_ts_ns) - startNs) / (nowNs - startNs)) * 100));
        const sev = (e.gap_duration_ms || 0) >= 5000 ? " severe" : "";
        return `<button class="blip${sev}" data-idx="${idx}" style="left:${pct.toFixed(2)}%" title="${esc(e.feed)}: ${esc(e.reason)}"></button>`;
      })
      .join("");

    tl.querySelectorAll(".blip").forEach((b) =>
      b.addEventListener("click", () => {
        const ev = events[Number(b.dataset.idx)];
        const box = document.getElementById("incident-detail-box");
        if (!ev) return;
        const ts = new Date(Number(ev.recv_ts_ns) / 1e6).toISOString().replace("T", " ").slice(0, 19);
        const dur = ev.gap_duration_ms != null ? `${(ev.gap_duration_ms / 1000).toFixed(1)} s` : "< 1 s";
        box.classList.remove("hidden");
        box.textContent = `${ts} UTC · ${ev.feed} · ${ev.reason} · ${dur} · Auto-repaired (${ev.details || ""})`;
      })
    );
  }

  function tickClockAndCountdown() {
    document.getElementById("utc-clock").textContent = `${new Date().toISOString().slice(11, 19)} UTC`;
    tickCountdown();
  }

  function tickCountdown() {
    const mkt = (state.data?.live?.active_markets || [])[0];
    let endTs = mkt?.end_ts;
    let intervalS = Number(mkt?.interval_s || 900);
    if (!endTs && state.data?.markets_list?.[0]?.end_date) {
      const parsed = Date.parse(state.data.markets_list[0].end_date);
      if (!Number.isNaN(parsed)) endTs = parsed / 1000;
    }
    const cdText = document.getElementById("cd-text");
    const cdRing = document.getElementById("cd-ring-fill");
    if (!endTs) {
      cdText.textContent = "--:--";
      return;
    }
    const rem = Math.max(0, endTs - Date.now() / 1000);
    const dur = Math.max(1, intervalS);
    const mm = String(Math.floor(rem / 60)).padStart(2, "0");
    const ss = String(Math.floor(rem % 60)).padStart(2, "0");
    cdText.textContent = `${mm}:${ss}`;
    cdRing.style.strokeDashoffset = (289.03 * (1 - Math.min(1, rem / dur))).toFixed(2);
  }

  function connectStream() {
    if (state.sse) state.sse.close();
    const es = new EventSource("/api/stream");
    state.sse = es;
    es.onmessage = (evt) => {
      document.getElementById("reconnect-pill").classList.add("hidden");
      document.getElementById("conn-dot").classList.remove("off");
      try {
        renderDashboard(JSON.parse(evt.data));
      } catch (_) {}
    };
    es.onerror = () => {
      document.getElementById("reconnect-pill").classList.remove("hidden");
      document.getElementById("conn-dot").classList.add("off");
    };
  }

  function startSession() {
    fetch("/api/status")
      .then((r) => {
        if (r.status === 401) {
          document.getElementById("auth-modal").classList.remove("hidden");
          return null;
        }
        return r.ok ? r.json() : null;
      })
      .then((d) => {
        if (d) {
          renderDashboard(d);
          if (qs.get("nosse") !== "1") connectStream();
        }
      })
      .catch(() => {});
  }

  // Event Bindings
  document.getElementById("auth-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const tok = document.getElementById("auth-token-input").value.trim();
    const r = await fetch("/api/auth", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token: tok }),
    });
    if (r.ok) {
      document.getElementById("auth-error").classList.add("hidden");
      document.getElementById("auth-modal").classList.add("hidden");
      startSession();
    } else {
      document.getElementById("auth-error").classList.remove("hidden");
    }
  });

  document.querySelectorAll("[data-mode]").forEach((b) =>
    b.addEventListener("click", () => {
      state.viewMode = b.dataset.mode;
      localStorage.setItem("plopp_view", state.viewMode);
      applyModes();
      if (state.data) renderDashboard(state.data);
    })
  );

  document.querySelectorAll(".tab-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.activeTab = b.dataset.tab;
      localStorage.setItem("plopp_tab", state.activeTab);
      applyModes();
      if (state.data) renderDashboard(state.data);
    })
  );

  document.querySelectorAll("[data-lang]").forEach((b) =>
    b.addEventListener("click", () => {
      state.lang = b.dataset.lang;
      localStorage.setItem("plopp_lang", state.lang);
      applyStaticTranslations();
      applyModes();
      if (state.data) renderDashboard(state.data);
    })
  );

  document.getElementById("btn-theme").addEventListener("click", () => {
    state.theme = state.theme === "dark" ? "light" : "dark";
    localStorage.setItem("plopp_theme", state.theme);
    applyModes();
    if (state.data) renderDashboard(state.data);
  });

  document.getElementById("btn-anim").addEventListener("click", () => {
    state.animPaused = !state.animPaused;
    localStorage.setItem("plopp_anim", state.animPaused ? "paused" : "on");
    applyModes();
  });

  document.getElementById("sim-size-range").addEventListener("input", (e) => {
    state.simSizeUsd = Number(e.target.value);
    document.querySelectorAll("#sim-presets .chip-btn").forEach((x) => x.classList.toggle("active", Number(x.dataset.usd) === state.simSizeUsd));
    runOrderSimulator((state.data?.live?.active_markets || [])[0]);
  });

  document.querySelectorAll("#sim-presets .chip-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.simSizeUsd = Number(b.dataset.usd);
      document.getElementById("sim-size-range").value = String(state.simSizeUsd);
      document.querySelectorAll("#sim-presets .chip-btn").forEach((x) => x.classList.toggle("active", x === b));
      runOrderSimulator((state.data?.live?.active_markets || [])[0]);
    })
  );

  document.querySelectorAll("#inc-window-seg .seg-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.incWindow = b.dataset.win;
      document.querySelectorAll("#inc-window-seg .seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.data) renderIncidentTimeline(state.data);
    })
  );

  document.getElementById("fab-help").addEventListener("click", () => {
    document.getElementById("help-drawer").classList.remove("hidden");
  });
  document.getElementById("btn-mobile-help").addEventListener("click", () => {
    document.getElementById("help-drawer").classList.remove("hidden");
  });
  document.getElementById("close-help").addEventListener("click", () => {
    document.getElementById("help-drawer").classList.add("hidden");
  });
  document.getElementById("btn-happening").addEventListener("click", () => {
    document.getElementById("events-drawer").classList.remove("hidden");
  });
  document.getElementById("close-events").addEventListener("click", () => {
    document.getElementById("events-drawer").classList.add("hidden");
  });

  document.getElementById("btn-export").addEventListener("click", () => {
    const d = state.data || {};
    const b = d.banner || {};
    const col = d.collected || {};
    const snapHtml = `<!doctype html><html><head><meta charset="utf-8"><title>Plopp Snapshot</title><style>body{font-family:system-ui,sans-serif;background:#050810;color:#f1f5f9;padding:24px;max-width:960px;margin:auto}h1,h2{margin:0 0 8px}.box{background:#0d1322;border:1px solid #1e293b;border-radius:12px;padding:16px;margin-bottom:14px}pre{overflow:auto;font-size:12px;color:#94a3b8}</style></head><body><h1>PLOPP Observatory Snapshot</h1><p>${esc(d.generated_utc || "")} · Region: ${esc(d.region || "")}</p><div class="box"><h2>${esc(b.headline_sv || "")}</h2><p>${esc(b.reason_sv || "")}</p><p>Uptime 24h: ${esc(b.uptime_24h_pct ?? "--")}% · Quality: ${esc(col.quality_score_pct ?? "--")}% · Resolved: ${esc(col.resolved_markets ?? 0)}</p></div><div class="box"><h2>Raw JSON</h2><pre>${esc(JSON.stringify(d, null, 2))}</pre></div></body></html>`;
    const blob = new Blob([snapHtml], { type: "text/html;charset=utf-8" });
    const objUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = objUrl;
    a.download = `plopp-snapshot-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.html`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(objUrl), 1000);
  });

  const pop = document.getElementById("term-popover");
  document.addEventListener("click", (e) => {
    const termEl = e.target.closest(".term[data-term]");
    if (termEl) {
      const pair = GLOSSARY[termEl.dataset.term];
      if (!pair) return;
      const [title, desc] = pair[state.lang] || pair.sv;
      const r = termEl.getBoundingClientRect();
      pop.innerHTML = `<strong>${esc(title)}</strong><p style="margin-top:4px">${esc(desc)}</p>`;
      pop.style.left = `${Math.min(window.innerWidth - 305, Math.max(12, r.left))}px`;
      pop.style.top = `${Math.min(window.innerHeight - 135, r.bottom + 8)}px`;
      pop.classList.remove("hidden");
    } else if (!e.target.closest("#term-popover")) {
      pop.classList.add("hidden");
    }
  });

  applyStaticTranslations();
  applyModes();
  tickClockAndCountdown();
  setInterval(tickClockAndCountdown, 500);
  startSession();
})();
