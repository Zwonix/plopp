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
      export_btn: "Spara HTML",
      tab_overview: "Översikt",
      tab_arena: "Orderbok & Sim",
      tab_telemetry: "Telemetri & Klocka",
      tab_research: "Forskning",
      loading_obs: "Ansluter till observatoriets realtidskanal...",
      empty_title: "Inga data än, recordern startar...",
      empty_sub: "Väntar på att de första marknadsflödena ska sparas.",
      system_status: "SYSTEMSTATUS",
      uptime_24h: "UPPTID 24H",
      since_incident: "SENASTE PROBLEM",
      quality_lbl: "DATAKVALITET",
      power_short: "MODUL J STYRKA",
      live_window_chip: "AKTIVT 15M-FÖNSTER",
      twap_zone_badge: "CHAINLINK 60s TWAP-ZON",
      just_now_title: "Bitcoin 15-minutersmarknad",
      up_down_explain: '"Up" betyder att slutpriset (Chainlink 60s TWAP) är lika med eller högre än startpriset.',
      phase_start: "Start låst",
      time_left: "kvar",
      current_btc: "AKTUELLT BTC-PRIS (SPOT)",
      price_to_beat: "MÅLPRIS (START)",
      diff_lbl: "AVSTÅND / BASIS",
      traj_title: "Prisrörelse & marknadens sannolikhet",
      crosshair_hint: "Hovra över grafen för exakta värden",
      leg_strike: "Målpris",
      recent_windows_lbl: "SENASTE MARKNADSRUNDOR (KLICKA FÖR DETALJER)",
      recording_goal: "Inspelningsmål (minst 21 dagar, mål 28)",
      mission_sub: "Klicka eller hovra över valfritt dygn. Efter 75%-gränsen låses orörd holdout-data.",
      days_unit: "dagar",
      leg_complete: "Komplett",
      leg_partial: "Pågående",
      leg_gaps: "Luckor",
      holdout_flag: "75% · ORÖRD HOLDOUT",
      feeds_title: "Datakällor & realtidspuls",
      feeds_sub: "Pulsen följer faktiska paket in. Klicka på understrukna termer för förklaring.",
      collected_title: "Insamlat & statistisk styrka",
      collected_sub: "Mekanisk kvalitetskontroll enligt förregistreringen.",
      cnt_markets: "Marknadsfönster",
      cnt_resolved: "Avgjorda",
      cnt_book_updates: "Bok-uppdateringar",
      cnt_trades: "Avslut i buffert",
      outcomes_tally: "Utfall (Up vs Down)",
      power_title: "Statistisk styrka (Module J)",
      honest_disclaimer: "Tidiga siffror är INTE bevis på en edge. Slutsatser dras först efter avslutad inspelning och ett enda test på orörd holdout-data.",
      sim_title: "Interaktiv kostnads-, glidnings- & latenskalkylator",
      sim_sub: "Simulerar exakt vad ett marknadsköp kostar i den riktiga orderboken just nu inklusive kurvavgift och prisglidning.",
      sim_buy_up: "Köp UP",
      sim_buy_down: "Köp DOWN",
      sim_order_size: "INSATS / ORDERSTORLEK",
      sim_rtt_note: "Din VPS-latens (Polymarket CLOB):",
      sim_avg_fill: "SNITTPRIS (BOOK WALK)",
      sim_slip: "PRISGLIDNING (SLIPPAGE)",
      sim_fee: "TAKER-AVGIFT",
      sim_breakeven: "KRÄVD VINSTCHANS",
      sim_decomp_lbl: "KOSTNADSFÖRDELNING AV ORDER",
      leg_fair: "Baspris",
      leg_slip: "Prisglidning",
      leg_fee: "Avgift",
      ob_title: "Kumulativt orderboksdjup",
      ob_tip: "Visar total volym vid varje prissteg — branta väggar minskar glidning.",
      poly_ob_lbl: "Polymarket (aktivt kontrakt)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      ladder_title: "Orderboksstege (Topp nivåer)",
      ladder_sub: "Kontraktvolym och dollar-djup på köp- och säljsida.",
      tape_title: "Live-avslut (Senaste affärer)",
      tape_sub: "Strömmade avslut över Polymarket och Binance.",
      timing_title: "Nätverkslatens (RTT) per börs",
      timing_why: "Avgör om prisförändringar hinner nås före snabbare aktörer.",
      clock_dial_title: "Klockavvikelse (NTP / w32tm)",
      clock_sub: "Fönster med klockfel >100 ms exkluderas mekaniskt.",
      safe_zone: "Säker zon ±50ms",
      incidents_title: "Luckor & avbrottsradar",
      incidents_sub: "Klicka på en markering i tidslinjen för att inspektera orsak och återställning.",
      inc_total: "AVBROTTSHÄNDELSER",
      inc_repaired: "AUTO-REPARERADE",
      inc_downtime: "TOTAL AVBROTTSTID",
      now_lbl: "Nu",
      growth_title: "Datatillväxt & diskutrymme",
      disk_used_lbl: "ANVÄND DISK",
      pipeline_title: "Forskningsprotokoll · Studiens faser",
      pipeline_sub: "Varje steg låser utvärderingsregler innan någon analys körs.",
      research_title: "Forskning (Offline-simulering)",
      research_sub: "Registrerade hypoteser, globalt försökstal och bästa ärliga resultat med klustrat 95% CI.",
      shadow_title: "SHADOW PAPER DRY-RUN (LÄSLÄGE)",
      res_experiments: "Körda experiment",
      res_trials: "Globalt antal försök",
      res_best_roi: "Bästa ärliga ROI",
      res_best_ci: "95% CI (klustrat)",
      th_hyp: "Hypotes",
      th_trades: "Affärer",
      th_brier: "Brier (M / Mkt)",
      th_date: "Datum",
      backtest_warning: "Backtest-resultat är övre gränser, inte prognoser. Inget resultat får styra riktig handel utan godkänt framåtblickande holdout-test.",
      shortcuts_hint: "Genvägar: [1–4] Flikar · [V] Enkel/Avancerat · [T] Tema · [L] SV/EN · [?] Ordlista",
      help_title: "Så fungerar det här & Ordlista",
      guide_title: "Studien i 5 steg",
      step1_t: "Spela in (28 d)",
      step1_d: "Systemet sparar publika orderböcker och avslut dygnet runt utan handel.",
      step2_t: "Datakvalitet",
      step2_d: "Fönster med luckor > 5 s eller klockfel > 100 ms exkluderas mekaniskt.",
      step3_t: "Analysera 75%",
      step3_d: "Modeller och kostnader testas endast på data före freeze-datum.",
      step4_t: "Holdout EN gång",
      step4_d: "Orörd framåtdata avgör om en verklig netto-edge finns.",
      step5_t: "Beslut",
      step5_d: "GO / PIVOT / EXTEND / STOP — noll edge är ett värdefullt resultat.",
      glossary_title: "Ordlista (enkla förklaringar)",
      happening_title: "Vad som händer just nu",
      ago_prefix: "för",
      ago_suffix: "sedan",
      never_seen: "aldrig mottagen",
      none_yet: "Inga avbrott",
      tip_happening: "Visa händelselogg",
      tip_theme: "Växla Nocturne / Arkivpapper [T]",
      tip_anim: "Pausa animationer [P]",
      tip_help: "Ordlista & guide [?]",
      tip_twap_band: "Chainlink 60s TWAP-avräkningsfönster",
      aria_tabs: "Observatoriets vyer",
      aria_detail: "Detaljnivå",
      aria_lang: "Språk",
      aria_theme: "Växla tema",
      aria_anim: "Pausa animationer",
      aria_help: "Ordlista och guide",
      aria_countdown: "Nedräkning för fönster",
      aria_contract_side: "Kontraktssida",
      aria_inc_window: "Tidsfönster för incidenter",
      aria_close: "Stäng",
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
      show_happening: "Live log",
      export_btn: "Save HTML",
      tab_overview: "Overview",
      tab_arena: "Order Book & Sim",
      tab_telemetry: "Telemetry & Clock",
      tab_research: "Research",
      loading_obs: "Connecting to observatory telemetry stream...",
      empty_title: "No data yet, recorder starting...",
      empty_sub: "Waiting for initial market feeds to persist.",
      system_status: "SYSTEM STATUS",
      uptime_24h: "24H UPTIME",
      since_incident: "LAST INCIDENT",
      quality_lbl: "DATA QUALITY",
      power_short: "MODULE J POWER",
      live_window_chip: "ACTIVE 15M WINDOW",
      twap_zone_badge: "CHAINLINK 60s TWAP ZONE",
      just_now_title: "Bitcoin 15-minute market",
      up_down_explain: '"Up" means final settlement (Chainlink 60s TWAP) finishes >= start strike.',
      phase_start: "Start locked",
      time_left: "left",
      current_btc: "LIVE BTC PRICE (SPOT)",
      price_to_beat: "STRIKE (START)",
      diff_lbl: "DISTANCE / BASIS",
      traj_title: "BTC spot & implied UP probability",
      crosshair_hint: "Hover chart for exact point-in-time readout",
      leg_strike: "Target",
      recent_windows_lbl: "RECENT WINDOWS (CLICK FOR SETTLEMENT DETAIL)",
      recording_goal: "Recording mission (min 21 days, target 28)",
      mission_sub: "Click or hover any day. Data past the 75% boundary stays completely untouched.",
      days_unit: "days",
      leg_complete: "Complete",
      leg_partial: "Active",
      leg_gaps: "Gaps",
      holdout_flag: "75% · UNTOUCHED HOLDOUT",
      feeds_title: "Data feeds & pulse",
      feeds_sub: "Waveforms mirror live packet flow. Click underlined terms for definitions.",
      collected_title: "Collected & statistical power",
      collected_sub: "Mechanical exclusion gate per Amendment 1.",
      cnt_markets: "Market windows",
      cnt_resolved: "Resolved",
      cnt_book_updates: "Book updates",
      cnt_trades: "Buffered trades",
      outcomes_tally: "Outcomes (Up vs Down)",
      power_title: "Statistical power (Module J)",
      honest_disclaimer: "Early results are NOT proof of an edge. Decisions wait for the single untouched forward holdout test.",
      sim_title: "Interactive Cost, Slippage & Latency Calculator",
      sim_sub: "Walks the live Polymarket order book at your stake including Polymarket fee curves.",
      sim_buy_up: "Buy UP",
      sim_buy_down: "Buy DOWN",
      sim_order_size: "ORDER SIZE",
      sim_rtt_note: "Measured VPS latency (Polymarket CLOB):",
      sim_avg_fill: "AVG FILL (BOOK WALK)",
      sim_slip: "SLIPPAGE",
      sim_fee: "TAKER FEE",
      sim_breakeven: "BREAK-EVEN WIN %",
      sim_decomp_lbl: "ORDER COST BREAKDOWN",
      leg_fair: "Base ask",
      leg_slip: "Slippage",
      leg_fee: "Fee",
      ob_title: "Cumulative order book depth",
      ob_tip: "Resting shares across price ticks — steep walls cut slippage.",
      poly_ob_lbl: "Polymarket (active side)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      ladder_title: "Order Book Ladder (Top levels)",
      ladder_sub: "Share quantity and USD depth across bid and ask tiers.",
      tape_title: "Live Trade Tape (Latest fills)",
      tape_sub: "Streamed executions across Polymarket and Binance.",
      timing_title: "Exchange Latency (RTT)",
      timing_why: "Determines whether moves are reachable ahead of faster desks.",
      clock_dial_title: "Clock drift (NTP / w32tm)",
      clock_sub: "Windows with clock drift >100 ms are excluded mechanically.",
      safe_zone: "Safe zone ±50ms",
      incidents_title: "Gaps & incident radar",
      incidents_sub: "Click any marker on the timeline to inspect cause and recovery.",
      inc_total: "INCIDENTS",
      inc_repaired: "AUTO-REPAIRED",
      inc_downtime: "TOTAL DOWNTIME",
      now_lbl: "Now",
      growth_title: "Data growth & disk headroom",
      disk_used_lbl: "DISK USED",
      pipeline_title: "Research Protocol · Study Phases",
      pipeline_sub: "Strict pre-registered progression preventing post-hoc tuning.",
      research_title: "Research (Offline Simulation)",
      research_sub: "Registered hypotheses, global trial count, and clustered 95% CI.",
      shadow_title: "SHADOW PAPER DRY-RUN (READ-ONLY)",
      res_experiments: "Experiments run",
      res_trials: "Global trial counter",
      res_best_roi: "Best honest ROI",
      res_best_ci: "95% CI (clustered)",
      th_hyp: "Hypothesis",
      th_trades: "Trades",
      th_brier: "Brier (M / Mkt)",
      th_date: "Date",
      backtest_warning: "Backtest figures are upper bounds, never forecasts. Live execution waits on untouched forward holdout.",
      shortcuts_hint: "Shortcuts: [1–4] Tabs · [V] Simple/Adv · [T] Theme · [L] SV/EN · [?] Glossary",
      help_title: "How this works & Glossary",
      guide_title: "The study in 5 steps",
      step1_t: "Record (28d)",
      step1_d: "Continuously records public order books and trades with zero trading code.",
      step2_t: "Data quality",
      step2_d: "Windows with gaps > 5 s or clock drift > 100 ms are mechanically excluded.",
      step3_t: "Analyze 75%",
      step3_d: "Models are fitted and evaluated strictly prior to the freeze date.",
      step4_t: "Holdout ONCE",
      step4_d: "Untouched forward data settles whether net executable edge exists.",
      step5_t: "Decide",
      step5_d: "GO / PIVOT / EXTEND / STOP — zero edge is a valid capital-saving finding.",
      glossary_title: "Glossary (plain language)",
      happening_title: "What is happening right now",
      ago_prefix: "",
      ago_suffix: "ago",
      never_seen: "never received",
      none_yet: "None",
      tip_happening: "Show live event log",
      tip_theme: "Toggle Dark / Swiss Paper theme [T]",
      tip_anim: "Pause animations [P]",
      tip_help: "Glossary & guide [?]",
      tip_twap_band: "Chainlink 60s TWAP settlement window",
      aria_tabs: "Observatory views",
      aria_detail: "Detail level",
      aria_lang: "Language",
      aria_theme: "Toggle theme",
      aria_anim: "Pause animations",
      aria_help: "Glossary and guide",
      aria_countdown: "Window countdown",
      aria_contract_side: "Contract side",
      aria_inc_window: "Incident window",
      aria_close: "Close",
    },
  };

  const GLOSSARY = {
    orderbook: {
      sv: ["Orderbok", "Lista över aktiva köp- (bids) och säljbud (asks) sorterade efter pris."],
      en: ["Order book", "Resting buy (bids) and sell (asks) offers sorted by price."],
    },
    spread: {
      sv: ["Spread", "Skillnaden mellan högsta köppris och lägsta säljpris — omedelbar kostnad vid marknadsköp."],
      en: ["Spread", "Gap between best bid and best ask — immediate crossing cost."],
    },
    rtt: {
      sv: ["Latens (RTT)", "Round-Trip Time: millisekunder för ett paket att nå börsen och tillbaka."],
      en: ["Latency (RTT)", "Round-Trip Time in ms to reach an exchange and return."],
    },
    sequence_gap: {
      sv: ["Sequence gap (lucka)", "Saknade sekvensnummer i prisflödet. Plopp loggar markör och hämtar ny ögonblicksbild."],
      en: ["Sequence gap", "Missing feed sequence IDs; Plopp logs a gap marker and re-syncs via REST."],
    },
    oracle: {
      sv: ["Chainlink TWAP", "Referenspriset (sista ~60 s viktat medelvärde) som formellt avgör Up/Down vid stängning."],
      en: ["Chainlink TWAP", "Reference settlement feed (final ~60s average) deciding Up vs Down at expiry."],
    },
    brier: {
      sv: ["Brier score", "Mäter träffsäkerheten mot verkliga utfall; lägre siffra är bättre."],
      en: ["Brier score", "Squared forecast calibration error vs outcomes; lower is better."],
    },
    holdout: {
      sv: ["Holdout (25%)", "Framtida data som hålls helt orörd tills det enda sluttestet."],
      en: ["Holdout (25%)", "Quarantined forward data evaluated exactly once at conclusion."],
    },
    power: {
      sv: ["Statistisk styrka", "Antal oberoende marknader som behövs för att skilja verklig edge från slump."],
      en: ["Statistical power", "Independent markets required to separate true edge from noise."],
    },
  };

  const qs = new URLSearchParams(window.location.search);
  const prefersReducedMotion = Boolean(
    window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches
  );
  const storedAnim = localStorage.getItem("plopp_anim");
  const state = {
    lang: localStorage.getItem("plopp_lang") || "sv",
    viewMode: qs.get("view") || localStorage.getItem("plopp_view") || "simple",
    activeTab: localStorage.getItem("plopp_tab") || "overview",
    theme: localStorage.getItem("plopp_theme") || "dark",
    animPaused: storedAnim ? storedAnim === "paused" : prefersReducedMotion,
    incWindow: "24h",
    simSizeUsd: 100,
    simSide: "Up",
    selectedDayIdx: null,
    selectedWindowSlug: null,
    selectedActiveSlug: null,
    data: null,
    prevBtc: null,
    charts: {},
    renderedCounters: {},
    arenaHoverMeta: null,
    sse: null,
    sseRetries: 0,
    sseTimer: null,
    incidentsByWindow: {},
    incidentsFetching: null,
    feedSignature: "",
    latencySignature: "",
    tfSignature: "",
    lastFocusedEl: null,
  };

  function esc(v) {
    return String(v ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function safeCssEsc(v) {
    const s = String(v ?? "");
    return typeof window.CSS !== "undefined" && typeof window.CSS.escape === "function"
      ? window.CSS.escape(s)
      : s.replace(/[^a-zA-Z0-9_-]/g, "\\$&");
  }

  function safeUtcTime(ms, fallback = "--:--:--") {
    const n = Number(ms);
    if (!Number.isFinite(n)) return fallback;
    const d = new Date(n);
    if (Number.isNaN(d.getTime())) return fallback;
    return d.toISOString().slice(11, 19);
  }

  function safeUtcDateTime(ms, fallback = "--") {
    const n = Number(ms);
    if (!Number.isFinite(n)) return fallback;
    const d = new Date(n);
    if (Number.isNaN(d.getTime())) return fallback;
    return d.toISOString().replace("T", " ").slice(0, 19);
  }

  function timeframeSeconds(tf) {
    if (!tf) return null;
    const m = String(tf).trim().toLowerCase().match(/^(\d+)([mhd])$/);
    if (!m) return null;
    const n = Number(m[1]);
    if (!Number.isFinite(n) || n <= 0) return null;
    const unit = m[2] === "m" ? 60 : m[2] === "h" ? 3600 : 86400;
    return n * unit;
  }

  function inferMarketIntervalS(mkt, fallbackMkt = null) {
    const src = mkt || fallbackMkt;
    if (!src) return 900;
    const explicit = Number(src.interval_s);
    if (Number.isFinite(explicit) && explicit > 0) return explicit;
    const fromTf = timeframeSeconds(src.timeframe);
    if (fromTf) return fromTf;
    const slugMatch = String(src.slug || "").toLowerCase().match(/-(\d+[mhd])-\d+$/);
    if (slugMatch) {
      const fromSlug = timeframeSeconds(slugMatch[1]);
      if (fromSlug) return fromSlug;
    }
    const stMs = src.event_start_time ? Date.parse(src.event_start_time) : NaN;
    const enMs = src.end_date ? Date.parse(src.end_date) : NaN;
    if (!Number.isNaN(stMs) && !Number.isNaN(enMs) && enMs > stMs) {
      return Math.max(1, Math.round((enMs - stMs) / 1000));
    }
    return 900;
  }

  function formatDurationLabel(intervalS) {
    const s = Math.max(1, Math.round(Number(intervalS) || 900));
    if (s % 86400 === 0) return `${s / 86400}D`;
    if (s % 3600 === 0) return `${s / 3600}H`;
    if (s % 60 === 0) return `${s / 60}M`;
    return `${s}S`;
  }

  function formatWindowMmSs(totalS) {
    const s = Math.max(0, Math.round(Number(totalS) || 0));
    const mm = String(Math.floor(s / 60)).padStart(2, "0");
    const ss = String(s % 60).padStart(2, "0");
    return `${mm}:${ss}`;
  }

  function pickActiveMarket(d) {
    const list = d?.live?.active_markets || [];
    if (!list.length) return null;
    if (state.selectedActiveSlug) {
      const found = list.find((m) => m.slug === state.selectedActiveSlug);
      if (found) return found;
    }
    return list[0];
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

  function initChronoTicks() {
    const g = document.getElementById("chrono-ticks");
    if (!g || g.children.length > 0) return;
    let lines = "";
    for (let i = 0; i < 60; i++) {
      const ang = (i * 6 - 90) * (Math.PI / 180);
      const major = i % 5 === 0;
      const r1 = major ? 50.5 : 52.5;
      const r2 = 56.5;
      const x1 = (60 + r1 * Math.cos(ang)).toFixed(2);
      const y1 = (60 + r1 * Math.sin(ang)).toFixed(2);
      const x2 = (60 + r2 * Math.cos(ang)).toFixed(2);
      const y2 = (60 + r2 * Math.sin(ang)).toFixed(2);
      lines += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}"${major ? ' class="is-major"' : ""}/>`;
    }
    g.innerHTML = lines;
  }

  function cssVar(name, fallback) {
    const val = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return val || fallback;
  }

  function themeColors() {
    const light = state.theme === "light";
    return {
      tick: light ? "#585c66" : "#8b92a1",
      grid: light ? "rgba(21,23,28,0.09)" : "rgba(255,255,255,0.06)",
      btc: light ? "#15171c" : "#eceff4",
      btcFill: light ? "rgba(21,23,28,0.08)" : "rgba(236,239,244,0.08)",
      accent: light ? "#c57800" : "#e69f2a",
      accentFill: light ? "rgba(197,120,0,0.14)" : "rgba(230,159,42,0.14)",
      up: light ? "#058a53" : "#10d685",
      upFill: light ? "rgba(5,138,83,0.18)" : "rgba(16,214,133,0.18)",
      down: light ? "#c92a2a" : "#ef4444",
      downFill: light ? "rgba(201,42,42,0.18)" : "rgba(239,68,68,0.18)",
      surface: light ? "#f7f4ec" : "#111317",
    };
  }

  const ploppObservatoryPlugin = {
    id: "ploppObservatoryPlugin",
    afterDatasetsDraw(chart) {
      if (chart.canvas.id !== "chart-live-arena") return;
      const { ctx, chartArea, scales, tooltip } = chart;
      if (!chartArea) return;
      const tc = themeColors();

      // Strike tag directly on right edge of Target line (always clamped inside plot area)
      const strikeDs = chart.data.datasets.find((d) => d._isStrike);
      if (strikeDs && strikeDs.data?.length && scales.yBtc) {
        const strikeVal = Number(strikeDs.data[0]);
        const rawYPx = scales.yBtc.getPixelForValue(strikeVal);
        const yPx = Math.max(chartArea.top + 11, Math.min(chartArea.bottom - 11, rawYPx));
        const lbl = `$${strikeVal.toLocaleString("en-US", { maximumFractionDigits: 2 })}`;
        ctx.save();
        ctx.font = '700 10px "Cascadia Mono", Consolas, monospace';
        const tw = ctx.measureText(lbl).width + 10;
        const bx = chartArea.left + 6;
        const by = yPx - 9;
        ctx.fillStyle = tc.surface;
        ctx.strokeStyle = tc.accent;
        ctx.lineWidth = 1;
        ctx.fillRect(bx, by, tw, 18);
        ctx.strokeRect(bx, by, tw, 18);
        ctx.fillStyle = tc.accent;
        ctx.textBaseline = "middle";
        ctx.fillText(lbl, bx + 5, yPx + 0.5);
        ctx.restore();
      }

      // Vertical hover crosshair line
      const active = tooltip?.getActiveElements?.() || [];
      if (active.length) {
        const x = active[0].element.x;
        ctx.save();
        ctx.beginPath();
        ctx.setLineDash([3, 3]);
        ctx.strokeStyle = tc.accent;
        ctx.lineWidth = 1;
        ctx.moveTo(x, chartArea.top);
        ctx.lineTo(x, chartArea.bottom);
        ctx.stroke();
        ctx.restore();
      }
    },
  };

  if (typeof window.Chart !== "undefined") {
    window.Chart.register(ploppObservatoryPlugin);
  }

  function pruneOrphanCharts() {
    Object.keys(state.charts).forEach((cid) => {
      const ch = state.charts[cid];
      if (!ch || !ch.canvas || !document.contains(ch.canvas)) {
        try {
          ch?.destroy?.();
        } catch (_) {}
        delete state.charts[cid];
      }
    });
  }

  function upsertChart(canvasId, cfgBuilder) {
    if (typeof window.Chart === "undefined") return;
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    if (state.charts[canvasId] && state.charts[canvasId].canvas !== canvas) {
      state.charts[canvasId].destroy();
      delete state.charts[canvasId];
    }
    // Defer rendering hidden-tab charts until their pane becomes visible
    if (canvas.offsetParent === null) return;
    const built = cfgBuilder();
    const animOff = state.animPaused || prefersReducedMotion;
    if (state.charts[canvasId]) {
      const ch = state.charts[canvasId];
      ch.data.labels = built.data.labels;
      ch.data.datasets = built.data.datasets;
      if (built.options?.scales) ch.options.scales = built.options.scales;
      if (built.options?.plugins) ch.options.plugins = built.options.plugins;
      if (built.options?.onHover) ch.options.onHover = built.options.onHover;
      ch.options.animation = animOff ? false : { duration: 180 };
      ch.update("none");
    } else {
      built.options = built.options || {};
      built.options.animation = animOff ? false : { duration: 220 };
      state.charts[canvasId] = new window.Chart(canvas.getContext("2d"), built);
    }
  }

  function animateCounter(el, targetVal) {
    if (!el || targetVal === null || targetVal === undefined) return;
    const id = el.id;
    const prev = state.renderedCounters[id] ?? 0;
    state.renderedCounters[id] = targetVal;
    if (document.body.classList.contains("no-anim") || prefersReducedMotion || prev === targetVal) {
      el.textContent = Number(targetVal).toLocaleString("sv-SE");
      return;
    }
    const start = performance.now();
    const dur = 380;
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
    document.querySelectorAll("[data-i18n-title]").forEach((el) => {
      el.setAttribute("title", t(el.dataset.i18nTitle));
    });
    document.querySelectorAll("[data-i18n-aria]").forEach((el) => {
      el.setAttribute("aria-label", t(el.dataset.i18nAria));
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
    const animBtn = document.getElementById("btn-anim");
    animBtn.classList.toggle("active", state.animPaused);
    animBtn.setAttribute("aria-pressed", state.animPaused ? "true" : "false");
    animBtn.innerHTML = state.animPaused ? "&#9654;" : "&#10074;&#10074;";

    const simpleBtn = document.getElementById("btn-simple");
    const advBtn = document.getElementById("btn-advanced");
    simpleBtn.classList.toggle("active", state.viewMode === "simple");
    advBtn.classList.toggle("active", state.viewMode === "advanced");
    simpleBtn.setAttribute("aria-pressed", state.viewMode === "simple" ? "true" : "false");
    advBtn.setAttribute("aria-pressed", state.viewMode === "advanced" ? "true" : "false");

    document.querySelectorAll("[data-lang]").forEach((b) => {
      const active = b.dataset.lang === state.lang;
      b.classList.toggle("active", active);
      b.setAttribute("aria-pressed", active ? "true" : "false");
    });

    const tabsNav = document.getElementById("adv-tabs");
    const tabKey = state.viewMode === "advanced" ? state.activeTab : "overview";
    tabsNav.classList.toggle("hidden", state.viewMode !== "advanced");
    document.querySelectorAll(".tab-item").forEach((b) => {
      const active = b.dataset.tab === tabKey;
      b.classList.toggle("active", active);
      b.setAttribute("aria-selected", active ? "true" : "false");
    });
    document.querySelectorAll(".tab-pane").forEach((p) => {
      const show = p.dataset.pane === tabKey;
      p.classList.toggle("hidden", !show);
      p.classList.toggle("active", show);
    });
    Object.values(state.charts).forEach((ch) => {
      if (ch && ch.canvas && ch.canvas.offsetParent !== null) {
        try {
          ch.resize();
        } catch (_) {}
      }
    });
  }

  function renderArenaChart(live, mkt) {
    const rawHist = (live?.price_history || []).filter((p) => p.btc_mid != null);
    const slugHist = mkt?.slug ? rawHist.filter((p) => !p.active_slug || p.active_slug === mkt.slug) : rawHist;
    const hist = slugHist.length >= 2 ? slugHist : rawHist;
    if (!hist.length) return;
    const strike = mkt?.price_to_beat ?? hist[hist.length - 1]?.price_to_beat ?? null;
    const labels = hist.map((p) => safeUtcTime(p.ts_ms, "--:--:--"));
    const btcVals = hist.map((p) => Number(p.btc_mid));
    const probVals = hist.map((p) => (p.poly_up_mid != null ? Number(p.poly_up_mid) * 100.0 : null));
    const tc = themeColors();
    state.arenaHoverMeta = { labels, btcVals, probVals, strike };

    const datasets = [
      {
        label: "BTC ($)",
        data: btcVals,
        yAxisID: "yBtc",
        borderColor: tc.btc,
        backgroundColor: tc.btcFill,
        fill: true,
        tension: 0.18,
        pointRadius: (ctx) => (ctx.dataIndex === btcVals.length - 1 ? 3.5 : 0),
        pointBackgroundColor: tc.btc,
        borderWidth: 2,
      },
      {
        label: "UP %",
        data: probVals,
        yAxisID: "yProb",
        borderColor: tc.up,
        backgroundColor: "transparent",
        tension: 0.15,
        pointRadius: (ctx) => (ctx.dataIndex === probVals.length - 1 ? 3.5 : 0),
        pointBackgroundColor: tc.up,
        borderWidth: 2,
      },
    ];
    if (strike != null) {
      datasets.push({
        label: t("leg_strike"),
        _isStrike: true,
        data: labels.map(() => Number(strike)),
        yAxisID: "yBtc",
        borderColor: tc.accent,
        borderDash: [5, 4],
        pointRadius: 0,
        borderWidth: 1.5,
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
        onHover(_evt, elems) {
          const readout = document.getElementById("chart-crosshair-readout");
          if (!readout || !state.arenaHoverMeta) return;
          if (!elems || !elems.length) {
            readout.textContent = t("crosshair_hint");
            return;
          }
          const idx = elems[0].index;
          const m = state.arenaHoverMeta;
          const ts = m.labels[idx] || "--";
          const b = m.btcVals[idx];
          const p = m.probVals[idx];
          const diff = m.strike != null && b != null ? b - Number(m.strike) : null;
          const dStr = diff != null ? ` (${diff >= 0 ? "+" : ""}${diff.toFixed(1)}$)` : "";
          const pStr = p != null ? `${p.toFixed(1)}%` : "--";
          readout.textContent = `${ts} UTC · BTC $${Number(b).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}${dStr} · UP ${pStr}`;
        },
        plugins: { legend: { display: false }, tooltip: { enabled: false } },
        scales: {
          x: { ticks: { maxTicksLimit: 6, color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" } }, grid: { color: tc.grid } },
          yBtc: {
            position: "left",
            grace: "10%",
            ticks: { maxTicksLimit: 5, color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" }, callback: (v) => `$${Number(v).toLocaleString("en-US")}` },
            grid: { color: tc.grid },
          },
          yProb: {
            position: "right",
            min: 0,
            max: 100,
            ticks: { stepSize: 25, color: tc.up, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" }, callback: (v) => `${v}%` },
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
            borderColor: tc.up,
            backgroundColor: tc.upFill,
            fill: true,
            stepped: true,
            pointRadius: 0,
            borderWidth: 2,
          },
          {
            label: "Asks",
            data: askData,
            borderColor: tc.down,
            backgroundColor: tc.downFill,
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
          x: { ticks: { maxTicksLimit: 6, color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" } }, grid: { color: tc.grid } },
          y: { ticks: { maxTicksLimit: 4, color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" } }, grid: { color: tc.grid } },
        },
      },
    }));
  }

  function renderSparkline(canvasId, values, color, fillColor) {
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
            backgroundColor: fillColor || "transparent",
            fill: Boolean(fillColor),
            tension: 0.25,
            pointRadius: 0,
            borderWidth: 1.6,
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

  function ecgPathFor(status, rate) {
    if (status === "error") return "M 0 11 L 180 11";
    if (rate === null || rate === undefined || rate <= 0) return "M 0 11 L 72 11 L 78 9 L 84 13 L 90 11 L 180 11";
    return "M 0 11 L 24 11 L 30 3 L 36 18 L 42 5 L 48 15 L 54 11 L 102 11 L 108 3 L 114 18 L 120 5 L 126 15 L 132 11 L 180 11";
  }

  function renderRecentWindows(d, activeSlug) {
    const strip = document.getElementById("recent-windows-strip");
    const detailEl = document.getElementById("recent-win-detail");
    if (!strip) return;
    const rows = (d.markets_list || []).slice(0, 12);
    if (!rows.length) {
      strip.innerHTML = `<span class="muted">--</span>`;
      if (detailEl) detailEl.textContent = "--";
      return;
    }

    strip.innerHTML = rows
      .map((m, idx) => {
        const tm = m.event_start_time ? String(m.event_start_time).slice(11, 16) : "--:--";
        const isActive = m.slug === activeSlug && !m.closed;
        let cls = "res-pending";
        let glyph = "&#9203;";
        let diffTxt = "";
        if (m.winning_outcome === "Up") {
          cls = "res-up";
          glyph = "&#9650; UP";
        } else if (m.winning_outcome === "Down") {
          cls = "res-down";
          glyph = "&#9660; DN";
        } else if (isActive) {
          cls = "res-live";
          glyph = "&#9679; LIVE";
        }
        if (m.price_to_beat != null && m.final_price != null) {
          const df = Number(m.final_price) - Number(m.price_to_beat);
          diffTxt = ` ${df >= 0 ? "+" : ""}${df.toFixed(0)}$`;
        }
        const selected = (state.selectedWindowSlug ? m.slug === state.selectedWindowSlug : idx === 0) ? " selected" : "";
        return `<button type="button" class="rw-chip ${cls}${selected}" data-widx="${idx}">${esc(tm)} ${glyph}${esc(diffTxt)}</button>`;
      })
      .join("");

    const showDetail = (m) => {
      if (!detailEl || !m) return;
      const st = m.event_start_time ? String(m.event_start_time).slice(11, 16) : "--";
      const en = m.end_date ? String(m.end_date).slice(11, 16) : "--";
      const strike = m.price_to_beat != null ? `$${Number(m.price_to_beat).toLocaleString("en-US", { maximumFractionDigits: 2 })}` : "--";
      const fin = m.final_price != null ? `$${Number(m.final_price).toLocaleString("en-US", { maximumFractionDigits: 2 })}` : "--";
      const resTxt = m.winning_outcome || m.resolution_status || "--";
      const lblK = state.lang === "sv" ? "Målpris" : "Strike";
      const lblF = state.lang === "sv" ? "Slutpris" : "Final";
      detailEl.textContent = `${m.slug} · ${st}–${en} UTC · ${lblK} ${strike} → ${lblF} ${fin} · ${resTxt}`;
    };

    const initial = rows.find((m) => m.slug === state.selectedWindowSlug) || rows[0];
    showDetail(initial);

    strip.querySelectorAll(".rw-chip").forEach((btn) =>
      btn.addEventListener("click", () => {
        const idx = Number(btn.dataset.widx);
        const m = rows[idx];
        if (!m) return;
        state.selectedWindowSlug = m.slug;
        strip.querySelectorAll(".rw-chip").forEach((b) => b.classList.remove("selected"));
        btn.classList.add("selected");
        showDetail(m);
      })
    );
  }

  function renderFeedsRack(cards) {
    const grid = document.getElementById("feed-health-grid");
    if (!grid) return;
    const sig = cards.map((c) => c.id).join("|");
    if (sig !== state.feedSignature) {
      state.feedSignature = sig;
      grid.innerHTML = cards
        .map((c) => {
          const st = ["ok", "warn", "error"].includes(c.status) ? c.status : "warn";
          return `<article class="feed-cell status-${st}" data-fid="${esc(c.id)}">
            <div class="feed-head">
              <span class="feed-title"></span>
              <span class="feed-badge mono"></span>
            </div>
            <div class="ecg-channel"><svg class="ecg-svg" viewBox="0 0 180 22" preserveAspectRatio="none"><path class="ecg-path" d=""></path></svg></div>
            ${c.sparkline?.length ? `<div class="spark-wrap"><canvas id="spark-${esc(c.id)}"></canvas></div>` : ""}
            <div class="feed-foot mono"><span class="feed-age"></span></div>
            <p class="feed-note"></p>
          </article>`;
        })
        .join("");
      pruneOrphanCharts();
    }

    const tc = themeColors();
    cards.forEach((c) => {
      const cell = grid.querySelector(`.feed-cell[data-fid="${safeCssEsc(c.id)}"]`);
      if (!cell) return;
      const st = ["ok", "warn", "error"].includes(c.status) ? c.status : "warn";
      cell.className = `feed-cell status-${st}`;
      cell.querySelector(".feed-title").textContent = state.lang === "sv" ? c.label_sv : c.label_en;
      const badge = cell.querySelector(".feed-badge");
      const iconChar = st === "error" ? "\u2717" : st === "warn" ? "!" : "\u2713";
      badge.className = `feed-badge mono st-${st}`;
      badge.textContent = `${iconChar} ${c.value_text ?? "--"}`;
      cell.querySelector(".ecg-path").setAttribute("d", ecgPathFor(st, c.rate_per_s));
      cell.querySelector(".feed-age").textContent = fmtAge(c.last_age_s);
      const expl = state.lang === "sv" ? c.explanation_sv : c.explanation_en;
      const act = state.lang === "sv" ? c.action_sv : c.action_en;
      const noteEl = cell.querySelector(".feed-note");
      noteEl.innerHTML = `${esc(expl)}${act ? ` <strong>${esc(act)}</strong>` : ""}`;
      if (c.sparkline?.length) {
        const sc = st === "error" ? tc.down : st === "warn" ? tc.accent : tc.up;
        renderSparkline(`spark-${c.id}`, c.sparkline, sc, st === "error" ? tc.downFill : tc.accentFill);
      }
    });
  }

  function runOrderSimulator(mkt, d) {
    const sizeUsd = state.simSizeUsd;
    document.getElementById("sim-size-val").textContent = `$${sizeUsd.toLocaleString("en-US")}`;

    const polyLat = (d?.latency_detail || []).find((x) => x.target === "polymarket_clob");
    const rttEl = document.getElementById("sim-rtt-badge");
    if (rttEl) {
      rttEl.textContent = polyLat ? `p50 ${polyLat.p50_ms}ms · p95 ${polyLat.p95_ms}ms` : "-- ms";
    }

    const sideOb = mkt?.outcomes?.[state.simSide];
    const asks = [...(sideOb?.asks || [])].sort((a, b) => a.price - b.price);
    const avgEl = document.getElementById("sim-avg-px");
    const lvlsEl = document.getElementById("sim-levels-used");
    const slipEl = document.getElementById("sim-slippage");
    const slipPctEl = document.getElementById("sim-slip-pct");
    const feeEl = document.getElementById("sim-fee");
    const beEl = document.getElementById("sim-breakeven");
    const depthEl = document.getElementById("sim-depth-avail");
    const verdEl = document.getElementById("sim-plain-verdict");

    const feeModeEl = document.getElementById("sim-fee-mode");
    if (feeModeEl) {
      feeModeEl.textContent = state.lang === "sv" ? "Polymarket-kurva" : "Polymarket curve";
    }
    if (!asks.length) {
      [avgEl, slipEl, feeEl, beEl, lvlsEl, slipPctEl, depthEl].forEach((x) => { if (x) x.textContent = "--"; });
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
    let levelsUsed = 0;
    const totalAvailUsd = asks.reduce((acc, l) => acc + Number(l.price) * Number(l.size), 0);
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
      levelsUsed += 1;
      if (remUsd <= 1e-6) break;
    }

    if (totShares <= 0) return;

    const avgPx = totSpent / totShares;
    const slipCents = Math.max(0, (avgPx - topAsk) * 100);
    const slipPct = topAsk > 0 ? ((avgPx - topAsk) / topAsk) * 100 : 0;
    const feeUsd = totShares * feeRate * avgPx * Math.pow(Math.max(0, 1 - avgPx), feeExp);
    const feePct = (feeUsd / Math.max(1e-9, totSpent)) * 100;
    const totalCostPerShare = (totSpent + feeUsd) / totShares;
    const breakEvenPct = Math.min(99.9, totalCostPerShare * 100);
    const unfilled = remUsd > 1.0;

    avgEl.textContent = `${(avgPx * 100).toFixed(2)}¢`;
    lvlsEl.textContent = state.lang === "sv" ? `Äter ${levelsUsed} nivåer` : `Crosses ${levelsUsed} tiers`;
    slipEl.textContent = `+${slipCents.toFixed(2)}¢`;
    slipPctEl.textContent = `+${slipPct.toFixed(2)}%`;
    feeEl.textContent = `$${feeUsd.toFixed(2)} (${feePct.toFixed(2)}%)`;
    beEl.textContent = `${breakEvenPct.toFixed(1)}%`;
    depthEl.textContent = state.lang === "sv" ? `Synligt sälj-djup: $${totalAvailUsd.toFixed(0)}` : `Visible ask depth: $${totalAvailUsd.toFixed(0)}`;

    const denom = totSpent + feeUsd;
    const slipDollar = Math.max(0, (avgPx - topAsk) * totShares);
    const fairDollar = Math.max(0, totSpent - slipDollar);
    const fW = (fairDollar / denom) * 100;
    const sW = (slipDollar / denom) * 100;
    const feW = (feeUsd / denom) * 100;
    document.getElementById("decomp-fair").style.width = `${fW.toFixed(1)}%`;
    document.getElementById("decomp-slip").style.width = `${sW.toFixed(1)}%`;
    document.getElementById("decomp-fee").style.width = `${feW.toFixed(1)}%`;

    if (state.lang === "sv") {
      verdEl.textContent = unfilled
        ? `Orderboken rymmer bara $${totSpent.toFixed(0)} av $${sizeUsd} på ${state.simSide}. Kräver minst ${breakEvenPct.toFixed(1)}% vinstchans.`
        : `För $${sizeUsd} köper du ${totShares.toFixed(1)} ${state.simSide}-kontrakt @ ${(avgPx * 100).toFixed(2)}¢ (kräver ${breakEvenPct.toFixed(1)}% vinstchans för break-even).`;
    } else {
      verdEl.textContent = unfilled
        ? `Top asks hold $${totSpent.toFixed(0)} of $${sizeUsd} on ${state.simSide}. Requires >= ${breakEvenPct.toFixed(1)}% win rate.`
        : `At $${sizeUsd}, fill ${totShares.toFixed(1)} ${state.simSide} shares @ ${(avgPx * 100).toFixed(2)}¢ (${breakEvenPct.toFixed(1)}% break-even win rate).`;
    }
  }

  function renderOrderbookLadder(ob) {
    const el = document.getElementById("ob-ladder");
    if (!el) return;
    if (!ob || (!ob.bids?.length && !ob.asks?.length)) {
      el.innerHTML = `<div class="muted" style="padding:12px">--</div>`;
      return;
    }
    const asks = [...(ob.asks || [])].sort((a, b) => a.price - b.price).slice(0, 6).reverse();
    const bids = [...(ob.bids || [])].sort((a, b) => b.price - a.price).slice(0, 6);
    const maxSz = Math.max(1, ...asks.map((x) => x.size), ...bids.map((x) => x.size));

    const askRows = asks
      .map((a) => {
        const px = Number(a.price || 0);
        const sz = Number(a.size || 0);
        const w = Math.min(100, (sz / maxSz) * 100).toFixed(1);
        return `<div class="ob-row ask"><div class="ob-depth-fill" style="width:${w}%"></div><span class="text-down">${(px * 100).toFixed(1)}¢</span><span class="r">${sz.toFixed(1)}</span><span class="r muted">$${(px * sz).toFixed(1)}</span></div>`;
      })
      .join("");
    const bidRows = bids
      .map((b) => {
        const px = Number(b.price || 0);
        const sz = Number(b.size || 0);
        const w = Math.min(100, (sz / maxSz) * 100).toFixed(1);
        return `<div class="ob-row bid"><div class="ob-depth-fill" style="width:${w}%"></div><span class="text-up">${(px * 100).toFixed(1)}¢</span><span class="r">${sz.toFixed(1)}</span><span class="r muted">$${(px * sz).toFixed(1)}</span></div>`;
      })
      .join("");
    const spr = ob.spread != null ? `${(ob.spread * 100).toFixed(1)}¢` : "--";
    el.innerHTML = `${askRows}<div class="ob-divider">SPREAD · ${esc(spr)}</div>${bidRows}`;
  }

  function renderTradeTape(trades) {
    const el = document.getElementById("trade-tape");
    if (!el) return;
    const rows = (trades || []).slice(0, 24);
    if (!rows.length) {
      el.innerHTML = `<div class="muted" style="padding:12px">${esc(t("empty_sub"))}</div>`;
      return;
    }
    el.innerHTML = rows
      .map((tr) => {
        const ts = safeUtcTime(tr.ts_ms, "--:--:--");
        const side = String(tr.side || "").toUpperCase();
        const cls = side === "BUY" ? "text-up" : "text-down";
        const pVal = Number(tr.price || 0);
        const sVal = Number(tr.size || 0);
        const px = tr.source === "binance" ? `$${pVal.toFixed(2)}` : `${(pVal * 100).toFixed(1)}¢`;
        return `<div class="tape-row"><span class="muted">${esc(ts)}</span><span>${esc(tr.source)}</span><strong class="${cls}">${esc(side)}</strong><span>${esc(px)}</span><span class="r">${sVal.toFixed(2)}</span></div>`;
      })
      .join("");
  }

  function renderClockHistoryChart(history) {
    const pts = (history || []).filter((r) => r.offset_ms != null);
    if (!pts.length) return;
    const tc = themeColors();
    const labels = pts.map((r) => safeUtcTime(Number(r.ts_ns) / 1e6, "--:--").slice(0, 5));
    const vals = pts.map((r) => Number(r.offset_ms));
    const thresh = (v) => labels.map(() => v);

    upsertChart("chart-clock-history", () => ({
      type: "line",
      data: {
        labels,
        datasets: [
          { label: "Drift (ms)", data: vals, borderColor: tc.accent, backgroundColor: tc.accentFill, fill: false, tension: 0.2, pointRadius: 1.5, borderWidth: 1.8 },
          { label: "+100ms", data: thresh(100), borderColor: tc.down, borderDash: [3, 3], pointRadius: 0, borderWidth: 1 },
          { label: "-100ms", data: thresh(-100), borderColor: tc.down, borderDash: [3, 3], pointRadius: 0, borderWidth: 1 },
          { label: "0ms", data: thresh(0), borderColor: tc.grid, pointRadius: 0, borderWidth: 1 },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { maxTicksLimit: 5, color: tc.tick, font: { size: 9, family: "Cascadia Mono, Consolas, monospace" } }, grid: { display: false } },
          y: { ticks: { maxTicksLimit: 4, color: tc.tick, font: { size: 9, family: "Cascadia Mono, Consolas, monospace" }, callback: (v) => `${v}ms` }, grid: { color: tc.grid } },
        },
      },
    }));
  }

  function refreshIncidentWindow(win, knownSummaryCount = null) {
    if (state.incidentsFetching === win) return;
    state.incidentsFetching = win;
    fetch(`/api/incidents?window=${encodeURIComponent(win)}`)
      .then((r) => (r.ok ? r.json() : null))
      .then((res) => {
        if (res && res.window) {
          state.incidentsByWindow[res.window] = {
            fetchedAt: Date.now(),
            knownCount: knownSummaryCount,
            data: res,
          };
          if (state.data && state.viewMode === "advanced" && state.activeTab === "telemetry" && state.incWindow === res.window) {
            renderIncidentTimeline(state.data, true);
          }
        }
      })
      .catch(() => {})
      .finally(() => {
        if (state.incidentsFetching === win) state.incidentsFetching = null;
      });
  }

  function renderIncidentTimeline(d, fromApi = false) {
    const win = state.incWindow === "7d" ? "7d" : "24h";
    const hours = win === "7d" ? 168 : 24;
    const nowNs = Date.now() * 1e6;
    const startNs = nowNs - hours * 3600 * 1e9;
    const summaryFallback = win === "7d" ? d.incidents_summary?.last_7d : d.incidents_summary?.last_24h;
    const summaryTotal = summaryFallback?.total_count ?? null;
    const cachedEntry = state.incidentsByWindow[win];
    const apiData = cachedEntry?.data || null;
    const events = apiData?.events
      ? apiData.events
      : (d.gap_events_recent || []).filter((e) => Number(e.recv_ts_ns) >= startNs);

    const totalCnt = apiData?.total_count ?? summaryFallback?.total_count ?? events.length;
    const totMs = apiData?.total_duration_ms ?? summaryFallback?.total_duration_ms ?? events.reduce((a, e) => a + (e.gap_duration_ms || 0), 0);

    document.getElementById("inc-cnt-total").textContent = String(totalCnt);
    document.getElementById("inc-cnt-repaired").textContent = String(totalCnt);
    document.getElementById("inc-cnt-dur").textContent = `${(Number(totMs) / 1000).toFixed(1)} s`;
    document.getElementById("tl-start").textContent = win === "7d" ? "-7d" : "-24h";
    document.getElementById("tl-mid").textContent = win === "7d" ? "-3.5d" : "-12h";

    const stale = !cachedEntry || (Date.now() - cachedEntry.fetchedAt) > 15000 || (summaryTotal !== null && cachedEntry.knownCount !== summaryTotal);
    if (!fromApi && stale) {
      refreshIncidentWindow(win, summaryTotal);
    }

    const tl = document.getElementById("incident-timeline");
    tl.innerHTML = events
      .map((e, idx) => {
        const pct = Math.max(1, Math.min(99, ((Number(e.recv_ts_ns) - startNs) / Math.max(1, nowNs - startNs)) * 100));
        const sev = (e.gap_duration_ms || 0) >= 5000 || ["heartbeat_timeout", "ws_closed", "ws_exception"].includes(e.reason) ? " severe" : "";
        return `<button type="button" class="blip${sev}" data-idx="${idx}" style="left:${pct.toFixed(2)}%" title="${esc(e.feed)}: ${esc(e.reason)}" aria-label="${esc(e.feed)}: ${esc(e.reason)}"></button>`;
      })
      .join("");

    tl.querySelectorAll(".blip").forEach((b) =>
      b.addEventListener("click", () => {
        const ev = events[Number(b.dataset.idx)];
        const box = document.getElementById("incident-detail-box");
        if (!ev) return;
        const ts = safeUtcDateTime(Number(ev.recv_ts_ns) / 1e6, "--");
        const dur = ev.gap_duration_ms != null ? `${(ev.gap_duration_ms / 1000).toFixed(1)} s` : "< 1 s";
        const repLbl = state.lang === "sv" ? "Auto-reparerad" : "Auto-repaired";
        box.classList.remove("hidden");
        box.textContent = `${ts} UTC · ${ev.feed} · ${ev.reason} · ${dur} · ${repLbl} (${ev.details || "--"})`;
      })
    );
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

    // 1. Health Telegraph Band
    const b = d.banner || {};
    const col = d.collected || {};
    const hero = document.getElementById("hero-banner");
    hero.className = `panel-frame health-band level-${b.level || "ok"}`;
    document.getElementById("hero-icon").textContent = b.level === "error" ? "\u2717" : b.level === "warn" ? "!" : "\u2713";
    document.getElementById("hero-headline").textContent = state.lang === "sv" ? b.headline_sv : b.headline_en;
    document.getElementById("hero-reason").textContent = state.lang === "sv" ? b.reason_sv : b.reason_en;
    document.getElementById("hero-last-sync").textContent = d.generated_utc ? `${String(d.generated_utc).slice(11, 19)} UTC` : "--";
    const upPct = b.uptime_24h_pct != null ? Number(b.uptime_24h_pct) : 0;
    document.getElementById("hero-uptime").textContent = b.uptime_24h_pct != null ? `${upPct.toFixed(2)}%` : "--%";
    document.getElementById("hero-uptime-bar").style.width = `${Math.max(0, Math.min(100, upPct))}%`;
    document.getElementById("hero-since").textContent = fmtDurationHuman(b.time_since_last_incident_s);
    const majorGapCnt =
      d.incidents_summary?.last_24h?.severe_count ??
      (d.gap_events_recent || []).filter((g) => (g.gap_duration_ms || 0) >= 5000).length;
    document.getElementById("hero-gaps-hint").textContent = `${majorGapCnt} ${state.lang === "sv" ? "större avbrott" : "major gaps"}`;
    document.getElementById("hero-quality").textContent = `${col.quality_score_pct ?? 100}%`;
    document.getElementById("hero-excluded-hint").textContent = `${col.excluded_windows ?? 0} ${state.lang === "sv" ? "exkluderade" : "excluded"}`;
    document.getElementById("hero-power").textContent = `${col.resolved_markets ?? 0} / ${col.power_target_markets ?? 400}`;
    document.getElementById("hero-power-bar").style.width = `${Math.min(100, col.power_pct ?? 0)}%`;

    // 2. Live Market Workbench (supports dynamic 5m / 15m / 1h intervals)
    const live = d.live;
    const bin = live?.binance || {};
    const activeList = live?.active_markets || [];
    const mkt = pickActiveMarket(d);
    if (mkt && mkt.slug) state.selectedActiveSlug = mkt.slug;
    const activeSlug = mkt ? mkt.slug : (d.markets_list?.[0]?.slug || "--");
    document.getElementById("live-slug-pill").textContent = activeSlug;

    const tfSw = document.getElementById("active-tf-switcher");
    if (tfSw) {
      if (activeList.length > 1) {
        tfSw.classList.remove("hidden");
        const tfSig = activeList.map((am) => `${am.slug}:${am.slug === mkt?.slug}`).join("|");
        if (tfSig !== state.tfSignature) {
          state.tfSignature = tfSig;
          tfSw.innerHTML = activeList
            .map((am) => {
              const lbl = formatDurationLabel(inferMarketIntervalS(am));
              const isAct = am.slug === mkt?.slug;
              return `<button type="button" class="tf-btn${isAct ? " active" : ""}" aria-pressed="${isAct ? "true" : "false"}" data-mslug="${esc(am.slug)}">${esc(lbl)}</button>`;
            })
            .join("");
          tfSw.querySelectorAll(".tf-btn").forEach((btn) =>
            btn.addEventListener("click", () => {
              state.selectedActiveSlug = btn.dataset.mslug || null;
              state.tfSignature = "";
              if (state.data) renderDashboard(state.data);
            })
          );
        }
      } else {
        tfSw.classList.add("hidden");
        state.tfSignature = "";
      }
    }

    const activeIntervalS = inferMarketIntervalS(mkt, d.markets_list?.[0]);
    const tfChipLbl = formatDurationLabel(activeIntervalS);
    const minsNum = Math.max(1, Math.round(activeIntervalS / 60));
    const liveChipEl = document.getElementById("live-window-chip-lbl");
    if (liveChipEl) {
      liveChipEl.textContent = state.lang === "sv" ? `AKTIVT ${tfChipLbl}-FÖNSTER` : `ACTIVE ${tfChipLbl} WINDOW`;
    }
    const wbTitleEl = document.getElementById("workbench-title");
    if (wbTitleEl) {
      wbTitleEl.textContent = state.lang === "sv"
        ? `Bitcoin ${minsNum}-minutersmarknad`
        : `Bitcoin ${minsNum}-minute market`;
    }

    const strike = mkt?.price_to_beat ?? d.markets_list?.[0]?.price_to_beat;
    const btcMid = bin.mid_price;
    document.getElementById("now-strike").textContent =
      strike != null ? `$${Number(strike).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : "--";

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
    document.body.classList.remove("state-up", "state-down", "state-warn", "state-err", "state-neutral");
    if (btcMid != null && strike != null) {
      const diff = btcMid - strike;
      const pct = strike > 0 ? (diff / strike) * 100 : 0;
      basisEl.textContent = `${diff >= 0 ? "+" : ""}$${diff.toFixed(1)} (${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%)`;
      basisEl.className = `kv-val ${diff >= 0 ? "text-up" : "text-down"}`;
      verdPill.className = `verdict-tag mono ${diff >= 0 ? "stamp-ok" : "stamp-err"}`;
      verdPill.textContent = state.lang === "sv" ? (diff >= 0 ? "LEDER MOT UP" : "LUTAR MOT DOWN") : (diff >= 0 ? "LEADING UP" : "LEANING DOWN");
      document.body.classList.add(b.level === "error" ? "state-err" : b.level === "warn" ? "state-warn" : diff >= 0 ? "state-up" : "state-down");
    } else {
      basisEl.textContent = "--";
      verdPill.className = "verdict-tag mono muted";
      verdPill.textContent = state.lang === "sv" ? "VÄNTAR PÅ PRIS" : "WAITING";
      document.body.classList.add(b.level === "error" ? "state-err" : b.level === "warn" ? "state-warn" : "state-neutral");
    }

    const upOb = mkt?.outcomes?.Up;
    const dnOb = mkt?.outcomes?.Down;
    const upMid = upOb?.mid_price;
    const dnMid = dnOb?.mid_price;
    document.getElementById("now-up-pct").textContent = upMid != null ? `${(upMid * 100).toFixed(1)}%` : "--%";
    document.getElementById("now-down-pct").textContent = dnMid != null ? `${(dnMid * 100).toFixed(1)}%` : "--%";
    document.getElementById("now-up-ba").textContent =
      upOb?.best_bid != null && upOb?.best_ask != null ? `${(upOb.best_bid * 100).toFixed(1)}¢ / ${(upOb.best_ask * 100).toFixed(1)}¢` : "-- / --";
    document.getElementById("now-down-ba").textContent =
      dnOb?.best_bid != null && dnOb?.best_ask != null ? `${(dnOb.best_bid * 100).toFixed(1)}¢ / ${(dnOb.best_ask * 100).toFixed(1)}¢` : "-- / --";

    const upWidth = upMid != null ? Math.max(2, Math.min(98, upMid * 100)) : 50;
    document.getElementById("gauge-up").style.width = `${upWidth.toFixed(1)}%`;
    document.getElementById("gauge-down").style.width = `${(100 - upWidth).toFixed(1)}%`;
    document.getElementById("gauge-pin").style.left = `${upWidth.toFixed(1)}%`;
    document.getElementById("now-spread-pill").textContent =
      upOb?.spread != null ? `Spread: ${(upOb.spread * 100).toFixed(1)}¢` : "Spread: --";

    const overroundEl = document.getElementById("now-overround-pill");
    if (upOb?.best_ask != null && dnOb?.best_ask != null) {
      const sumAskCents = (upOb.best_ask + dnOb.best_ask) * 100;
      const sumLbl = state.lang === "sv" ? "Ask-summa" : "Sum asks";
      overroundEl.textContent = `${sumLbl}: ${sumAskCents.toFixed(1)}¢`;
    } else {
      overroundEl.textContent = state.lang === "sv" ? "Ask-summa: --" : "Sum asks: --";
    }
    document.getElementById("now-fee-pill").textContent = mkt?.fee_type ? `${tfChipLbl} fee curve` : "";

    tickCountdown();
    renderArenaChart(live, mkt);
    renderRecentWindows(d, activeSlug);

    // 3. 28-Day Mission Punch Card
    const prog = d.progress || {};
    document.getElementById("prog-days").textContent = `${prog.days_recorded ?? 0} / ${prog.target_days ?? 28}`;
    document.getElementById("holdout-marker").style.left = `${((prog.holdout_ratio ?? 0.75) * 100).toFixed(1)}%`;

    const calDays = prog.calendar || [];
    const calStrip = document.getElementById("calendar-strip");
    calStrip.innerHTML = calDays
      .map((day, idx) => {
        const st = ["complete", "partial", "gaps", "future"].includes(day.status) ? day.status : "future";
        const cls = `cal-day ${st}${day.is_holdout ? " holdout" : ""}`;
        const mktLbl = state.lang === "sv" ? "marknader" : "mkts";
        const gapLbl = state.lang === "sv" ? "luckor" : "gaps";
        const title = `${day.date_utc} · ${day.markets_count} ${mktLbl} · ${day.gap_count} ${gapLbl}`;
        return `<button type="button" class="${cls}" data-cidx="${idx}" title="${esc(title)}">${esc(String(day.day_number).padStart(2, "0"))}</button>`;
      })
      .join("");
    const readoutEl = document.getElementById("cal-hover-readout");
    const dayPrefix = state.lang === "sv" ? "DAG" : "DAY";
    const activeDay = (state.selectedDayIdx != null ? calDays[state.selectedDayIdx] : null) || [...calDays].reverse().find((x) => x.status !== "future") || calDays[0];
    if (readoutEl && activeDay) {
      const zone = activeDay.is_holdout ? (state.lang === "sv" ? "Holdout (orörd)" : "Holdout (quarantined)") : "Discovery (75%)";
      readoutEl.textContent = `${dayPrefix} ${String(activeDay.day_number).padStart(2, "0")} · ${activeDay.date_utc} · ${activeDay.markets_count} ${state.lang === "sv" ? "marknader" : "mkts"} · ${activeDay.gap_count} ${state.lang === "sv" ? "luckor" : "gaps"} · ${zone}`;
    }
    calStrip.querySelectorAll(".cal-day").forEach((el) => {
      const showDay = () => {
        const idx = Number(el.dataset.cidx);
        state.selectedDayIdx = idx;
        const day = calDays[idx];
        if (!day || !readoutEl) return;
        const zone = day.is_holdout ? (state.lang === "sv" ? "Holdout (orörd)" : "Holdout (quarantined)") : "Discovery (75%)";
        readoutEl.textContent = `${dayPrefix} ${String(day.day_number).padStart(2, "0")} · ${day.date_utc} · ${day.markets_count} ${state.lang === "sv" ? "marknader" : "mkts"} · ${day.gap_count} ${state.lang === "sv" ? "luckor" : "gaps"} · ${zone}`;
      };
      el.addEventListener("mouseenter", showDay);
      el.addEventListener("focus", showDay);
      el.addEventListener("click", showDay);
    });

    // 4. Feeds Rack
    const cards = d.feed_cards || [];
    document.getElementById("feeds-summary-pill").textContent = `${cards.length} ${state.lang === "sv" ? "källor" : "feeds"}`;
    renderFeedsRack(cards);

    // 5. Collected & Module J
    document.getElementById("quality-score-badge").textContent = `${state.lang === "sv" ? "Kvalitet" : "Quality"}: ${col.quality_score_pct ?? 100}%`;
    animateCounter(document.getElementById("cnt-markets"), col.total_markets ?? 0);
    animateCounter(document.getElementById("cnt-resolved"), col.resolved_markets ?? 0);
    const activeFeedsList = (live?.feeds && live.feeds.length) ? live.feeds : (d.feeds || []);
    const totalUpdates = activeFeedsList.reduce((a, f) => a + (f.total_messages || 0), 0);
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
        ? `Du har ${col.resolved_markets ?? 0} av ca ${col.power_target_markets ?? 400} oberoende fönster som behövs för säker analys.`
        : `You have ${col.resolved_markets ?? 0} of ~${col.power_target_markets ?? 400} independent windows needed.`;

    // Plain events drawer
    document.getElementById("plain-events-list").innerHTML = (d.plain_events || [])
      .map((ev) => {
        const ts = safeUtcTime(ev.ts_ms, "--:--:--");
        const msg = state.lang === "sv" ? ev.text_sv : ev.text_en;
        return `<div class="plain-ev"><strong>${esc(ts)}</strong> · ${esc(msg)}</div>`;
      })
      .join("") || `<p class="muted">${esc(t("empty_sub"))}</p>`;

    // Advanced tabs
    if (state.viewMode === "advanced") {
      const sideOb = mkt?.outcomes?.[state.simSide] || upOb;
      document.getElementById("ob-spread-badge").textContent =
        sideOb?.spread != null ? `Spread: ${(sideOb.spread * 100).toFixed(1)}¢` : "Spread: --";
      document.getElementById("poly-ob-title").textContent = `Polymarket (${state.simSide})`;
      document.getElementById("ladder-side-lbl").textContent = state.simSide.toUpperCase();
      document.getElementById("poly-ob-mid").textContent = sideOb?.mid_price != null ? `Mid: ${sideOb.mid_price.toFixed(3)}` : "Mid: --";
      document.getElementById("bin-ob-mid").textContent = btcMid != null ? `Mid: $${btcMid.toFixed(2)}` : "Mid: --";

      runOrderSimulator(mkt, d);
      renderOrderbookLadder(sideOb);
      renderTradeTape(live?.recent_trades || []);
      renderDepthChart("chart-ob-poly", sideOb, 3);
      renderDepthChart("chart-ob-bin", bin, 1);

      // Tab 3: Telemetry & Clock Trace
      document.getElementById("timing-region-pill").textContent = d.region || "--";
      const lats = d.latency_detail || [];
      const latSig = lats.map((l) => l.target).join("|");
      const latContainer = document.getElementById("latency-cards");
      if (latSig !== state.latencySignature) {
        state.latencySignature = latSig;
        latContainer.innerHTML = lats
          .map(
            (l) => `<div class="lat-row" data-ltgt="${esc(l.target)}">
              <div class="lat-head">
                <strong class="mono">${esc(l.target)}</strong>
                <div class="lat-stats mono">
                  <span class="stamp stamp-muted lat-p50"></span>
                  <span class="stamp stamp-muted lat-p95"></span>
                  <span class="stamp lat-badge"></span>
                </div>
              </div>
              <div class="spark-wrap"><canvas id="lat-${esc(l.target)}"></canvas></div>
            </div>`
          )
          .join("");
        pruneOrphanCharts();
      }
      const tc = themeColors();
      lats.forEach((l) => {
        const row = latContainer.querySelector(`.lat-row[data-ltgt="${safeCssEsc(l.target)}"]`);
        if (!row) return;
        row.querySelector(".lat-p50").textContent = `p50: ${l.p50_ms}ms`;
        row.querySelector(".lat-p95").textContent = `p95: ${l.p95_ms}ms`;
        const bCls = l.badge === "ok" ? "stamp-ok" : l.badge === "warn" ? "stamp-warn" : "stamp-err";
        const bEl = row.querySelector(".lat-badge");
        bEl.className = `stamp mono lat-badge ${bCls}`;
        bEl.textContent = state.lang === "sv" ? l.verdict_sv : l.verdict_en;
        renderSparkline(`lat-${l.target}`, l.sparkline, tc.accent, tc.accentFill);
      });

      const driftMs = d.clock_drift?.latest?.offset_ms;
      const cdBadge = document.getElementById("clock-drift-badge");
      cdBadge.textContent = driftMs != null ? `${Number(driftMs).toFixed(2)} ms` : "-- ms";
      if (driftMs != null) {
        const absD = Math.abs(Number(driftMs));
        cdBadge.className = `stamp mono ${absD >= 100 ? "stamp-err" : absD >= 50 ? "stamp-warn" : "stamp-ok"}`;
        const clamped = Math.max(-100, Math.min(100, Number(driftMs)));
        const angle = (clamped / 100) * 80;
        const rad = ((angle - 90) * Math.PI) / 180;
        document.getElementById("dial-needle").setAttribute("x2", (110 + 76 * Math.cos(rad)).toFixed(1));
        document.getElementById("dial-needle").setAttribute("y2", (108 + 76 * Math.sin(rad)).toFixed(1));
      }
      const cdStats = d.clock_drift?.stats || {};
      document.getElementById("clock-stats-row").innerHTML =
        `<div class="clock-kv"><span>${state.lang === "sv" ? "KÄLLA" : "SOURCE"}</span><strong>${esc(d.clock_drift?.latest?.source || "--")}</strong></div>` +
        `<div class="clock-kv"><span>MAX |DRIFT|</span><strong>${cdStats.max_abs_ms != null ? `${Number(cdStats.max_abs_ms).toFixed(1)} ms` : "--"}</strong></div>` +
        `<div class="clock-kv"><span>${state.lang === "sv" ? "MÄTNINGAR" : "PROBES"}</span><strong>${esc(cdStats.n ?? 0)}</strong></div>`;
      renderClockHistoryChart(d.clock_drift?.history || []);
      renderIncidentTimeline(d);

      const g = d.data_growth || {};
      const eta = g.projected_days_left != null ? `${g.projected_days_left} d` : "--";
      document.getElementById("disk-eta-pill").textContent = state.lang === "sv" ? `Disk full om ~${eta}` : `Disk full in ~${eta}`;
      document.getElementById("growth-rate-sub").textContent =
        state.lang === "sv"
          ? `Tillväxt: ${g.growth_mb_per_day ?? 0} MB/dag · Totalt ${d.disk?.raw_data_mb ?? 0} MB`
          : `Growth: ${g.growth_mb_per_day ?? 0} MB/day · Total ${d.disk?.raw_data_mb ?? 0} MB`;
      document.getElementById("growth-disk-pct").textContent = `${d.disk?.used_percent ?? 0}%`;
      document.getElementById("growth-disk-fill").style.width = `${Math.min(100, d.disk?.used_percent ?? 0)}%`;
      const fileUnit = state.lang === "sv" ? "filer" : "files";
      document.getElementById("source-files-list").innerHTML = (g.by_source || [])
        .map((s) => `<div class="source-row"><span>${esc(s.source)}</span><span>${esc(s.files)} ${esc(fileUnit)} · ${esc(s.size_mb)} MB</span></div>`)
        .join("");

      const gSeries = g.series || [];
      if (gSeries.length) {
        upsertChart("chart-growth", () => ({
          type: "line",
          data: {
            labels: gSeries.map((x) => x.label),
            datasets: [{ label: "MB", data: gSeries.map((x) => x.total_mb), borderColor: tc.accent, backgroundColor: tc.accentFill, fill: true, tension: 0.2, pointRadius: 2 }],
          },
          options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
              x: { ticks: { maxTicksLimit: 6, color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" } }, grid: { display: false } },
              y: { ticks: { color: tc.tick, font: { size: 10, family: "Cascadia Mono, Consolas, monospace" } }, grid: { color: tc.grid } },
            },
          },
        }));
      }

      // Tab 4: Research
      const res = d.research || {};
      document.getElementById("res-trials-pill").textContent = `${res.global_trials ?? 0} ${state.lang === "sv" ? "försök" : "trials"}`;
      const powerPill = document.getElementById("res-power-pill");
      const isUp = res.is_underpowered !== false;
      const bestN = res.best?.n_trades ?? 0;
      const reqN = res.n_req_2pp ?? 4900;
      const moreN = res.n_more_needed ?? Math.max(0, reqN - bestN);
      if (powerPill) {
        powerPill.className = `stamp ${isUp ? "stamp-warn" : "stamp-ok"}`;
        powerPill.textContent = isUp
          ? (state.lang === "sv" ? `PILOT · UNDERDIMENSIONERAD (${bestN}/${reqN})` : `PILOT · UNDERPOWERED (${bestN}/${reqN})`)
          : `POWERED (${bestN}/${reqN})`;
      }
      const pilotBanner = document.getElementById("res-pilot-banner");
      const pilotBadge = document.getElementById("res-pilot-badge");
      const pilotCopy = document.getElementById("res-pilot-copy");
      if (pilotBanner && pilotBadge && pilotCopy) {
        pilotBanner.classList.toggle("is-powered", !isUp);
        pilotBadge.className = `stamp mono ${isUp ? "stamp-warn" : "stamp-ok"}`;
        pilotBadge.textContent = isUp ? "PILOT - UNDERPOWERED" : "POWERED";
        pilotCopy.textContent = isUp
          ? (state.lang === "sv"
              ? `Otillräckligt stickprov (${bestN}/${reqN} affärer). Ytterligare ~${moreN} oberoende marknader krävs för 2pp statistisk styrka — pilotresultat får inte styra handel.`
              : `Insufficient sample (${bestN}/${reqN} trades). ~${moreN} more independent markets needed for 2pp power — pilot results are non-actionable.`)
          : (state.lang === "sv"
              ? `Uppfyller statistiskt effektkrav (${bestN}/${reqN}). Klar för strikt engångstest på holdout.`
              : `Meets sample power requirement (${bestN}/${reqN}). Eligible for single untouched holdout evaluation.`);
      }

      const sp = res.shadow_paper || {};
      const spPill = document.getElementById("shadow-status-pill");
      const spTxt = document.getElementById("shadow-detail-text");
      if (spPill && spTxt) {
        if (sp.present) {
          spPill.className = "stamp stamp-ok";
          spPill.textContent = String(sp.status || "detected").toUpperCase();
          const pnlStr = sp.realized_pnl_usd != null ? ` · PnL $${Number(sp.realized_pnl_usd).toFixed(2)}` : "";
          const tsStr = sp.latest_ts ? ` · ${String(sp.latest_ts).slice(0, 19).replace("T", " ")}` : "";
          spTxt.textContent = state.lang === "sv"
            ? `Läser shadow_paper.sqlite (${sp.total_records ?? 0} poster, ${sp.trades_count ?? 0} dry-run affärer${pnlStr}${tsStr}).`
            : `Reading shadow_paper.sqlite (${sp.total_records ?? 0} records, ${sp.trades_count ?? 0} dry-run trades${pnlStr}${tsStr}).`;
        } else {
          spPill.className = "stamp stamp-muted";
          spPill.textContent = state.lang === "sv" ? "EJ AKTIV" : "NOT PRESENT";
          spTxt.textContent = state.lang === "sv"
            ? "Ingen research_out/shadow_paper.sqlite upptäckt ännu (valfri dry-run)."
            : "No research_out/shadow_paper.sqlite detected yet (optional dry-run).";
        }
      }

      animateCounter(document.getElementById("res-exp-cnt"), res.experiments_count ?? 0);
      animateCounter(document.getElementById("res-trial-cnt"), res.global_trials ?? 0);
      const best = res.best;
      if (best && best.net_roi != null) {
        const pilotTag = isUp ? " [PILOT]" : "";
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
              const nTr = Number(r.n_trades ?? 0);
              const roiTxt = r.net_roi != null ? `${(Number(r.net_roi) * 100).toFixed(2)}%` : "--";
              const ciTxt = r.ci_low != null && r.ci_high != null ? `[${(Number(r.ci_low) * 100).toFixed(1)}%, ${(Number(r.ci_high) * 100).toFixed(1)}%]` : "--";
              const brTxt = r.brier_model != null && r.brier_market != null ? `${Number(r.brier_model).toFixed(4)} / ${Number(r.brier_market).toFixed(4)}` : "--";
              const dtTxt = r.created_utc ? String(r.created_utc).slice(0, 16).replace("T", " ") : "--";
              return `<tr><td><strong>${esc(r.hypothesis_id)}</strong></td><td>${esc(nTr)}</td><td>${esc(roiTxt)}</td><td>${esc(ciTxt)}</td><td>${esc(brTxt)}</td><td class="muted">${esc(dtTxt)}</td></tr>`;
            })
            .join("")
        : `<tr><td colspan="6" class="muted" style="text-align:center;padding:18px">${esc(state.lang === "sv" ? "Inga offline-experiment har körts i denna miljö ännu." : "No offline experiments have run in this environment yet.")}</td></tr>`;
    }
  }

  function tickClockAndCountdown() {
    const iso = new Date().toISOString();
    document.getElementById("utc-clock").textContent = `${iso.slice(11, 21)} UTC`;
    tickCountdown();
  }

  function tickCountdown() {
    const mkt = pickActiveMarket(state.data);
    const fallbackMkt = state.data?.markets_list?.[0] || null;
    let endTs = mkt?.end_ts;
    const intervalS = inferMarketIntervalS(mkt, fallbackMkt);
    if (!endTs && fallbackMkt?.end_date) {
      const parsed = Date.parse(fallbackMkt.end_date);
      if (!Number.isNaN(parsed)) endTs = parsed / 1000;
    }
    const cdText = document.getElementById("cd-text");
    const cdRing = document.getElementById("cd-ring-fill");
    const phaseFill = document.getElementById("phase-fill");
    const phaseNeedle = document.getElementById("phase-needle");
    const phasePctLbl = document.getElementById("phase-pct-lbl");
    const twapFlag = document.getElementById("twap-zone-flag");
    const twapBand = document.getElementById("phase-twap-band");
    const twapRange = document.getElementById("phase-twap-range");

    const dur = Math.max(1, intervalS);
    if (twapBand) {
      const twapPct = Math.min(100, (60 / dur) * 100);
      twapBand.style.width = `${twapPct.toFixed(2)}%`;
    }
    if (twapRange) {
      twapRange.textContent = `${formatWindowMmSs(Math.max(0, dur - 60))}–${formatWindowMmSs(dur)}`;
    }

    if (!endTs) {
      cdText.textContent = "--:--";
      cdRing.style.strokeDashoffset = "282.74";
      cdRing.classList.remove("in-twap");
      if (twapFlag) twapFlag.classList.add("hidden");
      if (phaseFill) phaseFill.style.width = "0%";
      if (phaseNeedle) phaseNeedle.style.left = "0%";
      if (phasePctLbl) phasePctLbl.textContent = "--%";
      return;
    }
    const rem = Math.max(0, endTs - Date.now() / 1000);
    const ratio = Math.max(0, Math.min(1, rem / dur));
    const elapsedPct = Math.max(0, Math.min(100, ((dur - rem) / dur) * 100));
    const mm = String(Math.floor(rem / 60)).padStart(2, "0");
    const ss = String(Math.floor(rem % 60)).padStart(2, "0");

    cdText.textContent = `${mm}:${ss}`;
    cdRing.style.strokeDashoffset = (282.74 * (1 - ratio)).toFixed(2);
    const inTwap = rem > 0 && rem <= 60;
    cdRing.classList.toggle("in-twap", inTwap);
    if (twapFlag) twapFlag.classList.toggle("hidden", !inTwap);
    if (phaseFill) phaseFill.style.width = `${elapsedPct.toFixed(2)}%`;
    if (phaseNeedle) phaseNeedle.style.left = `${elapsedPct.toFixed(2)}%`;
    if (phasePctLbl) phasePctLbl.textContent = `${elapsedPct.toFixed(0)}%`;
  }

  function flashLiveLed() {
    const dot = document.getElementById("conn-dot");
    if (!dot || state.animPaused || prefersReducedMotion) return;
    dot.classList.add("ping-flash");
    setTimeout(() => dot.classList.remove("ping-flash"), 220);
  }

  function closeStream() {
    if (state.sseTimer) {
      clearTimeout(state.sseTimer);
      state.sseTimer = null;
    }
    if (state.sse) {
      try {
        state.sse.close();
      } catch (_) {}
      state.sse = null;
    }
  }

  function connectStream() {
    closeStream();
    const es = new EventSource("/api/stream");
    state.sse = es;
    es.onopen = () => {
      state.sseRetries = 0;
      document.getElementById("reconnect-pill").classList.add("hidden");
      document.getElementById("conn-dot").classList.remove("off");
    };
    es.onmessage = (evt) => {
      state.sseRetries = 0;
      document.getElementById("reconnect-pill").classList.add("hidden");
      document.getElementById("conn-dot").classList.remove("off");
      flashLiveLed();
      try {
        renderDashboard(JSON.parse(evt.data));
      } catch (_) {}
    };
    es.onerror = () => {
      try {
        es.close();
      } catch (_) {}
      if (state.sse === es) state.sse = null;
      document.getElementById("reconnect-pill").classList.remove("hidden");
      document.getElementById("conn-dot").classList.add("off");

      // Check auth status in case session expired; otherwise schedule jittered exponential backoff
      fetch("/api/status")
        .then((r) => {
          if (r.status === 401) {
            document.getElementById("auth-modal").classList.remove("hidden");
            document.getElementById("auth-token-input")?.focus();
            return true;
          }
          return false;
        })
        .catch(() => false)
        .then((needsAuth) => {
          if (needsAuth || state.sseTimer) return;
          const exp = Math.min(30000, 1000 * Math.pow(2, state.sseRetries));
          const jitter = exp * (0.75 + Math.random() * 0.25);
          state.sseRetries = Math.min(state.sseRetries + 1, 6);
          state.sseTimer = setTimeout(() => {
            state.sseTimer = null;
            connectStream();
          }, Math.round(jitter));
        });
    };
  }

  function startSession() {
    fetch("/api/status")
      .then((r) => {
        if (r.status === 401) {
          document.getElementById("auth-modal").classList.remove("hidden");
          document.getElementById("auth-token-input")?.focus();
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

  // Event bindings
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

  document.querySelectorAll(".tab-item").forEach((b) =>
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

  document.querySelectorAll("[data-sim-side]").forEach((b) =>
    b.addEventListener("click", () => {
      state.simSide = b.dataset.simSide;
      document.querySelectorAll("[data-sim-side]").forEach((x) => {
        const active = x === b;
        x.classList.toggle("active", active);
        x.setAttribute("aria-pressed", active ? "true" : "false");
      });
      if (state.data) renderDashboard(state.data);
    })
  );

  document.getElementById("sim-size-range").addEventListener("input", (e) => {
    state.simSizeUsd = Number(e.target.value);
    document.querySelectorAll("#sim-presets .chip-btn").forEach((x) => x.classList.toggle("active", Number(x.dataset.usd) === state.simSizeUsd));
    runOrderSimulator(pickActiveMarket(state.data), state.data);
  });

  document.querySelectorAll("#sim-presets .chip-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.simSizeUsd = Number(b.dataset.usd);
      document.getElementById("sim-size-range").value = String(state.simSizeUsd);
      document.querySelectorAll("#sim-presets .chip-btn").forEach((x) => x.classList.toggle("active", x === b));
      runOrderSimulator(pickActiveMarket(state.data), state.data);
    })
  );

  document.querySelectorAll("#inc-window-seg .rocker-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.incWindow = b.dataset.win;
      document.querySelectorAll("#inc-window-seg .rocker-btn").forEach((x) => {
        const active = x === b;
        x.classList.toggle("active", active);
        x.setAttribute("aria-pressed", active ? "true" : "false");
      });
      refreshIncidentWindow(state.incWindow);
      if (state.data) renderIncidentTimeline(state.data);
    })
  );

  function setDrawerOpen(drawerId, triggerId, closeBtnId, open) {
    const drawer = document.getElementById(drawerId);
    const trigger = document.getElementById(triggerId);
    if (!drawer) return;
    if (open) {
      state.lastFocusedEl = document.activeElement;
      drawer.classList.remove("hidden");
      drawer.setAttribute("aria-hidden", "false");
      if (trigger) trigger.setAttribute("aria-expanded", "true");
      document.getElementById(closeBtnId)?.focus();
    } else {
      drawer.classList.add("hidden");
      drawer.setAttribute("aria-hidden", "true");
      if (trigger) trigger.setAttribute("aria-expanded", "false");
      if (state.lastFocusedEl && typeof state.lastFocusedEl.focus === "function") {
        state.lastFocusedEl.focus();
        state.lastFocusedEl = null;
      }
    }
  }

  document.getElementById("btn-help").addEventListener("click", () => {
    setDrawerOpen("events-drawer", "btn-happening", "close-events", false);
    setDrawerOpen("help-drawer", "btn-help", "close-help", true);
  });
  document.getElementById("close-help").addEventListener("click", () => {
    setDrawerOpen("help-drawer", "btn-help", "close-help", false);
  });
  document.getElementById("btn-happening").addEventListener("click", () => {
    setDrawerOpen("help-drawer", "btn-help", "close-help", false);
    setDrawerOpen("events-drawer", "btn-happening", "close-events", true);
  });
  document.getElementById("close-events").addEventListener("click", () => {
    setDrawerOpen("events-drawer", "btn-happening", "close-events", false);
  });

  document.getElementById("btn-export").addEventListener("click", () => {
    const d = state.data || {};
    const b = d.banner || {};
    const col = d.collected || {};
    const headline = state.lang === "sv" ? (b.headline_sv || "") : (b.headline_en || "");
    const reason = state.lang === "sv" ? (b.reason_sv || "") : (b.reason_en || "");
    const snapHtml = `<!doctype html><html lang="${esc(state.lang)}"><head><meta charset="utf-8"><title>PLOPP // Observatory Snapshot</title><style>body{font-family:Consolas,monospace;background:#ece7dc;color:#15171c;padding:28px;max-width:960px;margin:auto;line-height:1.5}h1{font-size:18px;letter-spacing:.08em;border-bottom:2px solid #15171c;padding-bottom:8px}.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:16px 0}.cell{background:#f7f4ec;border:1px solid #cfc8b8;padding:12px}.cell strong{display:block;font-size:20px;margin-top:4px}pre{background:#111317;color:#f2f1ec;padding:14px;overflow:auto;font-size:11px}</style></head><body><h1>PLOPP // CHRONO-DESK SNAPSHOT</h1><p>${esc(d.generated_utc || "")} · Region: ${esc(d.region || "")} · Mode: ${esc(d.mode || "")}</p><p><strong>${esc(headline)}</strong> — ${esc(reason)}</p><div class="grid"><div class="cell">${esc(t("uptime_24h"))}<strong>${esc(b.uptime_24h_pct ?? "--")}%</strong></div><div class="cell">${esc(t("quality_lbl"))}<strong>${esc(col.quality_score_pct ?? "--")}%</strong></div><div class="cell">${esc(t("cnt_resolved"))}<strong>${esc(col.resolved_markets ?? 0)}</strong></div></div><details><summary>Raw Observatory Payload (JSON)</summary><pre>${esc(JSON.stringify(d, null, 2))}</pre></details></body></html>`;
    const blob = new Blob([snapHtml], { type: "text/html;charset=utf-8" });
    const objUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.style.display = "none";
    a.href = objUrl;
    a.download = `plopp-snapshot-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.html`;
    try {
      document.body.appendChild(a);
      a.click();
    } finally {
      if (a.parentNode) a.parentNode.removeChild(a);
      setTimeout(() => URL.revokeObjectURL(objUrl), 1000);
    }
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
      pop.style.left = `${Math.min(window.innerWidth - 312, Math.max(12, r.left))}px`;
      pop.style.top = `${Math.min(window.innerHeight - 135, r.bottom + 8)}px`;
      pop.classList.remove("hidden");
    } else if (!e.target.closest("#term-popover")) {
      pop.classList.add("hidden");
    }
  });

  // Keyboard shortcuts
  document.addEventListener("keydown", (e) => {
    if (e.target && ["INPUT", "TEXTAREA", "SELECT"].includes(e.target.tagName)) return;
    if (e.key === "Escape") {
      setDrawerOpen("help-drawer", "btn-help", "close-help", false);
      setDrawerOpen("events-drawer", "btn-happening", "close-events", false);
      pop.classList.add("hidden");
      return;
    }
    if (e.key === "?" || (e.key === "/" && e.shiftKey)) {
      const isClosed = document.getElementById("help-drawer").classList.contains("hidden");
      if (isClosed) {
        setDrawerOpen("events-drawer", "btn-happening", "close-events", false);
      }
      setDrawerOpen("help-drawer", "btn-help", "close-help", isClosed);
      return;
    }
    const tabMap = { "1": "overview", "2": "arena", "3": "telemetry", "4": "research" };
    if (tabMap[e.key]) {
      state.activeTab = tabMap[e.key];
      if (e.key !== "1") state.viewMode = "advanced";
      localStorage.setItem("plopp_view", state.viewMode);
      localStorage.setItem("plopp_tab", state.activeTab);
      applyModes();
      if (state.data) renderDashboard(state.data);
      return;
    }
    if (e.key === "v" || e.key === "V") {
      state.viewMode = state.viewMode === "simple" ? "advanced" : "simple";
      localStorage.setItem("plopp_view", state.viewMode);
      applyModes();
      if (state.data) renderDashboard(state.data);
    } else if (e.key === "t" || e.key === "T") {
      state.theme = state.theme === "dark" ? "light" : "dark";
      localStorage.setItem("plopp_theme", state.theme);
      applyModes();
      if (state.data) renderDashboard(state.data);
    } else if (e.key === "l" || e.key === "L") {
      state.lang = state.lang === "sv" ? "en" : "sv";
      localStorage.setItem("plopp_lang", state.lang);
      applyStaticTranslations();
      applyModes();
      if (state.data) renderDashboard(state.data);
    } else if (e.key === "p" || e.key === "P") {
      state.animPaused = !state.animPaused;
      localStorage.setItem("plopp_anim", state.animPaused ? "paused" : "on");
      applyModes();
    }
  });

  window.addEventListener("beforeunload", closeStream);

  initChronoTicks();
  applyStaticTranslations();
  applyModes();
  tickClockAndCountdown();
  setInterval(tickClockAndCountdown, 200);
  startSession();
})();
