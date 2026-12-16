(() => {
  "use strict";

  const I18N = {
    sv: {
      readonly_badge: "LÄSLÄGE",
      reconnecting: "Återansluter...",
      simple: "Enkel",
      advanced: "Avancerat",
      show_happening: "Visa vad som händer just nu",
      export_btn: "Exportera",
      empty_title: "Inga data än, recordern startar...",
      empty_sub: "Väntar på att de första marknadsflödena ska sparas.",
      system_status: "SYSTEMSTATUS",
      uptime_24h: "Upptid senaste 24h",
      since_incident: "Tid sedan senaste problem",
      days_unit: "dagar",
      recording_goal: "Inspelningsmål (minst 21 dagar, mål 28)",
      leg_complete: "Komplett",
      leg_partial: "Pågående/delvis",
      leg_gaps: "Luckor",
      holdout_flag: "75% gräns · Efter denna punkt rörs datan inte för analys",
      just_now_title: "Just nu · Bitcoin 15-minutersmarknad",
      up_down_explain: '"Up" betyder att BTC-priset slutar högre (eller lika) om 15 min än när fönstret började.',
      time_left: "kvar",
      price_to_beat: "Pris att slå",
      current_btc: "Aktuellt BTC-pris",
      diff_lbl: "Skillnad just nu",
      ob_title: "Live orderbok",
      ob_tip: "Så här mycket kan du köpa/sälja till vilket pris",
      poly_ob_lbl: "Polymarket (Up-kontrakt)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      feeds_title: "Datakällor & hälsa",
      feeds_sub: "Hovra eller tryck på en term för förklaring.",
      timing_title: "Hastighet & tidssynk",
      timing_why: "Mäter hur snabbt vår server når börserna — avgör om prisändringar hinner utnyttjas innan andra reagerar.",
      clock_dial_title: "Klockavvikelse (NTP)",
      safe_zone: "Säker zon (±50ms)",
      incidents_title: "Luckor & avbrott",
      incidents_sub: "Klicka på en markering i tidslinjen för att se vad som hände.",
      inc_total: "Totalt avbrott",
      inc_repaired: "Auto-reparerade",
      inc_downtime: "Total avbrottstid",
      now_lbl: "Nu",
      growth_title: "Datatillväxt & diskutrymme",
      disk_used_lbl: "Använd disk",
      collected_title: "Insamlat hittills",
      collected_sub: "Sammanställning av inspelade 15-minutersmarknader och datakvalitet enligt Amendment 1.",
      cnt_markets: "15m marknader",
      cnt_resolved: "Avgjorda utfall",
      cnt_book_updates: "Orderboksuppdateringar",
      cnt_trades: "Registrerade avslut",
      outcomes_tally: "Utfall hittills (Up vs Down)",
      power_title: "Statistisk styrka (Module J)",
      honest_disclaimer: "Tidiga siffror och enstaka utfall är INTE bevis på en edge. Slutsatser dras först efter avslutad inspelning och ett enda test på den orörda holdout-datan.",
      research_title: "Forskning (Offline-simulering)",
      research_sub: "Registrerade hypoteser, globalt antal försök och ärligaste resultat med 95% konfidensintervall.",
      res_experiments: "Körda experiment",
      res_trials: "Globalt antal försök",
      res_best_roi: "Bästa ärliga ROI",
      res_best_ci: "95% CI (klustrat)",
      backtest_warning: "Backtest-resultat är övre gränser, inte prognoser. Inget resultat får styra riktig handel utan godkänt framåtblickande holdout-test.",
      help_title: "Så fungerar det här & Ordlista",
      guide_title: "Studien i 5 enkla steg",
      step1_t: "1. Spela in (28 dagar)",
      step1_d: "Systemet sparar alla priser och orderrörelser publikt utan att handla.",
      step2_t: "2. Verifiera datakvalitet",
      step2_d: "Fönster med luckor > 5 s eller klockfel > 100 ms sorteras bort mekaniskt.",
      step3_t: "3. Analysera första 75%",
      step3_d: "Modeller och kostnader testas endast på de första tre veckorna.",
      step4_t: "4. Testa EN gång på sista 25%",
      step4_d: "Den orörda holdout-datan avgör om en verklig netto-edge finns.",
      step5_t: "5. Beslut: GO / PIVOT / STOP / EXTEND",
      step5_d: "Om ingen edge finns avslutas projektet — vilket sparar kapital.",
      glossary_title: "Ordlista (enkla förklaringar)",
      happening_title: "Vad som händer just nu",
      ago_prefix: "för",
      ago_suffix: "sedan",
      never_seen: "aldrig mottagen",
      none_yet: "Inga avbrott",
    },
    en: {
      readonly_badge: "READ-ONLY",
      reconnecting: "Reconnecting...",
      simple: "Simple",
      advanced: "Advanced",
      show_happening: "Show what is happening right now",
      export_btn: "Export",
      empty_title: "No data yet, recorder starting...",
      empty_sub: "Waiting for the first market feeds to persist data.",
      system_status: "SYSTEM STATUS",
      uptime_24h: "24h Uptime",
      since_incident: "Time since last issue",
      days_unit: "days",
      recording_goal: "Recording goal (min 21 days, target 28)",
      leg_complete: "Complete",
      leg_partial: "Partial / active",
      leg_gaps: "Gaps",
      holdout_flag: "75% cutoff · After this point data is untouched until final test",
      just_now_title: "Right now · Bitcoin 15-minute market",
      up_down_explain: '"Up" means BTC finishes higher (or equal) after 15 minutes than when the window started.',
      time_left: "left",
      price_to_beat: "Price to beat",
      current_btc: "Current BTC price",
      diff_lbl: "Live difference",
      ob_title: "Live order book",
      ob_tip: "How much you can buy or sell at each price level",
      poly_ob_lbl: "Polymarket (Up contract)",
      bin_ob_lbl: "Binance Spot (BTCUSDT)",
      feeds_title: "Data feeds & health",
      feeds_sub: "Hover or tap any technical term for a plain explanation.",
      timing_title: "Speed & clock sync",
      timing_why: "Measures how fast our server reaches exchanges — determines whether price moves can be acted on in time.",
      clock_dial_title: "Clock drift (NTP)",
      safe_zone: "Safe zone (±50ms)",
      incidents_title: "Gaps & incidents",
      incidents_sub: "Click any marker on the timeline to inspect what happened.",
      inc_total: "Total incidents",
      inc_repaired: "Auto-repaired",
      inc_downtime: "Total downtime",
      now_lbl: "Now",
      growth_title: "Data growth & disk space",
      disk_used_lbl: "Disk used",
      collected_title: "Collected so far",
      collected_sub: "Summary of recorded 15-minute markets and Amendment 1 data quality.",
      cnt_markets: "15m markets",
      cnt_resolved: "Resolved outcomes",
      cnt_book_updates: "Book updates",
      cnt_trades: "Recorded trades",
      outcomes_tally: "Outcomes so far (Up vs Down)",
      power_title: "Statistical power (Module J)",
      honest_disclaimer: "Early numbers are NOT proof of an edge. Conclusions are drawn only after recording ends and a single test on the untouched holdout.",
      research_title: "Research (Offline Simulation)",
      research_sub: "Registered hypotheses, global trial counter, and best honest result with 95% confidence interval.",
      res_experiments: "Experiments run",
      res_trials: "Global trial counter",
      res_best_roi: "Best honest ROI",
      res_best_ci: "95% CI (clustered)",
      backtest_warning: "Backtest results are upper bounds, not forecasts. No result qualifies for live trading without passing the untouched forward holdout.",
      help_title: "How this works & Glossary",
      guide_title: "The study in 5 simple steps",
      step1_t: "1. Record (28 days)",
      step1_d: "The system records public prices and order books without placing any trades.",
      step2_t: "2. Verify quality",
      step2_d: "Windows with gaps > 5 s or clock drift > 100 ms are mechanically excluded.",
      step3_t: "3. Analyze first 75%",
      step3_d: "Models and costs are tuned strictly on the first three weeks.",
      step4_t: "4. Test ONCE on final 25%",
      step4_d: "The untouched holdout decides whether a real net-of-fee edge exists.",
      step5_t: "5. Decide: GO / PIVOT / STOP / EXTEND",
      step5_d: "If no edge exists, stopping preserves capital and counts as a valid result.",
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
      sv: ["Orderbok", "En lista över alla aktiva köp- (bids) och säljbud (asks) just nu, sorterade efter pris."],
      en: ["Order book", "The live list of all resting buy (bids) and sell (asks) offers sorted by price."],
    },
    spread: {
      sv: ["Spread", "Skillnaden mellan högsta köppris och lägsta säljpris. En kostnad man alltid betalar vid direktköp."],
      en: ["Spread", "The gap between best bid and best ask — an immediate cost when crossing the book."],
    },
    rtt: {
      sv: ["Latens (RTT)", "Round-Trip Time: hur många millisekunder det tar att skicka en fråga till börsen och få svar."],
      en: ["Latency (RTT)", "Round-Trip Time: milliseconds needed for a request to reach an exchange and return."],
    },
    sequence_gap: {
      sv: ["Sequence gap (lucka)", "När ett eller flera meddelanden saknas i sekvensen. Systemet markerar luckan och hämtar en ny full ögonblicksbild."],
      en: ["Sequence gap", "Missing message sequence numbers. Plopp logs an explicit gap marker and re-syncs from REST."],
    },
    oracle: {
      sv: ["Oracle (Chainlink)", "Den oberoende priskälla (60 s TWAP) som avgör om marknaden stänger Up eller Down."],
      en: ["Oracle (Chainlink)", "The authoritative reference price feed (60s TWAP) that settles Up vs Down."],
    },
    brier: {
      sv: ["Brier score", "Ett mått på hur träffsäkra sannolikhetsprognoser är. Lägre siffra betyder bättre gissningar."],
      en: ["Brier score", "Measures probability forecast accuracy against outcomes; lower is better."],
    },
    holdout: {
      sv: ["Holdout (25%)", "De sista 25% av inspelningen som hålls helt orörda tills allt annat är färdigt, för att undvika överanpassning."],
      en: ["Holdout (25%)", "The final 25% of recorded data kept strictly untouched until the single final evaluation."],
    },
    power: {
      sv: ["Statistisk styrka", "Hur många oberoende marknader som krävs för att skilja en verklig fördel från ren tur."],
      en: ["Statistical power", "How many independent markets are needed to separate a real edge from random noise."],
    },
  };

  const qs = new URLSearchParams(window.location.search);
  const state = {
    lang: localStorage.getItem("plopp_lang") || "sv",
    viewMode: qs.get("view") || localStorage.getItem("plopp_view") || "simple",
    theme: localStorage.getItem("plopp_theme") || "dark",
    animPaused: localStorage.getItem("plopp_anim") === "paused",
    incWindow: "24h",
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
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    return `${h}h ${m}m`;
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
    document.querySelectorAll(".adv-only").forEach((s) => s.classList.toggle("hidden", state.viewMode !== "advanced"));
    document.querySelectorAll("[data-lang]").forEach((b) => b.classList.toggle("active", b.dataset.lang === state.lang));
  }

  function upsertChart(canvasId, cfgBuilder) {
    if (typeof window.Chart === "undefined") return;
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    const built = cfgBuilder();
    if (state.charts[canvasId]) {
      const ch = state.charts[canvasId];
      ch.data = built.data;
      ch.options.animation = state.animPaused ? false : { duration: 280 };
      ch.update("none");
    } else {
      built.options = built.options || {};
      built.options.animation = state.animPaused ? false : { duration: 300 };
      state.charts[canvasId] = new window.Chart(canvas.getContext("2d"), built);
    }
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
          x: { ticks: { maxTicksLimit: 6, color: "#9aa9c1", font: { size: 10 } }, grid: { display: false } },
          y: { ticks: { maxTicksLimit: 4, color: "#9aa9c1", font: { size: 10 } }, grid: { color: "rgba(255,255,255,0.06)" } },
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
            tension: 0.3,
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

  function renderDashboard(d) {
    state.data = d;
    document.getElementById("skeleton-state").classList.add("hidden");

    const hasAnyData = (d.markets?.total || 0) > 0 || (d.live?.feeds || d.feeds || []).length > 0;
    document.getElementById("empty-state").classList.toggle("hidden", hasAnyData);
    document.getElementById("app-content").classList.toggle("hidden", !hasAnyData);
    if (!hasAnyData) return;

    // 1. Hero Banner
    const b = d.banner || {};
    const hero = document.getElementById("hero-banner");
    hero.className = `card hero-banner level-${b.level || "ok"}`;
    document.getElementById("hero-icon").innerHTML = b.level === "error" ? "&#10007;" : b.level === "warn" ? "&#9888;" : "&#10003;";
    document.getElementById("hero-headline").textContent = state.lang === "sv" ? b.headline_sv : b.headline_en;
    document.getElementById("hero-reason").textContent = state.lang === "sv" ? b.reason_sv : b.reason_en;
    document.getElementById("hero-uptime").textContent = b.uptime_24h_pct != null ? `${Number(b.uptime_24h_pct).toFixed(2)}%` : "--%";
    document.getElementById("hero-since").textContent = fmtDurationHuman(b.time_since_last_incident_s);

    // 2. Progress Ring + Calendar
    const prog = d.progress || {};
    const pPct = Math.min(100, prog.progress_pct || 0);
    document.getElementById("prog-ring-fill").style.strokeDashoffset = (314.16 * (1 - pPct / 100)).toFixed(2);
    document.getElementById("prog-days").textContent = `${prog.days_recorded ?? 0} / ${prog.target_days ?? 28}`;
    document.getElementById("holdout-marker").style.left = `${((prog.holdout_ratio ?? 0.75) * 100).toFixed(1)}%`;

    document.getElementById("calendar-strip").innerHTML = (prog.calendar || [])
      .map((day) => {
        const cls = `cal-day ${day.status}${day.is_holdout ? " holdout" : ""}`;
        const title = `${day.date_utc} · ${day.markets_count} mkts · ${day.gap_count} gaps`;
        return `<div class="${cls}" title="${esc(title)}">${day.day_number}</div>`;
      })
      .join("");

    // 3. Live Market Card
    const live = d.live;
    const bin = live?.binance || {};
    const mkt = (live?.active_markets || [])[0];
    document.getElementById("live-slug-pill").textContent = mkt ? mkt.slug : (d.markets_list?.[0]?.slug || "--");
    const strike = mkt?.price_to_beat ?? d.markets_list?.[0]?.price_to_beat;
    const btcMid = bin.mid_price;
    document.getElementById("now-strike").textContent = strike != null ? `$${Number(strike).toLocaleString("en-US", { maximumFractionDigits: 2 })}` : "--";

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
    if (btcMid != null && strike != null) {
      const diff = btcMid - strike;
      basisEl.textContent = `${diff >= 0 ? "+" : ""}${diff.toFixed(1)} $`;
      basisEl.className = `tile-val mono ${diff >= 0 ? "text-up" : "text-down"}`;
    } else {
      basisEl.textContent = "--";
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

    // 5. Feed Health Grid (7 cards)
    const cards = d.feed_cards || [];
    const grid = document.getElementById("feed-health-grid");
    grid.innerHTML = cards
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
          <div class="hb-track"><div class="hb-pulse"></div></div>
          ${sparkHtml}
          <div class="feed-meta mono"><span>${esc(fmtAge(c.last_age_s))}</span></div>
          <p class="feed-expl">${esc(expl)}${act ? ` <strong>${esc(act)}</strong>` : ""}</p>
        </article>`;
      })
      .join("");
    cards.forEach((c) => {
      if (c.sparkline?.length) renderSparkline(`spark-${c.id}`, c.sparkline, c.status === "error" ? "#f43f5e" : "#38bdf8");
    });

    // 9. Collected So Far
    const col = d.collected || {};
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
        ? `Du har ${col.resolved_markets ?? 0} av ca ${col.power_target_markets ?? 400} oberoende marknader som behövs för att kunna avgöra om en edge finns.`
        : `You have ${col.resolved_markets ?? 0} of ~${col.power_target_markets ?? 400} independent markets needed to detect a meaningful edge.`;

    // 10. Research ("Forskning") summary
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
        ? (state.lang === "sv"
            ? `PILOT · UNDERDIMENSIONERAD (${bestN}/${reqN})`
            : `PILOT · UNDERPOWERED (${bestN}/${reqN})`)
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

    // Plain events drawer
    document.getElementById("plain-events-list").innerHTML = (d.plain_events || [])
      .map((ev) => {
        const ts = new Date(ev.ts_ms).toISOString().slice(11, 19);
        const msg = state.lang === "sv" ? ev.text_sv : ev.text_en;
        return `<div class="plain-ev ${esc(ev.severity)}"><strong>${ts}</strong> · ${esc(msg)}</div>`;
      })
      .join("") || `<p class="muted">${esc(t("empty_sub"))}</p>`;

    // Advanced Sections (only render charts when visible)
    if (state.viewMode === "advanced") {
      document.getElementById("ob-spread-badge").textContent =
        upOb?.spread != null ? `Spread: ${(upOb.spread * 100).toFixed(1)}¢` : "Spread: --";
      document.getElementById("poly-ob-mid").textContent = upMid != null ? `Mid: ${upMid.toFixed(3)}` : "Mid: --";
      document.getElementById("bin-ob-mid").textContent = btcMid != null ? `Mid: $${btcMid.toFixed(2)}` : "Mid: --";
      renderDepthChart("chart-ob-poly", upOb, 3);
      renderDepthChart("chart-ob-bin", bin, 1);

      // 6. Latency + Clock Dial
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
        const angle = (clamped / 100) * 80; // -80 to +80 deg
        const rad = ((angle - 90) * Math.PI) / 180;
        document.getElementById("dial-needle").setAttribute("x2", (100 + 70 * Math.cos(rad)).toFixed(1));
        document.getElementById("dial-needle").setAttribute("y2", (100 + 70 * Math.sin(rad)).toFixed(1));
      }

      // 7. Incidents Timeline
      renderIncidentTimeline(d);

      // 8. Data Growth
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
              x: { ticks: { maxTicksLimit: 6, color: "#9aa9c1" }, grid: { display: false } },
              y: { ticks: { color: "#9aa9c1" }, grid: { color: "rgba(255,255,255,0.06)" } },
            },
          },
        }));
      }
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

  function tickCountdown() {
    const mkt = (state.data?.live?.active_markets || [])[0];
    const cdText = document.getElementById("cd-text");
    const cdRing = document.getElementById("cd-ring-fill");
    if (!mkt?.end_ts) {
      cdText.textContent = "--:--";
      return;
    }
    const rem = Math.max(0, mkt.end_ts - Date.now() / 1000);
    const dur = Math.max(1, Number(mkt.interval_s || 900));
    const mm = String(Math.floor(rem / 60)).padStart(2, "0");
    const ss = String(Math.floor(rem % 60)).padStart(2, "0");
    cdText.textContent = `${mm}:${ss}`;
    cdRing.style.strokeDashoffset = (251.33 * (1 - Math.min(1, rem / dur))).toFixed(2);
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

  // Controls & Drawers
  document.querySelectorAll("[data-mode]").forEach((b) =>
    b.addEventListener("click", () => {
      state.viewMode = b.dataset.mode;
      localStorage.setItem("plopp_view", state.viewMode);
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
  });

  document.getElementById("btn-anim").addEventListener("click", () => {
    state.animPaused = !state.animPaused;
    localStorage.setItem("plopp_anim", state.animPaused ? "paused" : "on");
    applyModes();
  });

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
    const snapHtml = `<!doctype html><html><head><meta charset="utf-8"><title>Plopp Snapshot</title></head><body><pre>${esc(JSON.stringify(state.data, null, 2))}</pre></body></html>`;
    const blob = new Blob([snapHtml], { type: "text/html;charset=utf-8" });
    const objUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = objUrl;
    a.download = `plopp-snapshot-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.html`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(objUrl), 1000);
  });

  // Term tooltips
  const pop = document.getElementById("term-popover");
  document.addEventListener("click", (e) => {
    const termEl = e.target.closest(".term[data-term]");
    if (termEl) {
      const pair = GLOSSARY[termEl.dataset.term];
      if (!pair) return;
      const [title, desc] = pair[state.lang] || pair.sv;
      const r = termEl.getBoundingClientRect();
      pop.innerHTML = `<strong>${esc(title)}</strong><p style="margin-top:4px">${esc(desc)}</p>`;
      pop.style.left = `${Math.min(window.innerWidth - 295, Math.max(12, r.left))}px`;
      pop.style.top = `${Math.min(window.innerHeight - 130, r.bottom + 8)}px`;
      pop.classList.remove("hidden");
    } else if (!e.target.closest("#term-popover")) {
      pop.classList.add("hidden");
    }
  });

  applyStaticTranslations();
  applyModes();
  fetch("/api/status")
    .then((r) => (r.ok ? r.json() : null))
    .then((d) => { if (d) renderDashboard(d); })
    .catch(() => {});
  if (qs.get("nosse") !== "1") {
    setInterval(tickCountdown, 500);
    connectStream();
  } else {
    tickCountdown();
  }
})();
