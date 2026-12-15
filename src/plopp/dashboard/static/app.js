(() => {
  "use strict";

  const state = {
    data: null,
    paused: false,
    view: "live",
    depthSrc: "poly",
    bookVenue: "poly",
    bookOutcome: "Up",
    selectedSlug: null,
    tapeSrc: "all",
    gapSearch: "",
    hoverX: null,
    prevBtc: null,
    prevUp: null,
    prevDown: null,
    seenTradeKeys: new Set(),
    sse: null,
  };

  function escapeHtml(val) {
    if (val === null || val === undefined) return "";
    return String(val)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function fmtUsd(v, d = 2) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
    return "$" + Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
  }

  function fmtNum(v, d = 2) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
    return Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
  }

  function fmtProb(v) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "--%";
    return (Number(v) * 100).toFixed(1) + "%";
  }

  function fmtTime(ms, isNs = false) {
    if (!ms) return "--:--:--";
    const d = new Date(isNs ? Number(ms) / 1e6 : Number(ms));
    return Number.isNaN(d.getTime()) ? "--" : d.toISOString().slice(11, 19);
  }

  function flashEl(el, newVal, prevKey) {
    const prev = state[prevKey];
    state[prevKey] = newVal;
    if (el && prev !== null && newVal !== null && newVal !== prev) {
      el.classList.remove("flash-up", "flash-down");
      void el.offsetWidth;
      el.classList.add(newVal > prev ? "flash-up" : "flash-down");
    }
  }

  function pickPrimaryMarket(markets) {
    if (!markets || !markets.length) return null;
    const nowS = Date.now() / 1000;
    return markets.find((m) => (m.end_ts || 0) >= nowS) || markets[markets.length - 1];
  }

  function setupCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    if (!rect.width || !rect.height) return null;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const w = Math.round(rect.width * dpr);
    const h = Math.round(rect.height * dpr);
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w: rect.width, h: rect.height };
  }

  function drawHeroChart(nowMs) {
    const canvas = document.getElementById("hero-chart");
    const empty = document.getElementById("hero-empty");
    const tip = document.getElementById("hero-tip");
    if (!canvas) return;
    const info = setupCanvas(canvas);
    if (!info) return;
    const { ctx, w, h } = info;
    ctx.clearRect(0, 0, w, h);

    const hist = (state.data?.live?.price_history || []).filter(
      (p) => p.btc_mid !== null || p.poly_up_mid !== null
    );
    if (hist.length < 2) {
      empty?.classList.remove("hidden");
      return;
    }
    empty?.classList.add("hidden");

    const padL = 64, padR = 46, padT = 16, padB = 24;
    const pw = w - padL - padR;
    const ph = h - padT - padB;

    const btcVals = hist.map((p) => p.btc_mid).filter((v) => v !== null);
    const strikes = hist.map((p) => p.price_to_beat).filter((v) => v !== null);
    const allBtc = [...btcVals, ...strikes];
    let minB = allBtc.length ? Math.min(...allBtc) : 0;
    let maxB = allBtc.length ? Math.max(...allBtc) : 1;
    if (maxB - minB < 8) {
      const mid = (maxB + minB) / 2;
      minB = mid - 6;
      maxB = mid + 6;
    } else {
      const pad = (maxB - minB) * 0.14;
      minB -= pad;
      maxB += pad;
    }

    const xAt = (i) => padL + (i / (hist.length - 1)) * pw;
    const yBtc = (v) => padT + (1 - (v - minB) / (maxB - minB)) * ph;
    const yProb = (p) => padT + (1 - Math.max(0, Math.min(1, p))) * ph;

    // Gridlines + Dual axis labels
    ctx.lineWidth = 1;
    ctx.font = "10px 'JetBrains Mono', Consolas, monospace";
    [0, 0.25, 0.5, 0.75, 1].forEach((frac) => {
      const y = yProb(frac);
      ctx.strokeStyle = "rgba(255,255,255,0.05)";
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.stroke();

      ctx.fillStyle = "#10b981";
      ctx.textAlign = "left";
      ctx.fillText(`${Math.round(frac * 100)}%`, w - padR + 7, y + 3);

      ctx.fillStyle = "#38bdf8";
      ctx.textAlign = "right";
      ctx.fillText(fmtNum(minB + frac * (maxB - minB), 0), padL - 7, y + 3);
    });

    // Strike laser line
    const latestStrike = strikes.length ? strikes[strikes.length - 1] : null;
    if (latestStrike !== null) {
      const sy = yBtc(latestStrike);
      ctx.save();
      ctx.setLineDash([5, 4]);
      ctx.strokeStyle = "rgba(245, 158, 11, 0.85)";
      ctx.lineWidth = 1.4;
      ctx.beginPath();
      ctx.moveTo(padL, sy);
      ctx.lineTo(w - padR, sy);
      ctx.stroke();
      ctx.restore();
    }

    // BTC area + glowing line
    const btcPts = hist
      .map((p, i) => (p.btc_mid !== null ? { x: xAt(i), y: yBtc(p.btc_mid), v: p.btc_mid } : null))
      .filter(Boolean);

    if (btcPts.length >= 2) {
      const grad = ctx.createLinearGradient(0, padT, 0, padT + ph);
      grad.addColorStop(0, "rgba(56, 189, 248, 0.22)");
      grad.addColorStop(1, "rgba(56, 189, 248, 0.0)");

      ctx.beginPath();
      btcPts.forEach((pt, idx) => (idx === 0 ? ctx.moveTo(pt.x, pt.y) : ctx.lineTo(pt.x, pt.y)));
      ctx.lineTo(btcPts[btcPts.length - 1].x, padT + ph);
      ctx.lineTo(btcPts[0].x, padT + ph);
      ctx.closePath();
      ctx.fillStyle = grad;
      ctx.fill();

      ctx.beginPath();
      btcPts.forEach((pt, idx) => (idx === 0 ? ctx.moveTo(pt.x, pt.y) : ctx.lineTo(pt.x, pt.y)));
      ctx.strokeStyle = "#38bdf8";
      ctx.lineWidth = 2.2;
      ctx.stroke();
    }

    // Polymarket Up probability line
    const probPts = hist
      .map((p, i) => (p.poly_up_mid !== null ? { x: xAt(i), y: yProb(p.poly_up_mid), v: p.poly_up_mid } : null))
      .filter(Boolean);

    if (probPts.length >= 2) {
      ctx.beginPath();
      probPts.forEach((pt, idx) => (idx === 0 ? ctx.moveTo(pt.x, pt.y) : ctx.lineTo(pt.x, pt.y)));
      ctx.strokeStyle = "#10b981";
      ctx.lineWidth = 2.2;
      ctx.stroke();
    }

    // Pulsing live head beacons
    const pulse = (Math.sin(nowMs * 0.006) + 1) * 0.5;
    if (btcPts.length) {
      const head = btcPts[btcPts.length - 1];
      ctx.beginPath();
      ctx.arc(head.x, head.y, 4 + pulse * 6, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(56, 189, 248, ${(0.35 - pulse * 0.25).toFixed(2)})`;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(head.x, head.y, 3.2, 0, Math.PI * 2);
      ctx.fillStyle = "#38bdf8";
      ctx.fill();
    }
    if (probPts.length) {
      const head = probPts[probPts.length - 1];
      ctx.beginPath();
      ctx.arc(head.x, head.y, 4 + pulse * 6, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(16, 185, 129, ${(0.35 - pulse * 0.25).toFixed(2)})`;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(head.x, head.y, 3.2, 0, Math.PI * 2);
      ctx.fillStyle = "#10b981";
      ctx.fill();
    }

    // Time ticks
    ctx.fillStyle = "#52627a";
    ctx.textAlign = "center";
    [0, Math.floor((hist.length - 1) / 2), hist.length - 1].forEach((idx) => {
      ctx.fillText(fmtTime(hist[idx].ts_ms), xAt(idx), h - 6);
    });

    // Crosshair hover
    if (state.hoverX !== null && state.hoverX >= padL && state.hoverX <= w - padR) {
      const frac = Math.max(0, Math.min(1, (state.hoverX - padL) / pw));
      const idx = Math.round(frac * (hist.length - 1));
      const pt = hist[idx];
      const cx = xAt(idx);
      ctx.strokeStyle = "rgba(255,255,255,0.28)";
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(cx, padT);
      ctx.lineTo(cx, padT + ph);
      ctx.stroke();
      ctx.setLineDash([]);
      if (tip && pt) {
        tip.classList.remove("hidden");
        tip.textContent = `${fmtTime(pt.ts_ms)} · BTC ${fmtUsd(pt.btc_mid)} · Up ${fmtProb(pt.poly_up_mid)}`;
      }
    } else if (tip) {
      tip.classList.add("hidden");
    }
  }

  function drawDepthChart() {
    const canvas = document.getElementById("depth-chart");
    const empty = document.getElementById("depth-empty");
    if (!canvas) return;
    const info = setupCanvas(canvas);
    if (!info) return;
    const { ctx, w, h } = info;
    ctx.clearRect(0, 0, w, h);

    const live = state.data?.live;
    let book = null;
    if (state.depthSrc === "binance") {
      book = live?.binance;
    } else {
      const m = (live?.active_markets || []).find((x) => x.slug === state.selectedSlug) || pickPrimaryMarket(live?.active_markets);
      book = m?.outcomes?.[state.bookOutcome];
    }

    if (!book || (!book.bids?.length && !book.asks?.length)) {
      empty?.classList.remove("hidden");
      return;
    }
    empty?.classList.add("hidden");

    const bids = [...(book.bids || [])].sort((a, b) => a.price - b.price);
    const asks = [...(book.asks || [])].sort((a, b) => a.price - b.price);

    let cum = 0;
    const bidPts = [];
    for (let i = bids.length - 1; i >= 0; i--) {
      cum += bids[i].size;
      bidPts.unshift({ p: bids[i].price, c: cum });
    }
    cum = 0;
    const askPts = asks.map((a) => {
      cum += a.size;
      return { p: a.price, c: cum };
    });

    const allPts = [...bidPts, ...askPts];
    if (allPts.length < 2) return;
    const minP = allPts[0].p;
    const maxP = allPts[allPts.length - 1].p;
    const spanP = Math.max(1e-6, maxP - minP);
    const maxC = Math.max(1e-6, ...allPts.map((x) => x.c));

    const padL = 8, padR = 8, padT = 12, padB = 18;
    const pw = w - padL - padR, ph = h - padT - padB;
    const xP = (p) => padL + ((p - minP) / spanP) * pw;
    const yC = (c) => padT + (1 - c / maxC) * ph;

    // Bid wall (emerald)
    if (bidPts.length) {
      ctx.beginPath();
      ctx.moveTo(xP(bidPts[0].p), padT + ph);
      bidPts.forEach((pt, idx) => {
        if (idx > 0) ctx.lineTo(xP(pt.p), yC(bidPts[idx - 1].c));
        ctx.lineTo(xP(pt.p), yC(pt.c));
      });
      ctx.lineTo(xP(bidPts[bidPts.length - 1].p), padT + ph);
      ctx.closePath();
      ctx.fillStyle = "rgba(16, 185, 129, 0.24)";
      ctx.fill();

      ctx.beginPath();
      bidPts.forEach((pt, idx) => {
        if (idx === 0) ctx.moveTo(xP(pt.p), yC(pt.c));
        else {
          ctx.lineTo(xP(pt.p), yC(bidPts[idx - 1].c));
          ctx.lineTo(xP(pt.p), yC(pt.c));
        }
      });
      ctx.strokeStyle = "#10b981";
      ctx.lineWidth = 1.8;
      ctx.stroke();
    }

    // Ask wall (rose)
    if (askPts.length) {
      ctx.beginPath();
      ctx.moveTo(xP(askPts[0].p), padT + ph);
      askPts.forEach((pt, idx) => {
        if (idx > 0) ctx.lineTo(xP(pt.p), yC(askPts[idx - 1].c));
        ctx.lineTo(xP(pt.p), yC(pt.c));
      });
      ctx.lineTo(xP(askPts[askPts.length - 1].p), padT + ph);
      ctx.closePath();
      ctx.fillStyle = "rgba(244, 63, 94, 0.24)";
      ctx.fill();

      ctx.beginPath();
      askPts.forEach((pt, idx) => {
        if (idx === 0) ctx.moveTo(xP(pt.p), yC(pt.c));
        else {
          ctx.lineTo(xP(pt.p), yC(askPts[idx - 1].c));
          ctx.lineTo(xP(pt.p), yC(pt.c));
        }
      });
      ctx.strokeStyle = "#f43f5e";
      ctx.lineWidth = 1.8;
      ctx.stroke();
    }

    ctx.font = "9.5px 'JetBrains Mono', Consolas, monospace";
    ctx.fillStyle = "#8b9bb4";
    ctx.textAlign = "left";
    ctx.fillText(fmtNum(minP, state.depthSrc === "binance" ? 1 : 3), padL, h - 4);
    ctx.textAlign = "right";
    ctx.fillText(fmtNum(maxP, state.depthSrc === "binance" ? 1 : 3), w - padR, h - 4);
  }

  function drawPulseChart() {
    const canvas = document.getElementById("pulse-chart");
    const empty = document.getElementById("pulse-empty");
    if (!canvas) return;
    const info = setupCanvas(canvas);
    if (!info) return;
    const { ctx, w, h } = info;
    ctx.clearRect(0, 0, w, h);

    const hist = (state.data?.live?.price_history || []).slice(-60);
    if (hist.length < 2) {
      empty?.classList.remove("hidden");
      return;
    }
    empty?.classList.add("hidden");

    const totals = hist.map((p) => (p.poly_msg_rate || 0) + (p.binance_msg_rate || 0));
    const maxR = Math.max(10, ...totals) * 1.15;
    const padL = 8, padR = 8, padT = 10, padB = 14;
    const pw = w - padL - padR, ph = h - padT - padB;
    const barW = Math.max(2, pw / hist.length - 1.5);

    hist.forEach((p, i) => {
      const x = padL + (i / hist.length) * pw;
      const polyH = ((p.poly_msg_rate || 0) / maxR) * ph;
      const binH = ((p.binance_msg_rate || 0) / maxR) * ph;

      ctx.fillStyle = "rgba(56, 189, 248, 0.78)";
      ctx.fillRect(x, padT + ph - polyH, barW, polyH);

      ctx.fillStyle = "rgba(129, 140, 248, 0.85)";
      ctx.fillRect(x, padT + ph - polyH - binH, barW, binH);
    });

    ctx.font = "9.5px 'JetBrains Mono', Consolas, monospace";
    ctx.fillStyle = "#52627a";
    ctx.textAlign = "left";
    ctx.fillText("Poly", padL, h - 2);
    ctx.fillStyle = "#818cf8";
    ctx.fillText("Bin", padL + 32, h - 2);
  }

  function renderDom(data) {
    state.data = data;
    const live = data.live;
    const bin = live?.binance || {};
    const markets = live?.active_markets || [];
    const primary = pickPrimaryMarket(markets);

    // Topbar ticker
    const btcEl = document.getElementById("top-btc");
    if (btcEl) {
      btcEl.textContent = fmtUsd(bin.mid_price);
      flashEl(btcEl, bin.mid_price, "prevBtc");
    }
    const strike = primary?.price_to_beat;
    document.getElementById("top-strike").textContent = fmtUsd(strike);
    const basisEl = document.getElementById("top-basis");
    if (bin.mid_price != null && strike) {
      const diff = bin.mid_price - strike;
      const bps = (diff / strike) * 10000;
      const s = diff >= 0 ? "+" : "";
      basisEl.textContent = `${s}${diff.toFixed(1)} (${s}${bps.toFixed(1)}bps)`;
      basisEl.className = `chip mono ${diff >= 0 ? "chip-live" : "chip-rose"}`;
    } else {
      basisEl.textContent = "--";
      basisEl.className = "chip chip-dim mono";
    }

    document.getElementById("top-slug").textContent = primary ? primary.slug : "waiting...";
    document.getElementById("region-chip").textContent = data.region || "--";

    // UP / DOWN Tug of War
    const upOb = primary?.outcomes?.Up;
    const downOb = primary?.outcomes?.Down;
    const upMid = upOb?.mid_price;
    const downMid = downOb?.mid_price;
    const upEl = document.getElementById("odds-up");
    const dnEl = document.getElementById("odds-down");
    upEl.textContent = fmtProb(upMid);
    dnEl.textContent = fmtProb(downMid);
    flashEl(upEl, upMid, "prevUp");
    flashEl(dnEl, downMid, "prevDown");

    const upPct = upMid != null ? Math.max(2, Math.min(98, upMid * 100)) : 50;
    document.getElementById("tug-up").style.width = `${upPct.toFixed(1)}%`;
    document.getElementById("tug-down").style.width = `${(100 - upPct).toFixed(1)}%`;
    document.getElementById("tug-marker").style.left = `${upPct.toFixed(1)}%`;
    document.getElementById("odds-spread").textContent =
      upOb?.spread != null ? `${(upOb.spread * 100).toFixed(1)}\u00a2 spr` : "--";
    document.getElementById("odds-fee").textContent =
      primary?.fee_type ? "5%/15m fee" : "--";

    // Pulse rate readout
    const liveFeeds = live?.feeds || data.feeds || [];
    const totalRate = liveFeeds.reduce((a, f) => a + (f.instant_msg_rate ?? f.msg_rate_per_s ?? 0), 0);
    document.getElementById("pulse-rate-num").textContent = `${totalRate.toFixed(1)} msg/s`;

    // Book selector & ladder
    const sel = document.getElementById("poly-mkt-sel");
    const outSeg = document.getElementById("book-outcome-seg");
    const isPoly = state.bookVenue === "poly";
    sel.classList.toggle("hidden", !isPoly);
    outSeg.classList.toggle("hidden", !isPoly);

    let ladderBook = null;
    let pDec = 3, sDec = 1;
    if (isPoly) {
      if (markets.length) {
        const slugs = markets.map((m) => m.slug);
        if (!state.selectedSlug || !slugs.includes(state.selectedSlug)) {
          state.selectedSlug = primary ? primary.slug : slugs[0];
        }
        sel.innerHTML = markets
          .map((m) => `<option value="${escapeHtml(m.slug)}" ${m.slug === state.selectedSlug ? "selected" : ""}>${escapeHtml(m.slug.replace("btc-updown-", ""))}</option>`)
          .join("");
        const mkt = markets.find((m) => m.slug === state.selectedSlug) || markets[0];
        ladderBook = mkt?.outcomes?.[state.bookOutcome];
      } else {
        sel.innerHTML = `<option>--</option>`;
      }
    } else {
      ladderBook = bin;
      pDec = 2;
      sDec = 4;
    }

    const ladWrap = document.getElementById("ladder-wrap");
    if (!ladderBook || (!ladderBook.bids?.length && !ladderBook.asks?.length)) {
      ladWrap.innerHTML = `<div class="empty-overlay">Waiting for L2 book...</div>`;
    } else {
      const asks = (ladderBook.asks || []).slice(0, 6).reverse();
      const bids = (ladderBook.bids || []).slice(0, 6);
      const maxSz = Math.max(1e-9, ...asks.map((x) => x.size), ...bids.map((x) => x.size));
      let html = asks
        .map((a) => {
          const wPct = Math.min(100, (a.size / maxSz) * 100).toFixed(1);
          return `<div class="lad-row lad-ask"><div class="lad-bar" style="width:${wPct}%"></div><span class="p">${fmtNum(a.price, pDec)}</span><span class="r">${fmtNum(a.size, sDec)}</span><span class="r muted">${fmtNum(a.price * a.size, 1)}</span></div>`;
        })
        .join("");
      html += `<div class="lad-mid"><span>Mid <strong>${fmtNum(ladderBook.mid_price, pDec + 1)}</strong></span><span class="muted">Spr ${fmtNum(ladderBook.spread, pDec)}</span></div>`;
      html += bids
        .map((b) => {
          const wPct = Math.min(100, (b.size / maxSz) * 100).toFixed(1);
          return `<div class="lad-row lad-bid"><div class="lad-bar" style="width:${wPct}%"></div><span class="p">${fmtNum(b.price, pDec)}</span><span class="r">${fmtNum(b.size, sDec)}</span><span class="r muted">${fmtNum(b.price * b.size, 1)}</span></div>`;
        })
        .join("");
      ladWrap.innerHTML = html;
    }

    // Live Tape
    const trades = (live?.recent_trades || [])
      .filter((t) => state.tapeSrc === "all" || t.source === state.tapeSrc)
      .slice(0, 9);
    const tapeEl = document.getElementById("tape-list");
    if (!trades.length) {
      tapeEl.innerHTML = `<div class="empty-overlay">Waiting for live trades...</div>`;
    } else {
      tapeEl.innerHTML = trades
        .map((t) => {
          const key = `${t.ts_ms}:${t.source}:${t.price}:${t.size}`;
          const fresh = !state.seenTradeKeys.has(key);
          state.seenTradeKeys.add(key);
          const sideCls = t.side === "BUY" ? "text-emerald" : "text-rose";
          const tag = t.source === "binance" ? "BIN" : "POLY";
          const dec = t.source === "binance" ? 2 : 3;
          const sdec = t.source === "binance" ? 4 : 1;
          return `<div class="tape-row ${fresh ? "fresh" : ""}">
            <span class="muted">${fmtTime(t.ts_ms)}</span>
            <span class="${sideCls}">${tag}</span>
            <span class="${sideCls}">${escapeHtml(t.side)}</span>
            <span class="r">${fmtNum(t.price, dec)}</span>
            <span class="r muted">${fmtNum(t.size, sdec)}</span>
          </div>`;
        })
        .join("");
      if (state.seenTradeKeys.size > 300) state.seenTradeKeys.clear();
    }

    // Bottom Dock: Feeds
    const feedsHtml = (liveFeeds.length ? liveFeeds : data.feeds || [])
      .map((f) => {
        const rate = f.instant_msg_rate ?? f.msg_rate_per_s ?? 0;
        const name = f.feed === "polymarket_clob" ? "Polymarket" : "Binance";
        return `<div class="feed-line">
          <span class="feed-id"><i class="status-dot ${f.connected ? "" : "down"}"></i>${name}</span>
          <span>${rate} /s · ${f.gap_count || 0} gaps</span>
        </div>`;
      })
      .join("");
    document.getElementById("dock-feeds").innerHTML = feedsHtml || `<span class="muted">--</span>`;

    // Bottom Dock: Latency bars
    const probes = data.latency_probes || [];
    const maxLat = Math.max(50, ...probes.map((p) => p.avg_ms || 0));
    document.getElementById("dock-latency").innerHTML = probes.length
      ? probes
          .slice(0, 3)
          .map((p) => {
            const pct = Math.min(100, ((p.avg_ms || 0) / maxLat) * 100).toFixed(0);
            const short = p.target.replace("polymarket_", "poly_").replace("_rest", "");
            return `<div class="meter-row">
              <span class="muted">${escapeHtml(short)}</span>
              <div class="meter-track"><div class="meter-fill" style="width:${pct}%"></div></div>
              <span class="r">${p.avg_ms}ms</span>
            </div>`;
          })
          .join("")
      : `<span class="muted">Probing...</span>`;

    // Bottom Dock: Clock Sync Gauge
    const drift = data.clock_drift?.latest?.offset_ms;
    const driftValEl = document.getElementById("dock-drift-val");
    const needle = document.getElementById("gauge-needle");
    if (drift != null) {
      driftValEl.textContent = `${Number(drift).toFixed(2)} ms`;
      driftValEl.className = `mono chip ${Math.abs(drift) > 50 ? "chip-warn" : "chip-live"}`;
      const clamped = Math.max(-50, Math.min(50, Number(drift)));
      needle.style.left = `${((clamped + 50) / 100) * 100}%`;
    } else {
      driftValEl.textContent = "-- ms";
    }

    // Bottom Dock: Storage Donut
    const diskPct = data.disk?.used_percent ?? 0;
    const circ = 87.96;
    document.getElementById("disk-donut").style.strokeDashoffset = (circ * (1 - diskPct / 100)).toFixed(2);
    document.getElementById("disk-pct-txt").textContent = `${Math.round(diskPct)}%`;
    const rowsTotal = live?.writer?.total_written ?? 0;
    const dropped = live?.writer?.dropped_rows ?? 0;
    document.getElementById("dock-rows").textContent = `${rowsTotal.toLocaleString()} rows`;
    document.getElementById("dock-sub").textContent = `${data.disk?.raw_data_mb ?? 0} MB · ${dropped} dropped`;

    // History View
    const totalGaps = (data.gaps || []).reduce((a, g) => a + (g.cnt || 0), 0);
    document.getElementById("gap-badge").textContent = String(totalGaps);
    renderHistoryView(data);
  }

  function renderHistoryView(data) {
    const mkts = data.markets_list || [];
    document.getElementById("hist-mkt-count").textContent = `${data.markets?.total || 0} markets`;

    document.getElementById("outcome-ribbon").innerHTML = mkts.length
      ? mkts
          .slice(0, 32)
          .map((m) => {
            const cls = m.winning_outcome === "Up" ? "up" : m.winning_outcome === "Down" ? "down" : "pending";
            const lbl = m.winning_outcome || "LIVE";
            const shortSlug = m.slug.replace("btc-updown-", "");
            return `<span class="out-chip ${cls}" title="${escapeHtml(m.slug)} | K=${fmtUsd(m.price_to_beat)} | Final=${fmtUsd(m.final_price)}">${escapeHtml(shortSlug)} · ${escapeHtml(lbl)}</span>`;
          })
          .join("")
      : `<span class="muted">No windows yet</span>`;

    document.getElementById("hist-markets-body").innerHTML = mkts.length
      ? mkts
          .map((m) => {
            const d = m.price_to_beat != null && m.final_price != null ? m.final_price - m.price_to_beat : null;
            const dStr = d != null ? `${d >= 0 ? "+" : ""}${d.toFixed(1)}` : "--";
            const wCls = m.winning_outcome === "Up" ? "text-emerald" : m.winning_outcome === "Down" ? "text-rose" : "muted";
            return `<tr>
              <td>${escapeHtml(m.slug.replace("btc-updown-", ""))}</td>
              <td class="r">${fmtUsd(m.price_to_beat)}</td>
              <td class="r">${fmtUsd(m.final_price)}</td>
              <td class="r ${d != null ? (d >= 0 ? "text-emerald" : "text-rose") : ""}">${dStr}</td>
              <td class="${wCls}">${escapeHtml(m.winning_outcome || "Live")}</td>
            </tr>`;
          })
          .join("")
      : `<tr><td colspan="5" class="muted">No markets recorded</td></tr>`;

    const q = state.gapSearch.trim().toLowerCase();
    const gaps = (data.gap_events_recent || []).filter((g) =>
      !q || `${g.feed} ${g.reason} ${g.details || ""}`.toLowerCase().includes(q)
    );
    document.getElementById("hist-gaps-body").innerHTML = gaps.length
      ? gaps
          .map((g) => `<tr>
            <td>${fmtTime(g.recv_ts_ns, true)}</td>
            <td>${escapeHtml(g.feed)}</td>
            <td style="color:var(--amber)">${escapeHtml(g.reason)}</td>
            <td class="r">${g.gap_duration_ms != null ? Number(g.gap_duration_ms).toFixed(0) : "--"}</td>
            <td>${escapeHtml(g.details || "")}</td>
          </tr>`)
          .join("")
      : `<tr><td colspan="5" class="text-emerald">Zero gaps recorded</td></tr>`;

    const fees = data.fee_snapshots_list || [];
    document.getElementById("hist-fees-body").innerHTML = fees
      .map((f) => {
        let rate = "--";
        try { rate = JSON.parse(f.fee_schedule_json || "{}").rate ?? "--"; } catch (_) {}
        return `<tr>
          <td>${fmtTime(f.captured_ts_ns, true)}</td>
          <td>${escapeHtml(f.market_slug.replace("btc-updown-", ""))}</td>
          <td>${escapeHtml(f.fee_type || "--")}</td>
          <td class="r">${f.clob_base_fee ?? "--"}</td>
          <td class="r">${rate}</td>
        </tr>`;
      })
      .join("");

    const parts = data.disk?.partitions_detail || [];
    document.getElementById("hist-parts-body").innerHTML = parts
      .map((p) => `<tr>
        <td>${escapeHtml(p.source)}</td>
        <td>${escapeHtml(p.table)}</td>
        <td class="r">${p.files}</td>
        <td class="r">${p.size_mb.toFixed(3)}</td>
      </tr>`)
      .join("");
  }

  function tickClockAndRing() {
    document.getElementById("utc-clock").textContent = new Date().toISOString().slice(11, 19);
    const primary = pickPrimaryMarket(state.data?.live?.active_markets);
    const cdEl = document.getElementById("top-countdown");
    const ringEl = document.getElementById("ring-progress");
    if (primary?.end_ts) {
      const rem = Math.max(0, primary.end_ts - Date.now() / 1000);
      const frac = Math.max(0, Math.min(1, rem / 900));
      const mm = String(Math.floor(rem / 60)).padStart(2, "0");
      const ss = String(Math.floor(rem % 60)).padStart(2, "0");
      cdEl.textContent = `${mm}:${ss}`;
      ringEl.style.strokeDashoffset = (94.25 * (1 - frac)).toFixed(2);
    } else {
      cdEl.textContent = "--:--";
      ringEl.style.strokeDashoffset = "94.25";
    }
  }

  function animLoop(nowMs) {
    if (state.view === "live") {
      drawHeroChart(nowMs);
      drawDepthChart();
      drawPulseChart();
    }
    requestAnimationFrame(animLoop);
  }

  function setConnectedState(ok, mode) {
    const beacon = document.getElementById("live-beacon");
    const st = document.getElementById("stream-state");
    beacon.classList.toggle("off", !ok);
    if (!ok) {
      st.textContent = "RECONNECTING";
      st.className = "chip chip-warn";
    } else if (mode === "live") {
      st.textContent = "LIVE · 2Hz";
      st.className = "chip chip-live";
    } else {
      st.textContent = "HISTORICAL";
      st.className = "chip chip-dim";
    }
  }

  function connectStream() {
    if (state.sse) state.sse.close();
    const es = new EventSource("/api/stream");
    state.sse = es;
    es.onmessage = (evt) => {
      try {
        const d = JSON.parse(evt.data);
        setConnectedState(true, d.mode);
        if (!state.paused) renderDom(d);
      } catch (_) {}
    };
    es.onerror = () => setConnectedState(false, state.data?.mode || "live");
  }

  // Controls
  document.querySelectorAll(".view-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.view = b.dataset.view;
      document.querySelectorAll(".view-btn").forEach((x) => x.classList.toggle("active", x === b));
      document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${state.view}`));
    })
  );

  document.getElementById("pause-btn").addEventListener("click", (e) => {
    state.paused = !state.paused;
    e.currentTarget.classList.toggle("paused", state.paused);
    e.currentTarget.innerHTML = state.paused ? "&#9654;" : "&#10074;&#10074;";
    if (!state.paused && state.data) renderDom(state.data);
  });

  document.querySelectorAll("#depth-source-seg .seg-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.depthSrc = b.dataset.src;
      document.querySelectorAll("#depth-source-seg .seg-btn").forEach((x) => x.classList.toggle("active", x === b));
    })
  );

  document.querySelectorAll("#book-venue-seg .seg-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.bookVenue = b.dataset.venue;
      document.querySelectorAll("#book-venue-seg .seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.data) renderDom(state.data);
    })
  );

  document.querySelectorAll("#book-outcome-seg .seg-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.bookOutcome = b.dataset.out;
      document.querySelectorAll("#book-outcome-seg .seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.data) renderDom(state.data);
    })
  );

  document.getElementById("poly-mkt-sel").addEventListener("change", (e) => {
    state.selectedSlug = e.target.value;
    if (state.data) renderDom(state.data);
  });

  document.querySelectorAll("#tape-seg .seg-btn").forEach((b) =>
    b.addEventListener("click", () => {
      state.tapeSrc = b.dataset.src;
      document.querySelectorAll("#tape-seg .seg-btn").forEach((x) => x.classList.toggle("active", x === b));
      if (state.data) renderDom(state.data);
    })
  );

  document.getElementById("gap-search").addEventListener("input", (e) => {
    state.gapSearch = e.target.value;
    if (state.data) renderHistoryView(state.data);
  });

  const heroCanvas = document.getElementById("hero-chart");
  heroCanvas.addEventListener("mousemove", (e) => {
    state.hoverX = e.clientX - heroCanvas.getBoundingClientRect().left;
  });
  heroCanvas.addEventListener("mouseleave", () => {
    state.hoverX = null;
  });

  fetch("/api/status")
    .then((r) => (r.ok ? r.json() : null))
    .then((d) => { if (d) renderDom(d); })
    .catch(() => {});

  setInterval(tickClockAndRing, 250);
  tickClockAndRing();
  connectStream();
  requestAnimationFrame(animLoop);
})();
