/*
 * سكانر السيولة والضغط — OKX public market data, browser only.
 *
 * No server, no API keys, no login. Every request goes to OKX's public REST
 * API from the page itself. Endpoints and their documented limits (OKX API v5
 * docs, "Market Data" and "Trading Data" sections):
 *
 *   GET /api/v5/public/instruments  20 req / 2s  (IP + instType)
 *   GET /api/v5/market/tickers      20 req / 2s  (IP)
 *   GET /api/v5/market/candles      40 req / 2s  (IP)
 *   GET /api/v5/market/books        40 req / 2s  (IP)
 *   GET /api/v5/market/trades      100 req / 2s  (IP)
 *   GET /api/v5/market/history-trades  20 req / 2s  (IP)
 *
 * The taker buy/sell split comes from real prints (market/trades), not from
 * rubik/stat/taker-volume: that endpoint sends no Access-Control-Allow-Origin
 * header, so a browser page cannot read it. Every endpoint used here answers
 * browser origins.
 *
 * The buckets below run at roughly 40-60% of the documented limits so a phone,
 * a shared IP and the user's other OKX tabs never trip error 50011.
 */
(function () {
  'use strict';

  var API = 'https://www.okx.com';
  var WINDOW_CHOICES = [15, 30, 60];
  var CONCURRENCY = 4;

  var state = {
    insts: [],
    instsAt: 0,
    swaps: new Map(),
    swapByBase: new Map(),
    swapList: [],
    swapsAt: 0,
    tickerMap: new Map(),
    tickersAt: 0,
    results: [],
    scanning: false,
    stop: false,
    total: 0,
    done: 0,
    startedAt: 0,
    windowMin: 0,
    universe: 'swap',
    maxSymbols: 24,
    minVol: 0,
    manual: '',
    open: {},
    requests: 0,
    errors: 0
  };

  // ---------------------------------------------------------------- helpers
  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
  function n(v) { var x = Number(v); return isFinite(x) ? x : 0; }
  function $(sel) { return document.querySelector(sel); }
  function el(tag, cls, txt) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (txt !== undefined) e.textContent = txt;
    return e;
  }

  function fmtNum(v, dp) {
    if (!isFinite(v)) return '—';
    var abs = Math.abs(v);
    if (abs >= 1e9) return (v / 1e9).toFixed(2) + 'B';
    if (abs >= 1e6) return (v / 1e6).toFixed(2) + 'M';
    if (abs >= 1e4) return (v / 1e3).toFixed(1) + 'K';
    if (abs >= 1e3) return (v / 1e3).toFixed(2) + 'K';
    if (abs >= 100) return v.toFixed(0);
    if (abs >= 1) return v.toFixed(1);
    if (abs >= 0.01) return v.toFixed(2);
    return v.toPrecision(2);
  }

  function fmtPx(v) {
    if (!isFinite(v) || v === 0) return '—';
    var a = Math.abs(v);
    if (a >= 1000) return v.toLocaleString('en-US', { maximumFractionDigits: 1 });
    if (a >= 100) return v.toFixed(2);
    if (a >= 1) return v.toFixed(3);
    if (a >= 0.01) return v.toFixed(5);
    return v.toPrecision(4);
  }

  function fmtAge(sec) {
    if (!isFinite(sec) || sec < 0) return '—';
    if (sec < 90) return Math.round(sec) + ' ث';
    if (sec < 3600) return Math.round(sec / 60) + ' د';
    if (sec < 86400) return Math.round(sec / 3600) + ' س';
    return Math.round(sec / 86400) + ' ي';
  }

  // ------------------------------------------------------------ rate limits
  function Bucket(limit, perMs) { this.limit = limit; this.perMs = perMs; this.q = []; }
  Bucket.prototype.take = async function () {
    for (;;) {
      var now = Date.now();
      while (this.q.length && now - this.q[0] >= this.perMs) this.q.shift();
      if (this.q.length < this.limit) { this.q.push(now); return; }
      await sleep(this.perMs - (now - this.q[0]) + 25);
    }
  };

  var B = {
    instruments: new Bucket(8, 2000),   // doc 20/2s
    tickers: new Bucket(8, 2000),       // doc 20/2s
    candles: new Bucket(16, 2000),      // doc 40/2s
    books: new Bucket(16, 2000),        // doc 40/2s
    trades: new Bucket(30, 2000),       // doc 100/2s
    history: new Bucket(10, 2000)       // doc 20/2s
  };

  // ---------------------------------------------------------------- fetching
  var cache = new Map();

  async function api(path, bucket, ttl) {
    var now = Date.now();
    var hit = cache.get(path);
    if (hit && now - hit.t < ttl) return hit.v;

    var lastErr = null;
    for (var attempt = 0; attempt < 3; attempt++) {
      await bucket.take();
      var ctrl = new AbortController();
      var timer = setTimeout(function () { ctrl.abort(); }, 9000);
      try {
        state.requests++;
        var res = await fetch(API + path, {
          signal: ctrl.signal,
          cache: 'no-store',
          headers: { Accept: 'application/json' }
        });
        clearTimeout(timer);
        if (!res.ok) throw new Error('HTTP ' + res.status);
        var json = await res.json();
        if (json.code && json.code !== '0') {
          if (json.code === '50011') { await sleep(700 * (attempt + 1)); lastErr = new Error('rate limit'); continue; }
          throw new Error(json.msg || ('OKX ' + json.code));
        }
        var data = json.data || [];
        cache.set(path, { t: Date.now(), v: data });
        return data;
      } catch (e) {
        clearTimeout(timer);
        lastErr = e;
        if (attempt === 2) throw e;
        await sleep(350 * (attempt + 1));
      }
    }
    throw lastErr || new Error('request failed');
  }

  async function loadInstruments(force) {
    var fresh = state.insts.length && Date.now() - state.instsAt < 6 * 3600 * 1000;
    if (fresh && !force) return state.insts;
    try {
      var raw = localStorage.getItem('okxls-instruments-v1');
      if (raw && !force) {
        var p = JSON.parse(raw);
        if (p && p.t && Date.now() - p.t < 6 * 3600 * 1000 && p.v && p.v.length) {
          state.insts = p.v; state.instsAt = p.t;
          return state.insts;
        }
      }
    } catch (e) { /* private mode */ }

    var rows = await api('/api/v5/public/instruments?instType=SPOT', B.instruments, 3600 * 1000);
    state.insts = rows.filter(function (r) { return r.state === 'live'; }).map(function (r) {
      return {
        instId: r.instId,
        base: r.baseCcy,
        quote: r.quoteCcy,
        stock: r.instCategory === '3',   // tokenized stocks (XAAPL-USDT ...)
        tickSz: n(r.tickSz)
      };
    });
    state.instsAt = Date.now();
    try { localStorage.setItem('okxls-instruments-v1', JSON.stringify({ t: state.instsAt, v: state.insts })); } catch (e) {}
    return state.insts;
  }

  // USDT perpetual swaps, straight from OKX's own instrument list. The link
  // between a spot pair and its perp is the perp's `uly` field (e.g. the swap
  // DOGE-USDT-SWAP has uly "DOGE-USDT"), so nothing here is string guessing.
  // `ctVal` is how much base currency one contract carries, which is what turns
  // a swap's contract sizes into real notional.
  async function loadSwaps(force) {
    if (state.swapList.length && Date.now() - state.swapsAt < 6 * 3600 * 1000 && !force) return state.swaps;
    try {
      var cached = localStorage.getItem('okxls-swaps-v3');
      if (cached && !force) {
        var p = JSON.parse(cached);
        if (p && p.t && Date.now() - p.t < 6 * 3600 * 1000 && p.list) {
          state.swapList = p.list;
          state.swaps = new Map(p.map);
          state.swapByBase = new Map(p.byBase || []);
          state.swapsAt = p.t;
          return state.swaps;
        }
      }
    } catch (e) { /* private mode */ }

    var rows = await api('/api/v5/public/instruments?instType=SWAP', B.instruments, 3600 * 1000);
    var m = new Map(), byBase = new Map(), list = [];
    rows.forEach(function (r) {
      if (r.state !== 'live' || r.settleCcy !== 'USDT' || !r.uly) return;
      if (!m.has(r.uly)) m.set(r.uly, r.instId);
      if (r.ctValCcy && !byBase.has(r.ctValCcy)) byBase.set(r.ctValCcy, r.instId);
      list.push({
        instId: r.instId,
        base: r.ctValCcy,
        quote: 'USDT',
        stock: false,
        kind: 'swap',
        mult: n(r.ctVal) || 1,
        tickSz: n(r.tickSz)
      });
    });
    state.swaps = m;
    state.swapByBase = byBase;
    state.swapList = list;
    state.swapsAt = Date.now();
    try {
      localStorage.setItem('okxls-swaps-v3', JSON.stringify({
        t: state.swapsAt,
        map: Array.from(m.entries()),
        byBase: Array.from(byBase.entries()),
        list: list
      }));
    } catch (e) {}
    return m;
  }

  async function loadTickers() {
    if (state.tickerMap.size && Date.now() - state.tickersAt < 10000) return state.tickerMap;
    var both = await Promise.all([
      api('/api/v5/market/tickers?instType=SPOT', B.tickers, 8000),
      api('/api/v5/market/tickers?instType=SWAP', B.tickers, 8000)
    ]);
    var m = new Map();
    both[0].forEach(function (r) { m.set(r.instId, r); });
    both[1].forEach(function (r) { m.set(r.instId, r); });
    state.tickerMap = m;
    state.tickersAt = Date.now();
    return m;
  }

  // ------------------------------------------------------------- universe
  // SPOT tickers report 24h volume in the quote currency, SWAP tickers in the
  // base currency (contracts x ctVal), so a swap needs the price to compare.
  function vol24q(inst, tk) {
    if (!tk) return 0;
    var v = n(tk.volCcy24h);
    if (inst && inst.kind === 'swap') return v * (n(tk.last) || 0);
    return v;
  }

  // Stablecoin against stablecoin is not a pressure signal, it is a peg.
  var STABLES = ['USDC', 'USDT', 'DAI', 'TUSD', 'USDP', 'PYUSD', 'RLUSD', 'USDG', 'EURT', 'AEUR', 'EUR', 'BRZ'];
  function isPeg(base, quote) {
    return STABLES.indexOf(base) >= 0 && (quote === 'USDT' || STABLES.indexOf(quote) >= 0);
  }

  function pickUniverse() {
    var t = state.tickerMap;
    var stocks = state.insts.filter(function (i) { return i.stock && i.quote === 'USDT'; });

    if (state.universe === 'manual') {
      var byId = new Map();
      state.swapList.forEach(function (i) { byId.set(i.instId, i); });
      state.insts.forEach(function (i) { byId.set(i.instId, i); });
      var wanted = (state.manual || '').split(/[,\s]+/).filter(Boolean).map(function (x) {
        x = x.trim().toUpperCase();
        return x.indexOf('-') > 0 ? x : x + '-USDT-SWAP';
      });
      var out = [];
      wanted.forEach(function (id) {
        var inst = byId.get(id) || byId.get(id.replace('-SWAP', ''));
        if (inst && out.indexOf(inst) < 0 && t.has(inst.instId)) out.push(inst);
      });
      return out.slice(0, state.maxSymbols);
    }

    var pool;
    if (state.universe === 'stocks') pool = stocks;
    else if (state.universe === 'all') pool = state.swapList.concat(stocks);
    else pool = state.swapList;                       // 'swap' is the default

    pool = pool.filter(function (i) {
      var tk = t.get(i.instId);
      if (!tk || vol24q(i, tk) <= 0) return false;
      if (i.kind === 'swap') return !isPeg(i.base, i.quote);
      return true;
    });

    if (state.minVol > 0) pool = pool.filter(function (i) { return vol24q(i, t.get(i.instId)) >= state.minVol; });
    pool.sort(function (a, b) { return vol24q(b, t.get(b.instId)) - vol24q(a, t.get(a.instId)); });
    return pool.slice(0, state.maxSymbols);
  }

  // A spot pair's perp is its own `uly` link. Tokenized stocks are the one
  // case OKX does not link: the spot XNVDA-USDT has no swap of its own, but the
  // exchange lists NVDA-USDT-SWAP separately. So for an X-prefixed stock token
  // we drop the X and look for a live swap with that exact ticker; if there is
  // none the row stays spot rather than pointing at a contract that is not listed.
  function resolveSwap(inst) {
    if (inst.kind === 'swap') return inst.instId;
    var direct = state.swaps.get(inst.instId);
    if (direct) return direct;
    if (inst.stock && inst.base && inst.base.charAt(0) === 'X') {
      return state.swapByBase.get(inst.base.slice(1)) || null;
    }
    return null;
  }

  // ---------------------------------------------------------------- analysis
  function closeAt(candles, ts) {
    var best = 0;
    for (var i = 0; i < candles.length; i++) {
      if (candles[i].ts <= ts) best = candles[i].c;
      else break;
    }
    return best || (candles.length ? candles[0].c : 0);
  }

  function bucketPrints(list, sizeMs) {
    var out = [], idx = new Map();
    list.forEach(function (t) {
      var key = Math.floor(t.ts / sizeMs) * sizeMs;
      var b = idx.get(key);
      if (!b) { b = { ts: key, buy: 0, sell: 0 }; idx.set(key, b); out.push(b); }
      var q = t.px * t.sz;
      if (t.side === 'buy') b.buy += q; else b.sell += q;
    });
    return out.slice(-30);
  }

  // market/trades caps at 500 prints. When a real minute window is asked for,
  // page back with market/history-trades (100 per page, capped) so liquid pairs
  // get more than a couple of minutes of flow. Every page is a real request, so
  // the cap keeps a 24-symbol scan inside the rate budget.
  async function extendTrades(id, base, cutTs) {
    var all = base.slice();
    var oldest = base.length ? n(base[base.length - 1].ts) : Date.now();
    var pages = 0, maxPages = 4;
    while (pages < maxPages && oldest > cutTs) {
      var rows;
      try {
        rows = await api('/api/v5/market/history-trades?instId=' + encodeURIComponent(id) +
          '&type=2&after=' + oldest + '&limit=100', B.history, 0);
      } catch (e) { break; }
      if (!rows || !rows.length) break;
      all = all.concat(rows);
      var next = n(rows[rows.length - 1].ts);
      if (!next || next >= oldest) break;
      oldest = next;
      pages++;
    }
    if (cache.size > 600) cache.clear();
    return all;
  }

  async function analyze(inst, tk, windowMin) {
    var id = inst.instId;
    var now = Date.now();
    var cut = now - windowMin * 60000;

    var out = await Promise.all([
      api('/api/v5/market/candles?instId=' + encodeURIComponent(id) + '&bar=1m&limit=61', B.candles, 15000),
      api('/api/v5/market/books?instId=' + encodeURIComponent(id) + '&sz=20', B.books, 5000),
      api('/api/v5/market/trades?instId=' + encodeURIComponent(id) + '&limit=500', B.trades, 8000)
    ]);

    var candles = (out[0] || []).map(function (r) {
      return { ts: n(r[0]), o: n(r[1]), c: n(r[4]) };
    }).sort(function (a, b) { return a.ts - b.ts; });

    var book = (out[1] || [])[0] || { bids: [], asks: [] };
    var trades = out[2] || [];

    if (windowMin > 0) trades = await extendTrades(id, trades, cut);

    var refPx = n(tk && tk.last) || (candles.length ? candles[candles.length - 1].c : 0);
    if (!refPx) throw new Error('مفيش سعر');

    // taker flow, from real prints, oldest first. On a swap sz is in contracts,
    // so ctVal turns it into base currency before it becomes notional.
    var mult = inst.mult || 1;
    var printsAsc = trades.map(function (t) {
      return { px: n(t.px), sz: n(t.sz), side: t.side, ts: n(t.ts), q: n(t.px) * n(t.sz) * mult };
    }).filter(function (t) { return t.px > 0 && t.ts > 0; })
      .sort(function (a, b) { return a.ts - b.ts; });

    var buyQ = 0, sellQ = 0;
    printsAsc.forEach(function (t) {
      if (t.side === 'buy') buyQ += t.q; else sellQ += t.q;
    });
    var volQ = buyQ + sellQ;
    var deltaQ = buyQ - sellQ;
    var dr = volQ > 0 ? deltaQ / volQ : 0;

    var startTs = printsAsc.length ? printsAsc[0].ts : now - 60000;
    var endPx = printsAsc.length ? printsAsc[printsAsc.length - 1].px : refPx;
    var basePx = closeAt(candles, startTs) || endPx;
    var lastClose = refPx || endPx;
    var pc = basePx ? (endPx - basePx) / basePx * 100 : 0;

    var spanMin = printsAsc.length ? (printsAsc[printsAsc.length - 1].ts - startTs) / 60000 : 0;
    var buckets = bucketPrints(printsAsc, spanMin > 20 ? 300000 : 60000);
    var covered = spanMin;

    // order book depth, top 20 levels
    var bidQ = 0, askQ = 0;
    var bkMult = inst.mult || 1;
    (book.bids || []).forEach(function (l) { bidQ += n(l[0]) * n(l[1]) * bkMult; });
    (book.asks || []).forEach(function (l) { askQ += n(l[0]) * n(l[1]) * bkMult; });
    var depthQ = bidQ + askQ;
    var imb = depthQ > 0 ? (bidQ - askQ) / depthQ : 0;
    var bestBid = book.bids && book.bids.length ? n(book.bids[0][0]) : 0;
    var bestAsk = book.asks && book.asks.length ? n(book.asks[0][0]) : 0;
    var spreadPct = bestBid && bestAsk ? (bestAsk - bestBid) / ((bestAsk + bestBid) / 2) * 100 : 0;

    // largest recent prints
    var recent = printsAsc.slice(-200);
    var prints = recent.slice().reverse();
    var top = recent.slice().sort(function (a, b) { return b.q - a.q; }).slice(0, 3);
    var lastTradeAge = prints.length ? (now - prints[0].ts) / 1000 : Infinity;

    // ------------------------------------------------------------- scoring
    var effWin = windowMin > 0 ? windowMin : Math.max(5, spanMin);
    var wScale = Math.sqrt(effWin / 15);
    var pcRef = 0.7 * wScale;
    var pcN = clamp(Math.abs(pc) / pcRef, 0, 1);
    var flowN = clamp(Math.abs(dr) / 0.15, 0, 1);
    var imbN = clamp(Math.abs(imb) / 0.4, 0, 1);
    var pcMin = 0.15 * wScale;
    var opp = Math.abs(pc) >= pcMin && ((pc < 0 && dr > 0) || (pc > 0 && dr < 0));
    var aligned = Math.sign(imb) === Math.sign(dr) && Math.abs(imb) > 0.05 && dr !== 0;
    var liqN = clamp(Math.log10(1 + volQ) / Math.log10(1 + 100000), 0, 1);
    var divFactor = opp ? 1 : 0.35;
    var alignFactor = aligned ? 1 : 0.6;
    var score = 100 * Math.pow(flowN, 0.6) * (0.35 + 0.65 * imbN) * alignFactor * divFactor * (0.45 + 0.55 * liqN);

    var shortCover = spanMin > 0 && spanMin < 0.33;   // under ~20 seconds of tape
    var thin = volQ < 500 || (isFinite(lastTradeAge) && lastTradeAge > 900) || spanMin > 120;
    if (thin || shortCover) score *= 0.75;

    return {
      instId: id,
      base: inst.base,
      stock: inst.stock,
      swap: inst.kind === 'swap' ? inst.instId : (inst.swap || null),
      kind: inst.kind || 'spot',
      mult: inst.mult || 1,
      px: lastClose || refPx,
      pc: pc,
      dr: dr,
      deltaQ: deltaQ,
      buyQ: buyQ,
      sellQ: sellQ,
      volQ: volQ,
      buyShare: volQ > 0 ? buyQ / volQ : 0.5,
      imb: imb,
      bidQ: bidQ,
      askQ: askQ,
      spreadPct: spreadPct,
      score: Math.round(score),
      opp: opp,
      aligned: aligned,
      side: dr > 0 ? 'buy' : (dr < 0 ? 'sell' : 'flat'),
      prints: top,
      printCount: prints.length,
      lastTradeAge: lastTradeAge,
      buckets: buckets,
      coveredMin: covered,
      shortCover: shortCover,
      thin: thin,
      vol24: vol24q(inst, tk),
      refPx: refPx
    };
  }

  function labelOf(r) {
    if (r.opp && r.dr > 0) return { t: 'تجميع', cls: 'bull', d: 'السعر نازل والشراء بيزيد' };
    if (r.opp && r.dr < 0) return { t: 'تصريف', cls: 'bear', d: 'السعر طالع والبيع بيزيد' };
    if (r.dr > 0.03) return { t: 'ضغط شراء', cls: 'bull', d: 'التدفق مع اتجاه السعر' };
    if (r.dr < -0.03) return { t: 'ضغط بيع', cls: 'bear', d: 'التدفق مع اتجاه السعر' };
    return { t: 'محايد', cls: 'flat', d: 'مفيش تدفق واضح' };
  }

  // ------------------------------------------------------------------- pool
  async function pool(items, limit, worker) {
    var i = 0;
    var runners = [];
    for (var k = 0; k < Math.min(limit, items.length); k++) {
      runners.push((async function () {
        for (;;) {
          if (state.stop) return;
          var idx = i++;
          if (idx >= items.length) return;
          await worker(items[idx]);
        }
      })());
    }
    await Promise.all(runners);
  }

  // ------------------------------------------------------------------- scan
  async function scan() {
    if (state.scanning) return;
    state.scanning = true;
    state.stop = false;
    state.results = [];
    state.done = 0;
    state.total = 0;
    state.requests = 0;
    state.errors = 0;
    state.startedAt = Date.now();
    setStatus('بجيب قايمة الأدوات والأسعار…', 0);
    $('#scanBtn').disabled = true;
    $('#stopBtn').style.display = '';
    $('#summary').textContent = '';
    render();

    try {
      var insts = await loadInstruments(false);
      var tmap = await loadTickers();
      if (!insts.length) throw new Error('OKX رجّع قايمة أدوات فاضية');
      try { await loadSwaps(false); } catch (e) { /* swaps are a label, not a blocker */ }

      var universe = pickUniverse();
      universe.forEach(function (i) { i.swap = resolveSwap(i); });
      if (!universe.length) {
        state.scanning = false;
        $('#scanBtn').disabled = false;
        $('#stopBtn').style.display = 'none';
        setStatus('مفيش أدوات مطابقة للفلتر. جرّب تقلل «أقل حجم» أو تغيّر النوع.', 0);
        return;
      }

      state.total = universe.length;
      render();

      await pool(universe, CONCURRENCY, async function (inst) {
        try {
          var r = await analyze(inst, tmap.get(inst.instId), state.windowMin);
          state.results.push(r);
        } catch (e) {
          state.errors++;
          state.results.push({ instId: inst.instId, error: true, msg: (e && e.message) || 'فشل' });
        }
        state.done++;
        scheduleRender();
        setStatus('بتمسح ' + state.done + ' من ' + state.total + '…', state.done / state.total);
      });

      render();
      var secs = ((Date.now() - state.startedAt) / 1000).toFixed(1);
      setStatus(
        (state.stop ? 'اتوقف عند ' : 'خلص في ') + secs + ' ث — ' + state.results.filter(function (r) { return !r.error; }).length +
        ' أداة، ' + state.requests + ' طلب لـ OKX' + (state.errors ? '، ' + state.errors + ' فشل' : ''),
        1
      );
    } catch (e) {
      setStatus('حصل خطأ: ' + ((e && e.message) || e), 0);
    } finally {
      state.scanning = false;
      $('#scanBtn').disabled = false;
      $('#stopBtn').style.display = 'none';
    }
  }

  // ---------------------------------------------------------------- render
  var renderTimer = null;
  function scheduleRender() {
    if (renderTimer) return;
    renderTimer = setTimeout(function () { renderTimer = null; render(); }, 250);
  }

  function setStatus(txt, frac) {
    $('#status').textContent = txt;
    if (typeof frac === 'number') $('#progress').style.width = Math.round(frac * 100) + '%';
  }

  function renderSummary() {
    var box = $('#summary');
    box.textContent = '';
    var ok = state.results.filter(function (r) { return !r.error; });
    if (!ok.length) return;

    var best = ok.slice().sort(function (a, b) { return b.score - a.score; })[0];
    var buySide = ok.filter(function (r) { return r.dr > 0; }).length;

    function item(label, value) {
      var d = el('div');
      d.appendChild(document.createTextNode(label + ' '));
      d.appendChild(el('b', null, value));
      return d;
    }
    box.appendChild(item('اتمسح', String(ok.length) + ' أداة'));
    box.appendChild(item('النافذة', state.windowMin ? state.windowMin + ' د' : 'أحدث 500 صفقة'));
    if (best) box.appendChild(item('أقوى إشارة', best.instId + ' (' + best.score + ')'));
    box.appendChild(item('تدفق شراء', buySide + ' / ' + ok.length));
    box.appendChild(item('آخر تحديث', new Date().toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit' })));
  }

  function bucketChart(buckets) {
    var wrap = el('div', 'buckets');
    var max = 0;
    buckets.forEach(function (b) { max = Math.max(max, b.buy, b.sell); });
    if (!max) max = 1;
    var refPx = 1;
    buckets.forEach(function (b) {
      var col = el('div', 'b');
      var buyH = Math.max(1, Math.round((b.buy / max) * 40));
      var sellH = Math.max(1, Math.round((b.sell / max) * 40));
      var buy = el('i', 'buy'); buy.style.height = buyH + 'px';
      var sell = el('i', 'sell'); sell.style.height = sellH + 'px';
      col.appendChild(buy);
      col.appendChild(sell);
      var t = new Date(b.ts);
      col.appendChild(el('em', null, String(t.getHours()).padStart(2, '0') + ':' + String(t.getMinutes()).padStart(2, '0')));
      wrap.appendChild(col);
    });
    return wrap;
  }

  function detail(r) {
    var d = el('div', 'detail');

    d.appendChild(el('h4', null, 'تقسيم الفترات (فوق شراء / تحت بيع)'));
    d.appendChild(bucketChart(r.buckets));

    var kv = el('div', 'kv');
    function row(k, v, cls) {
      var x = el('div');
      x.appendChild(el('span', null, k));
      x.appendChild(el('b', cls || null, v));
      kv.appendChild(x);
    }
    row('شراء (دولار)', fmtNum(r.buyQ));
    row('بيع (دولار)', fmtNum(r.sellQ));
    row('الصافي', (r.deltaQ >= 0 ? '+' : '') + fmtNum(r.deltaQ));
    row('نسبة الصافي', (r.dr * 100).toFixed(1) + '%');
    row('طلبات (20 مستوى)', fmtNum(r.bidQ));
    row('عروض (20 مستوى)', fmtNum(r.askQ));
    row('صافي العمق', (r.imb >= 0 ? '+' : '') + (r.imb * 100).toFixed(1) + '% ' + (r.imb >= 0 ? 'لصالح الشراء' : 'لصالح البيع'));
    row('السبريد', r.spreadPct.toFixed(2) + '%');
    row('حجم 24 ساعة', fmtNum(r.vol24) + ' USDT');
    row('تغطية التدفق', r.coveredMin ? Math.round(r.coveredMin) + ' د' : '—');
    d.appendChild(kv);

    if (r.prints.length) {
      d.appendChild(el('h4', null, 'أكبر الصفقات الأخيرة'));
      var p = el('div', 'prints');
      r.prints.forEach(function (t) {
        var line = el('div');
        var left = el('span', t.side === 'buy' ? 'side-buy' : 'side-sell',
          (t.side === 'buy' ? 'شراء ' : 'بيع ') + fmtNum(t.q) + ' USDT');
        var right = el('span', null, fmtPx(t.px) + ' × ' + fmtNum(t.sz) + ' · قبل ' + fmtAge((Date.now() - t.ts) / 1000));
        line.appendChild(left); line.appendChild(right);
        p.appendChild(line);
      });
      d.appendChild(p);
    }

    if (r.thin) d.appendChild(el('div', 'note', 'بيانات ضعيفة: الصفقات قليلة أو قديمة أو التغطية طويلة، خد الأرقام كإشارة مش كحقيقة.'));
    else if (r.shortCover) d.appendChild(el('div', 'note', 'التغطية قصيرة: آخر 500 صفقة هنا بتغطي ثواني بس لأن السوق سريع. ده تدفق لحظي، مش صورة على ربع ساعة.'));
    return d;
  }

  function rowEl(r) {
    var row = el('article', 'row');
    if (r.error) {
      row.classList.add('err');
      var t = el('div', 'top');
      t.appendChild(el('div', 'sym', r.instId));
      row.appendChild(t);
      row.appendChild(el('div', 'meta', 'مقدرتش أجيب بيانات: ' + r.msg));
      return row;
    }

    if (state.open[r.instId]) row.classList.add('open');
    row.addEventListener('click', function () {
      if (state.open[r.instId]) delete state.open[r.instId]; else state.open[r.instId] = true;
      row.classList.toggle('open');
    });

    var lab = labelOf(r);

    var top = el('div', 'top');
    var sym = el('div', 'sym', r.instId);
    var chips = el('span', 'chips');
    chips.appendChild(el('span', 'chip ' + lab.cls, lab.t));
    if (r.kind === 'swap') chips.appendChild(el('span', 'chip', 'سواب دائم'));
    if (r.stock) chips.appendChild(el('span', 'chip', 'سهم'));
    if (r.thin) chips.appendChild(el('span', 'chip warn', 'بيانات ضعيفة'));
    else if (r.shortCover) chips.appendChild(el('span', 'chip warn', 'تغطية قصيرة'));
    if (r.opp) chips.appendChild(el('span', 'chip ' + (r.dr > 0 ? 'bull' : 'bear'), r.dr > 0 ? 'ضغط شراء' : 'ضغط بيع'));
    sym.appendChild(chips);
    top.appendChild(sym);

    var sc = el('div', 'score');
    sc.appendChild(el('b', null, String(r.score)));
    sc.appendChild(el('span', null, 'سكور'));
    top.appendChild(sc);
    row.appendChild(top);

    var swapLine = el('div', 'swap');
    if (r.kind === 'swap') {
      swapLine.style.display = 'none';
    } else if (r.swap) {
      swapLine.appendChild(el('span', 'chip', 'سواب'));
      var b2 = document.createElement('bdi');
      b2.textContent = r.swap;
      swapLine.appendChild(b2);
    } else {
      swapLine.appendChild(el('span', 'chip warn', 'مفيش سواب'));
      var b3 = document.createElement('bdi');
      b3.textContent = 'سبوت فقط';
      b3.style.color = 'var(--tx3)';
      swapLine.appendChild(b3);
    }
    row.appendChild(swapLine);

    var mid = el('div', 'mid');
    mid.appendChild(el('span', 'px', fmtPx(r.px)));
    var cls = r.pc > 0.02 ? 'up' : (r.pc < -0.02 ? 'down' : 'flat');
    mid.appendChild(el('span', 'chg ' + cls, (r.pc >= 0 ? '+' : '') + r.pc.toFixed(2) + '%'));
    mid.appendChild(el('span', 'meta', 'تغطية ' + (r.coveredMin < 1 ? Math.round(r.coveredMin * 60) + ' ث' : r.coveredMin.toFixed(1) + ' د') + ' · حجم 24س ' + fmtNum(r.vol24)));
    row.appendChild(mid);

    var m = el('div', 'metrics');

    var f = el('div', 'm');
    f.appendChild(el('label', null, 'تدفق (CVD)'));
    f.appendChild(el('b', r.deltaQ >= 0 ? 'buy' : 'sell', (r.deltaQ >= 0 ? '+' : '') + fmtNum(r.deltaQ)));
    f.appendChild(el('span', null, (r.dr * 100).toFixed(1) + '% من الحجم'));
    m.appendChild(f);

    var dep = el('div', 'm');
    dep.appendChild(el('label', null, 'العمق'));
    var bar = el('div', 'dbar');
    var fill = el('i');
    fill.style.width = Math.round(clamp(r.buyShare, 0, 1) * 100) + '%';
    bar.appendChild(fill);
    dep.appendChild(bar);
    dep.appendChild(el('span', null, Math.round(r.buyShare * 100) + '% شراء / ' + Math.round((1 - r.buyShare) * 100) + '% بيع'));
    m.appendChild(dep);

    var pr = el('div', 'm');
    pr.appendChild(el('label', null, 'أكبر صفقة'));
    if (r.prints.length) {
      var p0 = r.prints[0];
      pr.appendChild(el('b', p0.side === 'buy' ? 'buy' : 'sell', (p0.side === 'buy' ? 'شراء ' : 'بيع ') + fmtNum(p0.q)));
      pr.appendChild(el('span', null, 'قبل ' + fmtAge((Date.now() - p0.ts) / 1000)));
    } else {
      pr.appendChild(el('b', null, '—'));
      pr.appendChild(el('span', null, 'مفيش صفقات'));
    }
    m.appendChild(pr);

    row.appendChild(m);
    row.appendChild(detail(r));
    return row;
  }

  // ------------------------------------------------------------- copy list
  function rankedOk() {
    return state.results.filter(function (r) { return !r.error; })
      .slice().sort(function (a, b) { return b.score - a.score; });
  }

  function syncCopyRow() {
    $('#copyRow').style.display = rankedOk().length ? '' : 'none';
  }

  async function copyText(text) {
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
        return true;
      }
    } catch (e) { /* fall back below */ }
    try {
      var ta = document.createElement('textarea');
      ta.value = text;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.top = '-1000px';
      document.body.appendChild(ta);
      ta.select();
      ta.setSelectionRange(0, text.length);
      var ok = document.execCommand('copy');
      document.body.removeChild(ta);
      return ok;
    } catch (e) { return false; }
  }

  var copyTimer = null;
  async function copySymbols() {
    var list = rankedOk().map(function (r) { return r.swap || r.instId; });
    if (!list.length) return;
    var btn = $('#copyBtn'), hint = $('#copyHint');
    var text = list.join(',');
    var ok = await copyText(text);
    clearTimeout(copyTimer);
    if (ok) {
      btn.classList.add('done');
      btn.textContent = '✓ اتنسخ ' + list.length + ' رمز';
      hint.textContent = text.length > 64 ? text.slice(0, 64) + '…' : text;
      copyTimer = setTimeout(function () {
        btn.classList.remove('done');
        btn.textContent = '⧉ انسخ الرموز';
        hint.textContent = 'قايمة السواب بترتيب النتيجة — والسبوت للأدوات اللي ملهاش سواب';
      }, 2400);
    } else {
      hint.textContent = 'المتصفح رفض النسخ. علّم على النص ده وانسخه بإيدك: ' + text.slice(0, 90);
    }
  }

  function render() {
    var box = $('#rows');
    var rows = state.results.slice();

    if (!rows.length) {
      box.textContent = '';
      box.appendChild(el('div', 'empty', state.scanning ? 'بتمسح…' : 'مفيش نتايج لسه. اضغط «ابدأ السكان».'));
      renderSummary();
      syncCopyRow();
      return;
    }

    var ok = rows.filter(function (r) { return !r.error; }).sort(function (a, b) { return b.score - a.score; });
    var bad = rows.filter(function (r) { return r.error; });
    var ordered = ok.concat(bad);

    box.textContent = '';
    var frag = document.createDocumentFragment();
    ordered.forEach(function (r) { frag.appendChild(rowEl(r)); });
    box.appendChild(frag);
    renderSummary();
    syncCopyRow();
  }

  // ------------------------------------------------------------------ theme
  var THEMES = ['black', 'dark', 'light'];

  function applyTheme(name) {
    if (THEMES.indexOf(name) < 0) name = 'dark';
    document.documentElement.setAttribute('data-theme', name);
    document.querySelectorAll('.themes button').forEach(function (b) {
      b.setAttribute('aria-pressed', String(b.getAttribute('data-theme') === name));
    });
    try { localStorage.setItem('okxls-theme', name); } catch (e) {}
  }

  function initTheme() {
    var saved = null;
    try { saved = localStorage.getItem('okxls-theme'); } catch (e) {}
    applyTheme(saved || 'dark');
    document.querySelectorAll('.themes button').forEach(function (b) {
      b.addEventListener('click', function () { applyTheme(b.getAttribute('data-theme')); });
    });
  }

  // ------------------------------------------------------------------ wiring
  function initControls() {
    function seg(sel, key, parse) {
      var box = $(sel);
      box.querySelectorAll('button').forEach(function (b) {
        b.addEventListener('click', function () {
          box.querySelectorAll('button').forEach(function (x) { x.setAttribute('aria-pressed', 'false'); });
          b.setAttribute('aria-pressed', 'true');
          state[key] = parse ? parse(b.getAttribute('data-v')) : b.getAttribute('data-v');
          if (key === 'universe') $('#manualRow').style.display = state.universe === 'manual' ? '' : 'none';
          if (!state.scanning) render();
        });
      });
    }
    seg('#universe', 'universe');
    seg('#window', 'windowMin', function (v) { return Number(v); });

    $('#maxSymbols').addEventListener('change', function (e) { state.maxSymbols = Number(e.target.value); });
    $('#minVol').addEventListener('change', function (e) { state.minVol = Number(e.target.value); });
    $('#manualInput').addEventListener('input', function (e) { state.manual = e.target.value; });

    $('#copyBtn').addEventListener('click', function () { copySymbols(); });
    $('#scanBtn').addEventListener('click', function () { scan(); });
    $('#stopBtn').addEventListener('click', function () { state.stop = true; setStatus('بوقف بعد اللي في إيده…', state.done / (state.total || 1)); });
  }

  document.addEventListener('DOMContentLoaded', function () {
    initTheme();
    initControls();
    // warm the instrument list so the first scan is fast
    loadInstruments(false).catch(function () {});
  });
})();
