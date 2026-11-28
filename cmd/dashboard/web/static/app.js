(() => {
  const MAX_POINTS = 300;
  const SYMBOL_COLORS = {
    BTCUSDT: "#f59e0b",
    ETHUSDT: "#38bdf8",
    SOLUSDT: "#a855f7",
  };

  let activeSymbol = "ALL";
  const priceHistory = {}; // symbol -> [[ts, price], ...]
  const latestTicks = {};  // symbol -> price
  const pnlHistory = [];   // [{time, realized, unrealized, total}]

  const sseDot = document.getElementById("sse-dot");
  const chartStatus = document.getElementById("chart-status");
  const tickerStrip = document.getElementById("ticker-strip");

  // Track HTMX SSE connection state on the shell element.
  document.body.addEventListener("htmx:sseOpen", () => {
    sseDot?.classList.add("live");
  });
  document.body.addEventListener("htmx:sseError", () => {
    sseDot?.classList.remove("live");
  });

  function initCharts() {
    if (typeof echarts === "undefined") {
      if (chartStatus) chartStatus.textContent = "Charts: ECharts CDN unavailable";
      return;
    }

    const priceChart = echarts.init(document.getElementById("price-chart"));
    const pnlChart = echarts.init(document.getElementById("pnl-chart"));

    function renderPriceChart() {
      const symbols = Object.keys(priceHistory).sort();
      const series = [];

      if (activeSymbol === "ALL") {
        for (const sym of symbols) {
          const pts = priceHistory[sym] || [];
          if (pts.length === 0) continue;
          const base = pts[0][1] || 1;
          series.push({
            name: sym,
            type: "line",
            showSymbol: false,
            smooth: 0.15,
            lineStyle: { width: 2, color: SYMBOL_COLORS[sym] },
            itemStyle: { color: SYMBOL_COLORS[sym] },
            data: pts.map(([ts, px]) => [ts, Number((((px - base) / base) * 100).toFixed(3))]),
          });
        }
      } else {
        const pts = priceHistory[activeSymbol] || [];
        series.push({
          name: activeSymbol,
          type: "line",
          showSymbol: false,
          smooth: 0.15,
          lineStyle: { width: 2, color: SYMBOL_COLORS[activeSymbol] || "#38bdf8" },
          itemStyle: { color: SYMBOL_COLORS[activeSymbol] || "#38bdf8" },
          areaStyle: { opacity: 0.08 },
          data: pts,
        });
      }

      priceChart.setOption(
        {
          backgroundColor: "transparent",
          animation: false,
          tooltip: {
            trigger: "axis",
            backgroundColor: "#0b101b",
            borderColor: "#23304a",
            textStyle: { color: "#e6edf7", fontSize: 12 },
            valueFormatter: (v) =>
              activeSymbol === "ALL" ? `${Number(v).toFixed(3)}%` : `$${Number(v).toFixed(2)}`,
          },
          legend: {
            top: 0,
            textStyle: { color: "#8ea0bd", fontSize: 11 },
          },
          grid: { left: 56, right: 16, top: 34, bottom: 26 },
          xAxis: {
            type: "time",
            axisLine: { lineStyle: { color: "#23304a" } },
            axisLabel: { color: "#8ea0bd", fontSize: 11 },
            splitLine: { show: false },
          },
          yAxis: {
            type: "value",
            scale: true,
            axisLabel: {
              color: "#8ea0bd",
              fontSize: 11,
              formatter: (v) => (activeSymbol === "ALL" ? `${v.toFixed(2)}%` : `$${v.toFixed(2)}`),
            },
            splitLine: { lineStyle: { color: "rgba(35, 48, 74, 0.6)" } },
          },
          series,
        },
        true
      );
    }

    function renderPnLChart() {
      pnlChart.setOption(
        {
          backgroundColor: "transparent",
          animation: false,
          tooltip: {
            trigger: "axis",
            backgroundColor: "#0b101b",
            borderColor: "#23304a",
            textStyle: { color: "#e6edf7", fontSize: 12 },
            valueFormatter: (v) => `$${Number(v).toFixed(2)}`,
          },
          legend: {
            top: 0,
            textStyle: { color: "#8ea0bd", fontSize: 11 },
          },
          grid: { left: 56, right: 16, top: 34, bottom: 26 },
          xAxis: {
            type: "time",
            axisLine: { lineStyle: { color: "#23304a" } },
            axisLabel: { color: "#8ea0bd", fontSize: 11 },
            splitLine: { show: false },
          },
          yAxis: {
            type: "value",
            scale: true,
            axisLabel: {
              color: "#8ea0bd",
              fontSize: 11,
              formatter: (v) => `$${v.toFixed(2)}`,
            },
            splitLine: { lineStyle: { color: "rgba(35, 48, 74, 0.6)" } },
          },
          series: [
            {
              name: "Total PnL",
              type: "line",
              showSymbol: false,
              smooth: 0.15,
              lineStyle: { width: 2.2, color: "#38bdf8" },
              itemStyle: { color: "#38bdf8" },
              areaStyle: { opacity: 0.08 },
              data: pnlHistory.map((p) => [p.time, p.total_pnl]),
            },
            {
              name: "Realized",
              type: "line",
              showSymbol: false,
              smooth: 0.15,
              lineStyle: { width: 1.8, color: "#22c55e" },
              itemStyle: { color: "#22c55e" },
              data: pnlHistory.map((p) => [p.time, p.realized_pnl]),
            },
            {
              name: "Unrealized",
              type: "line",
              showSymbol: false,
              smooth: 0.15,
              lineStyle: { width: 1.6, type: "dashed", color: "#f59e0b" },
              itemStyle: { color: "#f59e0b" },
              data: pnlHistory.map((p) => [p.time, p.unrealized_pnl]),
            },
          ],
        },
        true
      );
    }

    function updateTickerStrip() {
      const syms = Object.keys(latestTicks).sort();
      if (syms.length === 0) return;
      tickerStrip.textContent = syms
        .map((s) => `${s}: $${Number(latestTicks[s]).toFixed(2)}`)
        .join("   |   ");
    }

    function pushPricePoint(pt) {
      if (!priceHistory[pt.symbol]) priceHistory[pt.symbol] = [];
      const arr = priceHistory[pt.symbol];
      arr.push([pt.time, pt.price]);
      if (arr.length > MAX_POINTS) arr.shift();
      latestTicks[pt.symbol] = pt.price;
    }

    function pushPnLPoint(pt) {
      pnlHistory.push(pt);
      if (pnlHistory.length > MAX_POINTS) pnlHistory.shift();
    }

    // Symbol selector buttons
    document.querySelectorAll("#symbol-selector .seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll("#symbol-selector .seg-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        activeSymbol = btn.dataset.symbol || "ALL";
        renderPriceChart();
      });
    });

    // Live chart SSE feed
    const src = new EventSource("/events/charts");
    src.onopen = () => {
      if (chartStatus) chartStatus.textContent = "Charts: live";
    };
    src.onerror = () => {
      if (chartStatus) chartStatus.textContent = "Charts: reconnecting...";
    };

    src.addEventListener("snapshot", (ev) => {
      const snap = JSON.parse(ev.data);
      for (const sym of Object.keys(priceHistory)) delete priceHistory[sym];
      pnlHistory.length = 0;

      if (snap.prices) {
        for (const [sym, pts] of Object.entries(snap.prices)) {
          for (const pt of pts) pushPricePoint(pt);
        }
      }
      if (Array.isArray(snap.pnl)) {
        for (const pt of snap.pnl) pushPnLPoint(pt);
      }
      updateTickerStrip();
      renderPriceChart();
      renderPnLChart();
    });

    src.addEventListener("tick", (ev) => {
      const pt = JSON.parse(ev.data);
      pushPricePoint(pt);
      updateTickerStrip();
      renderPriceChart();
    });

    src.addEventListener("pnl", (ev) => {
      const pt = JSON.parse(ev.data);
      pushPnLPoint(pt);
      renderPnLChart();
    });

    window.addEventListener("resize", () => {
      priceChart.resize();
      pnlChart.resize();
    });
  }

  window.addEventListener("DOMContentLoaded", initCharts);
})();
