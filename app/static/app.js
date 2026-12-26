/* AirWatch frontend — plain JavaScript, SSE streaming, SVG chart, accessible DOM updates */
(() => {
  "use strict";

  const SVG_NS = "http://www.w3.org/2000/svg";

  const state = {
    meta: null,
    stationId: "lab-north",
    windowSeconds: 60,
    rangeSeconds: 300,
    selectedMetric: "temperature",
    alertFilter: "active",
    tableMetricFilter: "",
    livePaused: false,
    simulatorRunning: true,
    summary: [],
    series: [],
    thresholds: new Map(),
    alerts: [],
    readings: [],
    eventSource: null,
    refreshTimer: null,
    hoveredIndex: null,
    lastUpdatedTs: null,
    announcedAlertIds: new Set(),
  };

  const els = {
    stationSelect: document.getElementById("station-select"),
    windowSelect: document.getElementById("window-select"),
    rangeSelect: document.getElementById("range-select"),
    connStatus: document.getElementById("connection-status"),
    connText: document.getElementById("connection-text"),
    toggleLiveBtn: document.getElementById("toggle-live-btn"),
    alertBanner: document.getElementById("alert-banner"),
    alertBannerTitle: document.getElementById("alert-banner-title"),
    alertBannerDetail: document.getElementById("alert-banner-detail"),
    alertBannerAck: document.getElementById("alert-banner-ack"),
    liveAnnouncer: document.getElementById("live-announcer"),
    metricsGrid: document.getElementById("metrics-grid"),
    lastUpdatedText: document.getElementById("last-updated-text"),
    chartHeading: document.getElementById("chart-heading"),
    chartSubtitle: document.getElementById("chart-subtitle"),
    chartReadout: document.getElementById("chart-readout"),
    chartSvg: document.getElementById("trend-chart"),
    chartEmpty: document.getElementById("chart-empty"),
    alertsList: document.getElementById("alerts-list"),
    alertFilterBtns: Array.from(document.querySelectorAll("[data-alert-filter]")),
    tabThresholds: document.getElementById("tab-thresholds"),
    tabIngest: document.getElementById("tab-ingest"),
    panelThresholds: document.getElementById("panel-thresholds"),
    panelIngest: document.getElementById("panel-ingest"),
    thresholdForm: document.getElementById("threshold-form"),
    threshMetric: document.getElementById("thresh-metric"),
    threshWarnHigh: document.getElementById("thresh-warn-high"),
    threshCritHigh: document.getElementById("thresh-crit-high"),
    threshWarnLow: document.getElementById("thresh-warn-low"),
    threshCritLow: document.getElementById("thresh-crit-low"),
    threshMode: document.getElementById("thresh-mode"),
    threshWindow: document.getElementById("thresh-window"),
    threshHysteresis: document.getElementById("thresh-hysteresis"),
    threshEnabled: document.getElementById("thresh-enabled"),
    thresholdFeedback: document.getElementById("threshold-feedback"),
    ingestForm: document.getElementById("ingest-form"),
    ingestStation: document.getElementById("ingest-station"),
    ingestMetric: document.getElementById("ingest-metric"),
    ingestUnit: document.getElementById("ingest-unit"),
    ingestValue: document.getElementById("ingest-value"),
    fillSpikeBtn: document.getElementById("fill-spike-btn"),
    ingestFeedback: document.getElementById("ingest-feedback"),
    tableMetricFilter: document.getElementById("table-metric-filter"),
    exportCsvLink: document.getElementById("export-csv-link"),
    readingsTbody: document.getElementById("readings-tbody"),
    simStatusText: document.getElementById("sim-status-text"),
    toggleSimBtn: document.getElementById("toggle-sim-btn"),
  };

  function el(tag, attrs = {}, text = null) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (v !== null && v !== undefined) node.setAttribute(k, String(v));
    }
    if (text !== null) node.textContent = text;
    return node;
  }

  function svgEl(tag, attrs = {}, text = null) {
    const node = document.createElementNS(SVG_NS, tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (v !== null && v !== undefined) node.setAttribute(k, String(v));
    }
    if (text !== null) node.textContent = text;
    return node;
  }

  function windowLabel(seconds) {
    const map = { 30: "30s", 60: "1m", 300: "5m", 900: "15m", 3600: "1h" };
    return map[seconds] || `${seconds}s`;
  }

  function getMetricSpec(key) {
    return state.meta?.metrics.find((m) => m.key === key) || { key, label: key, unit: "", decimals: 1 };
  }

  function formatNum(value, decimals = 1) {
    if (value === null || value === undefined || Number.isNaN(value)) return "—";
    return Number(value).toLocaleString(undefined, {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    });
  }

  function formatClock(unixSeconds) {
    if (!unixSeconds) return "—";
    return new Date(unixSeconds * 1000).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  }

  function formatRelative(unixSeconds) {
    if (!unixSeconds) return "No readings yet";
    const diff = Math.max(0, Math.round(Date.now() / 1000 - unixSeconds));
    if (diff < 2) return "Updated just now";
    if (diff < 60) return `Updated ${diff}s ago`;
    if (diff < 3600) return `Updated ${Math.floor(diff / 60)}m ago`;
    return `Updated at ${formatClock(unixSeconds)}`;
  }

  function statusMeta(status) {
    if (status === "critical") return { cls: "status-critical", symbol: "■", label: "Critical" };
    if (status === "warning") return { cls: "status-warning", symbol: "▲", label: "Warning" };
    if (status === "resolved") return { cls: "status-resolved", symbol: "✓", label: "Resolved" };
    return { cls: "status-normal", symbol: "●", label: "Normal" };
  }

  function trendText(trend) {
    if (trend === "rising") return "↑ Rising";
    if (trend === "falling") return "↓ Falling";
    if (trend === "steady") return "→ Steady";
    return "";
  }

  function createStatusBadge(status) {
    const info = statusMeta(status);
    const badge = el("span", { class: `status-badge ${info.cls}` });
    badge.appendChild(el("span", { "aria-hidden": "true" }, info.symbol));
    badge.appendChild(document.createTextNode(info.label));
    return badge;
  }

  async function apiJson(url, options = {}) {
    const resp = await fetch(url, {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      ...options,
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      const msg = Array.isArray(data.detail)
        ? data.detail.map((d) => d.msg || String(d)).join("; ")
        : data.detail || `Request failed (${resp.status})`;
      throw new Error(msg);
    }
    return data;
  }

  function setConnection(mode, label) {
    els.connStatus.className = `conn-status ${mode}`;
    els.connText.textContent = label;
  }

  function updateExportLink() {
    const params = new URLSearchParams({ station_id: state.stationId });
    if (state.tableMetricFilter) params.set("metric", state.tableMetricFilter);
    els.exportCsvLink.href = `/api/readings/export?${params.toString()}`;
  }

  function populateSelectors() {
    const stations = state.meta.stations;
    els.stationSelect.innerHTML = "";
    els.ingestStation.innerHTML = "";
    for (const s of stations) {
      els.stationSelect.appendChild(el("option", { value: s.id }, s.name));
      els.ingestStation.appendChild(el("option", { value: s.id }, s.name));
    }
    if (!stations.some((s) => s.id === state.stationId) && stations.length) {
      state.stationId = stations[0].id;
    }
    els.stationSelect.value = state.stationId;
    els.ingestStation.value = state.stationId;

    els.threshMetric.innerHTML = "";
    els.ingestMetric.innerHTML = "";
    els.tableMetricFilter.innerHTML = "";
    els.tableMetricFilter.appendChild(el("option", { value: "" }, "All metrics"));
    for (const m of state.meta.metrics) {
      els.threshMetric.appendChild(el("option", { value: m.key }, `${m.label} (${m.unit})`));
      els.ingestMetric.appendChild(el("option", { value: m.key }, `${m.label} (${m.unit})`));
      els.tableMetricFilter.appendChild(el("option", { value: m.key }, m.label));
    }
    els.threshMetric.value = state.selectedMetric;
    els.ingestMetric.value = state.selectedMetric;
    updateIngestUnit();
    updateExportLink();
  }

  function updateIngestUnit() {
    const spec = getMetricSpec(els.ingestMetric.value);
    els.ingestUnit.textContent = spec.unit ? `(${spec.unit})` : "";
  }

  function renderMetrics() {
    els.metricsGrid.innerHTML = "";
    let newestTs = null;
    for (const item of state.summary) {
      if (item.latest_timestamp && (!newestTs || item.latest_timestamp > newestTs)) {
        newestTs = item.latest_timestamp;
      }
      const btn = el("button", {
        type: "button",
        class: "metric-card",
        "data-metric": item.metric,
        "aria-pressed": String(item.metric === state.selectedMetric),
      });

      const top = el("div", { class: "metric-top" });
      top.appendChild(el("span", { class: "metric-name" }, item.label));
      top.appendChild(createStatusBadge(item.status));

      const valueRow = el("div", { class: "metric-value" });
      valueRow.appendChild(document.createTextNode(formatNum(item.latest_value, item.decimals)));
      valueRow.appendChild(el("span", { class: "metric-unit" }, item.unit));

      const wLabel = windowLabel(item.window_seconds);
      const rollingRow = el("div", { class: "metric-meta-row" });
      rollingRow.appendChild(
        el(
          "span",
          { class: "metric-rolling" },
          item.rolling_avg !== null
            ? `${wLabel} avg: ${formatNum(item.rolling_avg, item.decimals)} ${item.unit}`
            : `${wLabel} avg: —`
        )
      );
      const tLabel = trendText(item.trend);
      if (tLabel) {
        rollingRow.appendChild(el("span", { class: "metric-trend" }, tLabel));
      }

      const rangeParts = [];
      if (item.rolling_min !== null && item.rolling_max !== null) {
        rangeParts.push(
          `${formatNum(item.rolling_min, item.decimals)}–${formatNum(item.rolling_max, item.decimals)} ${item.unit}`
        );
      }
      rangeParts.push(`${item.sample_count} samples`);

      const rangeRow = el("div", { class: "metric-range" }, rangeParts.join(" · "));

      btn.append(top, valueRow, rollingRow, rangeRow);
      btn.addEventListener("click", () => {
        state.selectedMetric = item.metric;
        els.threshMetric.value = item.metric;
        els.ingestMetric.value = item.metric;
        updateIngestUnit();
        loadThresholdForm(item.metric);
        renderMetrics();
        refreshSeries();
      });
      els.metricsGrid.appendChild(btn);
    }
    state.lastUpdatedTs = newestTs;
    els.lastUpdatedText.textContent = formatRelative(newestTs);
  }

  function renderAlertBanner() {
    const unacked = state.alerts.filter((a) => a.status === "active" && !a.acknowledged_at);
    if (!unacked.length) {
      els.alertBanner.hidden = true;
      els.alertBanner.classList.remove("is-warning");
      els.alertBannerTitle.textContent = "";
      els.alertBannerDetail.textContent = "";
      delete els.alertBannerAck.dataset.alertId;
      return;
    }
    const primary = unacked.find((a) => a.severity === "critical") || unacked[0];
    els.alertBanner.hidden = false;
    els.alertBanner.classList.toggle("is-warning", primary.severity === "warning");
    els.alertBannerTitle.textContent =
      unacked.length === 1
        ? `${primary.severity === "critical" ? "Critical" : "Warning"} alert:`
        : `${unacked.length} unacknowledged alerts — latest:`;
    els.alertBannerDetail.textContent = primary.message;
    els.alertBannerAck.dataset.alertId = String(primary.id);
  }

  function renderAlerts() {
    renderAlertBanner();
    els.alertsList.innerHTML = "";
    const filtered = state.alerts.filter((a) =>
      state.alertFilter === "all" ? true : a.status === state.alertFilter
    );
    if (!filtered.length) {
      const msg =
        state.alertFilter === "active"
          ? "No active alerts."
          : state.alertFilter === "resolved"
          ? "No resolved alerts yet."
          : "No alerts recorded yet.";
      els.alertsList.appendChild(el("p", { class: "empty-state" }, msg));
      return;
    }

    for (const alert of filtered) {
      const row = el("article", {
        class: `alert-item ${
          alert.status === "active" ? `active-${alert.severity}` : ""
        }`.trim(),
      });

      const top = el("div", { class: "alert-item-top" });
      const left = el("div", { style: "display:flex;align-items:center;gap:0.45rem;flex-wrap:wrap;" });
      left.appendChild(createStatusBadge(alert.status === "resolved" ? "resolved" : alert.severity));
      left.appendChild(el("strong", { style: "font-size:0.85rem;" }, alert.station_name));
      top.appendChild(left);

      if (alert.status === "active" && !alert.acknowledged_at) {
        const ackBtn = el("button", { type: "button", class: "btn btn-sm btn-secondary" }, "Acknowledge");
        ackBtn.addEventListener("click", () => acknowledgeAlert(alert.id, ackBtn));
        top.appendChild(ackBtn);
      } else if (alert.acknowledged_at) {
        top.appendChild(el("span", { class: "meta-note" }, `Acked ${formatClock(alert.acknowledged_at)}`));
      }

      const msg = el("p", { class: "alert-message" }, alert.message);
      const timeBits = [`Triggered ${formatClock(alert.triggered_at)}`];
      if (alert.resolved_at) timeBits.push(`Resolved ${formatClock(alert.resolved_at)}`);
      else timeBits.push(`Latest ${formatNum(alert.latest_value, getMetricSpec(alert.metric).decimals)} ${alert.unit}`);

      const meta = el("div", { class: "alert-meta" }, timeBits.join(" · "));
      row.append(top, msg, meta);
      els.alertsList.appendChild(row);
    }
  }

  function renderTable() {
    els.readingsTbody.innerHTML = "";
    if (!state.readings.length) {
      const tr = el("tr");
      tr.appendChild(el("td", { colspan: "5", class: "empty-cell" }, "No readings found."));
      els.readingsTbody.appendChild(tr);
      return;
    }

    const stationMap = new Map(state.meta.stations.map((s) => [s.id, s.name]));
    for (const r of state.readings) {
      const spec = getMetricSpec(r.metric);
      const tr = el("tr");
      tr.appendChild(el("td", { class: "mono" }, formatClock(r.timestamp)));
      tr.appendChild(el("td", {}, stationMap.get(r.station_id) || r.station_id));
      tr.appendChild(el("td", {}, r.label || spec.label));
      tr.appendChild(el("td", { class: "num" }, formatNum(r.value, spec.decimals)));
      tr.appendChild(el("td", {}, r.unit || spec.unit));
      els.readingsTbody.appendChild(tr);
    }
  }

  function renderSimulatorStatus() {
    els.simStatusText.textContent = state.simulatorRunning
      ? "Simulator: running (feeding demo readings)"
      : "Simulator: paused";
    els.toggleSimBtn.textContent = state.simulatorRunning ? "Pause simulator" : "Start simulator";
  }

  function updateChartReadout(point, spec) {
    if (!point) {
      els.chartReadout.textContent = "Move over or focus the chart to inspect a specific reading.";
      return;
    }
    const statusInfo = statusMeta(point.status);
    els.chartReadout.textContent = `${formatClock(point.timestamp)}  |  Raw: ${formatNum(point.value, spec.decimals)} ${spec.unit}  |  ${windowLabel(state.windowSeconds)} avg: ${formatNum(point.rolling_avg, spec.decimals)} ${spec.unit}  |  Status: ${statusInfo.label}`;
  }

  function formatThresholdSummary(rule, spec) {
    if (!rule || !rule.enabled) return "Alerts paused";
    const parts = [];
    if (rule.warn_low !== null || rule.warn_high !== null) {
      const low = rule.warn_low !== null ? formatNum(rule.warn_low, spec.decimals) : null;
      const high = rule.warn_high !== null ? formatNum(rule.warn_high, spec.decimals) : null;
      if (low !== null && high !== null) parts.push(`Warn outside ${low}–${high}`);
      else if (high !== null) parts.push(`Warn ≥ ${high}`);
      else parts.push(`Warn ≤ ${low}`);
    }
    if (rule.crit_low !== null || rule.crit_high !== null) {
      const low = rule.crit_low !== null ? formatNum(rule.crit_low, spec.decimals) : null;
      const high = rule.crit_high !== null ? formatNum(rule.crit_high, spec.decimals) : null;
      if (low !== null && high !== null) parts.push(`Crit outside ${low}–${high}`);
      else if (high !== null) parts.push(`Crit ≥ ${high}`);
      else parts.push(`Crit ≤ ${low}`);
    }
    return parts.length ? `${parts.join(" · ")} ${spec.unit}` : "";
  }

  function renderChart() {
    const spec = getMetricSpec(state.selectedMetric);
    const rule = state.thresholds.get(state.selectedMetric);
    els.chartHeading.textContent = `${spec.label} trend (${spec.unit})`;
    const limitNote = formatThresholdSummary(rule, spec);
    els.chartSubtitle.textContent = [
      `Raw readings vs. ${windowLabel(state.windowSeconds)} rolling average`,
      limitNote,
    ]
      .filter(Boolean)
      .join(" · ");

    const svg = els.chartSvg;
    while (svg.firstChild) svg.removeChild(svg.firstChild);
    svg.appendChild(svgEl("title", { id: "chart-aria-title" }, `${spec.label} trend chart`));

    const points = state.series;
    if (!points.length) {
      els.chartEmpty.hidden = false;
      svg.style.display = "none";
      updateChartReadout(null, spec);
      return;
    }
    els.chartEmpty.hidden = true;
    svg.style.display = "block";

    const containerWidth = svg.parentElement?.clientWidth || 820;
    const width = Math.max(300, Math.round(containerWidth));
    const isNarrow = width < 520;
    const height = isNarrow ? 210 : 270;
    const pad = isNarrow
      ? { top: 18, right: 56, bottom: 28, left: 42 }
      : { top: 20, right: 72, bottom: 32, left: 56 };
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;

    const values = [];
    for (const p of points) {
      values.push(p.value, p.rolling_avg);
    }
    if (rule && rule.enabled) {
      for (const v of [rule.warn_high, rule.crit_high, rule.warn_low, rule.crit_low]) {
        if (v !== null && v !== undefined) {
          // Include threshold lines when reasonably close to data so the chart stays readable.
          const dMin = Math.min(...values);
          const dMax = Math.max(...values);
          const span = Math.max(dMax - dMin, spec.decimals === 0 ? 50 : 2);
          if (v >= dMin - span * 1.4 && v <= dMax + span * 1.4) values.push(v);
        }
      }
    }

    let yMin = Math.min(...values);
    let yMax = Math.max(...values);
    if (yMax === yMin) {
      const bump = Math.max(Math.abs(yMax) * 0.08, spec.decimals === 0 ? 10 : 1);
      yMin -= bump;
      yMax += bump;
    } else {
      const margin = (yMax - yMin) * 0.12;
      yMin -= margin;
      yMax += margin;
    }

    const xMin = points[0].timestamp;
    const xMax = points.length > 1 ? points[points.length - 1].timestamp : xMin + 1;
    const xScale = (ts) => pad.left + ((ts - xMin) / Math.max(1e-6, xMax - xMin)) * plotW;
    const yScale = (val) => pad.top + plotH - ((val - yMin) / Math.max(1e-6, yMax - yMin)) * plotH;

    // Horizontal gridlines & y-axis labels
    const ticks = isNarrow ? 3 : 4;
    for (let i = 0; i <= ticks; i++) {
      const val = yMin + ((yMax - yMin) * i) / ticks;
      const y = yScale(val);
      svg.appendChild(
        svgEl("line", { x1: pad.left, y1: y, x2: width - pad.right, y2: y, stroke: "#e6e9e4", "stroke-width": 1 })
      );
      svg.appendChild(
        svgEl("text", { x: pad.left - 6, y: y + 4, "text-anchor": "end" }, formatNum(val, spec.decimals))
      );
    }

    // X-axis baseline and ticks
    svg.appendChild(
      svgEl("line", {
        x1: pad.left,
        y1: pad.top + plotH,
        x2: width - pad.right,
        y2: pad.top + plotH,
        stroke: "#c9cfc7",
        "stroke-width": 1,
      })
    );
    const maxXTicks = isNarrow ? 3 : 5;
    const xTicks = Math.min(maxXTicks, Math.max(2, points.length));
    for (let i = 0; i < xTicks; i++) {
      const ts = xMin + ((xMax - xMin) * i) / (xTicks - 1);
      const x = xScale(ts);
      const label = isNarrow
        ? new Date(ts * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
        : formatClock(ts);
      svg.appendChild(
        svgEl("text", { x, y: height - 9, "text-anchor": i === 0 ? "start" : i === xTicks - 1 ? "end" : "middle" }, label)
      );
    }

    // Threshold reference lines
    if (rule && rule.enabled) {
      const refs = [
        { val: rule.warn_high, label: "Warn", color: "#a66200" },
        { val: rule.crit_high, label: "Crit", color: "#b32626" },
        { val: rule.warn_low, label: isNarrow ? "W low" : "Warn low", color: "#a66200" },
        { val: rule.crit_low, label: isNarrow ? "C low" : "Crit low", color: "#b32626" },
      ];
      for (const ref of refs) {
        if (ref.val === null || ref.val === undefined) continue;
        if (ref.val < yMin || ref.val > yMax) continue;
        const y = yScale(ref.val);
        svg.appendChild(
          svgEl("line", {
            x1: pad.left,
            y1: y,
            x2: width - pad.right,
            y2: y,
            stroke: ref.color,
            "stroke-width": 1.3,
            "stroke-dasharray": "5 4",
          })
        );
        const refText = isNarrow
          ? formatNum(ref.val, spec.decimals)
          : `${ref.label} ${formatNum(ref.val, spec.decimals)}`;
        svg.appendChild(
          svgEl("text", { x: width - pad.right + 5, y: y + 4, fill: ref.color, class: "thresh-label" }, refText)
        );
      }
    }

    // Raw reading line & dots
    const rawPath = points
      .map((p, idx) => `${idx === 0 ? "M" : "L"}${xScale(p.timestamp).toFixed(1)},${yScale(p.value).toFixed(1)}`)
      .join(" ");
    svg.appendChild(
      svgEl("path", { d: rawPath, fill: "none", stroke: "#7b867f", "stroke-width": 1.25, opacity: 0.72 })
    );

    if (points.length <= 90) {
      for (const p of points) {
        svg.appendChild(
          svgEl("circle", {
            cx: xScale(p.timestamp).toFixed(1),
            cy: yScale(p.value).toFixed(1),
            r: 2,
            fill: p.status === "critical" ? "#b32626" : p.status === "warning" ? "#a66200" : "#6f7b73",
          })
        );
      }
    }

    // Rolling average line
    const avgPath = points
      .map((p, idx) => `${idx === 0 ? "M" : "L"}${xScale(p.timestamp).toFixed(1)},${yScale(p.rolling_avg).toFixed(1)}`)
      .join(" ");
    svg.appendChild(
      svgEl("path", { d: avgPath, fill: "none", stroke: "#1d5a4c", "stroke-width": 2.4, "stroke-linejoin": "round", "stroke-linecap": "round" })
    );

    const last = points[points.length - 1];
    svg.appendChild(
      svgEl("desc", { id: "chart-aria-desc" }, `${spec.label} has ${points.length} readings. Latest raw value ${formatNum(last.value, spec.decimals)} ${spec.unit}, rolling average ${formatNum(last.rolling_avg, spec.decimals)} ${spec.unit}.`)
    );

    // Crosshair group for hover / keyboard inspection
    const crossLine = svgEl("line", {
      x1: 0,
      y1: pad.top,
      x2: 0,
      y2: pad.top + plotH,
      stroke: "#1d5a4c",
      "stroke-width": 1,
      "stroke-dasharray": "3 3",
      visibility: "hidden",
    });
    const crossDot = svgEl("circle", {
      cx: 0,
      cy: 0,
      r: 4.5,
      fill: "#1d5a4c",
      stroke: "#ffffff",
      "stroke-width": 2,
      visibility: "hidden",
    });
    svg.append(crossLine, crossDot);

    const showIndex = (idx) => {
      if (idx === null || idx < 0 || idx >= points.length) {
        crossLine.setAttribute("visibility", "hidden");
        crossDot.setAttribute("visibility", "hidden");
        updateChartReadout(null, spec);
        return;
      }
      const p = points[idx];
      const cx = xScale(p.timestamp);
      const cy = yScale(p.rolling_avg);
      crossLine.setAttribute("x1", cx);
      crossLine.setAttribute("x2", cx);
      crossLine.setAttribute("visibility", "visible");
      crossDot.setAttribute("cx", cx);
      crossDot.setAttribute("cy", cy);
      crossDot.setAttribute("visibility", "visible");
      updateChartReadout(p, spec);
    };

    const hitRect = svgEl("rect", {
      x: pad.left,
      y: pad.top,
      width: plotW,
      height: plotH,
      fill: "transparent",
    });
    hitRect.addEventListener("mousemove", (evt) => {
      const rect = svg.getBoundingClientRect();
      const svgX = ((evt.clientX - rect.left) / rect.width) * width;
      const ratio = Math.max(0, Math.min(1, (svgX - pad.left) / plotW));
      const idx = Math.round(ratio * (points.length - 1));
      state.hoveredIndex = idx;
      showIndex(idx);
    });
    hitRect.addEventListener("mouseleave", () => {
      state.hoveredIndex = null;
      showIndex(null);
    });
    svg.appendChild(hitRect);

    if (state.hoveredIndex !== null && state.hoveredIndex < points.length) {
      showIndex(state.hoveredIndex);
    }
  }

  function loadThresholdForm(metric) {
    const rule = state.thresholds.get(metric);
    if (!rule) return;
    els.threshWarnHigh.value = rule.warn_high ?? "";
    els.threshCritHigh.value = rule.crit_high ?? "";
    els.threshWarnLow.value = rule.warn_low ?? "";
    els.threshCritLow.value = rule.crit_low ?? "";
    els.threshMode.value = rule.eval_mode;
    els.threshWindow.value = String(rule.window_seconds);
    els.threshHysteresis.value = String(rule.hysteresis ?? 0);
    els.threshEnabled.checked = Boolean(rule.enabled);
  }

  function parseOptionalNumber(inputEl) {
    const raw = inputEl.value.trim();
    if (raw === "") return null;
    const num = Number(raw);
    if (!Number.isFinite(num)) throw new Error(`Invalid number in ${inputEl.name}`);
    return num;
  }

  async function refreshSummary() {
    const data = await apiJson(
      `/api/summary?station_id=${encodeURIComponent(state.stationId)}&window_seconds=${state.windowSeconds}`
    );
    state.summary = data.metrics;
    renderMetrics();
  }

  async function refreshSeries() {
    const data = await apiJson(
      `/api/series?station_id=${encodeURIComponent(state.stationId)}&metric=${encodeURIComponent(state.selectedMetric)}&window_seconds=${state.windowSeconds}&range_seconds=${state.rangeSeconds}`
    );
    state.series = data.points;
    renderChart();
  }

  async function refreshAlerts() {
    const data = await apiJson(`/api/alerts?status=all&limit=80`);
    state.alerts = data.alerts;
    renderAlerts();
  }

  async function refreshReadings() {
    const params = new URLSearchParams({ station_id: state.stationId, limit: "20" });
    if (state.tableMetricFilter) params.set("metric", state.tableMetricFilter);
    const data = await apiJson(`/api/readings?${params.toString()}`);
    state.readings = data.readings;
    renderTable();
  }

  async function refreshThresholds() {
    const data = await apiJson("/api/thresholds");
    state.thresholds.clear();
    for (const rule of data.thresholds) {
      state.thresholds.set(rule.metric, rule);
    }
    loadThresholdForm(els.threshMetric.value || state.selectedMetric);
  }

  async function refreshAll() {
    await Promise.all([
      refreshSummary(),
      refreshSeries(),
      refreshAlerts(),
      refreshReadings(),
    ]);
  }

  function scheduleRefresh() {
    if (state.livePaused || state.refreshTimer) return;
    state.refreshTimer = window.setTimeout(async () => {
      state.refreshTimer = null;
      try {
        await refreshAll();
      } catch (err) {
        console.error("Refresh failed:", err);
      }
    }, 350);
  }

  async function acknowledgeAlert(alertId, buttonEl) {
    if (buttonEl) buttonEl.disabled = true;
    try {
      await apiJson(`/api/alerts/${alertId}/acknowledge`, { method: "POST", body: JSON.stringify({}) });
      await refreshAlerts();
    } catch (err) {
      console.error("Acknowledge failed:", err);
      if (buttonEl) buttonEl.disabled = false;
    }
  }

  function connectStream() {
    if (state.eventSource) {
      state.eventSource.close();
      state.eventSource = null;
    }
    if (state.livePaused) {
      setConnection("paused", "Paused");
      return;
    }
    setConnection("", "Connecting");
    const es = new EventSource("/api/stream");
    state.eventSource = es;

    es.addEventListener("connected", (evt) => {
      setConnection("live", "Live");
      try {
        const info = JSON.parse(evt.data);
        if (typeof info.simulator_running === "boolean") {
          state.simulatorRunning = info.simulator_running;
          renderSimulatorStatus();
        }
      } catch {
        // Ignore malformed handshake payload
      }
    });

    es.addEventListener("reading", (evt) => {
      if (state.livePaused) return;
      try {
        const reading = JSON.parse(evt.data);
        if (reading.station_id === state.stationId) {
          scheduleRefresh();
        }
      } catch {
        scheduleRefresh();
      }
    });

    es.addEventListener("alert", (evt) => {
      try {
        const alert = JSON.parse(evt.data);
        if (!state.announcedAlertIds.has(alert.id)) {
          state.announcedAlertIds.add(alert.id);
          els.liveAnnouncer.textContent = alert.message;
        }
      } catch {
        // Ignore parse issues
      }
      if (!state.livePaused) refreshAlerts().catch(() => {});
    });

    es.addEventListener("alert_update", () => {
      if (!state.livePaused) refreshAlerts().catch(() => {});
    });

    es.addEventListener("threshold_update", () => {
      refreshThresholds()
        .then(() => refreshAll())
        .catch(() => {});
    });

    es.addEventListener("simulator_update", (evt) => {
      try {
        const info = JSON.parse(evt.data);
        state.simulatorRunning = Boolean(info.running);
        renderSimulatorStatus();
      } catch {
        // Ignore
      }
    });

    es.onerror = () => {
      if (!state.livePaused) {
        setConnection("error", "Reconnecting…");
      }
    };
  }

  function bindEvents() {
    els.stationSelect.addEventListener("change", () => {
      state.stationId = els.stationSelect.value;
      els.ingestStation.value = state.stationId;
      state.hoveredIndex = null;
      updateExportLink();
      refreshAll().catch(console.error);
    });

    els.windowSelect.addEventListener("change", () => {
      state.windowSeconds = Number(els.windowSelect.value);
      refreshSummary().catch(console.error);
      refreshSeries().catch(console.error);
    });

    els.rangeSelect.addEventListener("change", () => {
      state.rangeSeconds = Number(els.rangeSelect.value);
      state.hoveredIndex = null;
      refreshSeries().catch(console.error);
    });

    els.toggleLiveBtn.addEventListener("click", () => {
      state.livePaused = !state.livePaused;
      els.toggleLiveBtn.textContent = state.livePaused ? "Resume live" : "Pause live";
      connectStream();
      if (!state.livePaused) refreshAll().catch(console.error);
    });

    els.alertBannerAck.addEventListener("click", () => {
      const id = Number(els.alertBannerAck.dataset.alertId);
      if (id) acknowledgeAlert(id, els.alertBannerAck);
    });

    for (const btn of els.alertFilterBtns) {
      btn.addEventListener("click", () => {
        state.alertFilter = btn.dataset.alertFilter;
        for (const other of els.alertFilterBtns) {
          const active = other === btn;
          other.classList.toggle("active", active);
          other.setAttribute("aria-pressed", String(active));
        }
        renderAlerts();
      });
    }

    const switchTab = (target) => {
      const isThresh = target === "thresholds";
      els.tabThresholds.classList.toggle("active", isThresh);
      els.tabThresholds.setAttribute("aria-selected", String(isThresh));
      els.tabIngest.classList.toggle("active", !isThresh);
      els.tabIngest.setAttribute("aria-selected", String(!isThresh));
      els.panelThresholds.hidden = !isThresh;
      els.panelIngest.hidden = isThresh;
    };
    els.tabThresholds.addEventListener("click", () => switchTab("thresholds"));
    els.tabIngest.addEventListener("click", () => switchTab("ingest"));

    els.threshMetric.addEventListener("change", () => {
      els.thresholdFeedback.textContent = "";
      els.thresholdFeedback.className = "form-feedback";
      loadThresholdForm(els.threshMetric.value);
    });

    els.thresholdForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      els.thresholdFeedback.textContent = "";
      els.thresholdFeedback.className = "form-feedback";
      const metric = els.threshMetric.value;
      try {
        const body = {
          warn_high: parseOptionalNumber(els.threshWarnHigh),
          crit_high: parseOptionalNumber(els.threshCritHigh),
          warn_low: parseOptionalNumber(els.threshWarnLow),
          crit_low: parseOptionalNumber(els.threshCritLow),
          eval_mode: els.threshMode.value,
          window_seconds: Number(els.threshWindow.value),
          hysteresis: parseOptionalNumber(els.threshHysteresis) ?? 0,
          enabled: els.threshEnabled.checked,
        };
        const res = await apiJson(`/api/thresholds/${encodeURIComponent(metric)}`, {
          method: "PUT",
          body: JSON.stringify(body),
        });
        state.thresholds.set(metric, res.threshold);
        els.thresholdFeedback.textContent = `Saved ${getMetricSpec(metric).label} rule.`;
        els.thresholdFeedback.className = "form-feedback ok";
        await refreshAll();
      } catch (err) {
        els.thresholdFeedback.textContent = err.message;
        els.thresholdFeedback.className = "form-feedback err";
      }
    });

    els.ingestMetric.addEventListener("change", () => {
      updateIngestUnit();
      els.ingestFeedback.textContent = "";
      els.ingestFeedback.className = "form-feedback full";
    });

    els.fillSpikeBtn.addEventListener("click", () => {
      const metric = els.ingestMetric.value;
      const spec = getMetricSpec(metric);
      const rule = state.thresholds.get(metric);
      const base = rule?.crit_high ?? rule?.warn_high ?? spec.max_plausible * 0.5;
      const bump = metric === "co2" ? 120 : metric === "pm25" ? 8 : 3;
      const val = Math.min(spec.max_plausible, Number(base) + bump);
      els.ingestValue.value = String(val);
      els.ingestValue.focus();
    });

    els.ingestForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      els.ingestFeedback.textContent = "";
      els.ingestFeedback.className = "form-feedback full";
      const raw = els.ingestValue.value.trim();
      if (raw === "" || !Number.isFinite(Number(raw))) {
        els.ingestFeedback.textContent = "Enter a valid numeric value.";
        els.ingestFeedback.className = "form-feedback full err";
        els.ingestValue.focus();
        return;
      }
      try {
        const res = await apiJson("/api/readings", {
          method: "POST",
          body: JSON.stringify({
            station_id: els.ingestStation.value,
            metric: els.ingestMetric.value,
            value: Number(raw),
          }),
        });
        const spec = getMetricSpec(res.reading.metric);
        let msg = `Recorded ${formatNum(res.reading.value, spec.decimals)} ${spec.unit}.`;
        if (res.alert) {
          msg += ` Alert triggered: ${res.alert.severity}.`;
        }
        els.ingestFeedback.textContent = msg;
        els.ingestFeedback.className = "form-feedback full ok";
        await refreshAll();
      } catch (err) {
        els.ingestFeedback.textContent = err.message;
        els.ingestFeedback.className = "form-feedback full err";
      }
    });

    els.tableMetricFilter.addEventListener("change", () => {
      state.tableMetricFilter = els.tableMetricFilter.value;
      updateExportLink();
      refreshReadings().catch(console.error);
    });

    els.toggleSimBtn.addEventListener("click", async () => {
      els.toggleSimBtn.disabled = true;
      try {
        const res = await apiJson("/api/simulator", {
          method: "POST",
          body: JSON.stringify({ running: !state.simulatorRunning }),
        });
        state.simulatorRunning = Boolean(res.running);
        renderSimulatorStatus();
      } catch (err) {
        console.error("Failed to toggle simulator:", err);
      } finally {
        els.toggleSimBtn.disabled = false;
      }
    });

    // Keyboard inspection on chart SVG
    els.chartSvg.addEventListener("keydown", (evt) => {
      if (!state.series.length) return;
      if (evt.key === "ArrowRight") {
        evt.preventDefault();
        state.hoveredIndex =
          state.hoveredIndex === null ? 0 : Math.min(state.series.length - 1, state.hoveredIndex + 1);
        renderChart();
      } else if (evt.key === "ArrowLeft") {
        evt.preventDefault();
        state.hoveredIndex =
          state.hoveredIndex === null ? state.series.length - 1 : Math.max(0, state.hoveredIndex - 1);
        renderChart();
      } else if (evt.key === "Escape") {
        state.hoveredIndex = null;
        renderChart();
      }
    });

    // Redraw chart crisply when viewport width changes
    let resizeTimer = null;
    window.addEventListener("resize", () => {
      if (resizeTimer) window.clearTimeout(resizeTimer);
      resizeTimer = window.setTimeout(() => {
        resizeTimer = null;
        renderChart();
      }, 150);
    });

    // Update "Updated Xs ago" every second quietly
    window.setInterval(() => {
      if (state.lastUpdatedTs) {
        els.lastUpdatedText.textContent = formatRelative(state.lastUpdatedTs);
      }
    }, 1000);
  }

  async function init() {
    bindEvents();
    try {
      state.meta = await apiJson("/api/meta");
      state.windowSeconds = state.meta.default_window_seconds || 60;
      els.windowSelect.value = String(state.windowSeconds);
      state.simulatorRunning = Boolean(state.meta.simulator?.running);
      populateSelectors();
      renderSimulatorStatus();
      await refreshThresholds();
      await refreshAll();
      connectStream();
    } catch (err) {
      setConnection("error", "Offline");
      els.lastUpdatedText.textContent = `Could not load server data: ${err.message}`;
    }
  }

  init();
})();
