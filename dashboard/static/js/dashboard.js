const POLL_MS = 2000;
let activeSymbol = document.querySelector('.tab.active')?.dataset.symbol || 'BTCUSDT';
let chart;

function fmtNum(n) {
  return n.toLocaleString(undefined, { maximumFractionDigits: 2 });
}

function fmtUptime(sec) {
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  return `${h}h ${m}m ${s}s`;
}

async function fetchJSON(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`${url} -> ${res.status}`);
  return res.json();
}

async function refreshKpis() {
  try {
    const k = await fetchJSON('/api/kpis');
    document.getElementById('kpi-ticks').textContent = fmtNum(k.ticks_processed);
    document.getElementById('kpi-anomalies').textContent = fmtNum(k.anomalies_flagged);
    document.getElementById('kpi-rate').textContent = `${k.anomaly_rate_pct}%`;
    document.getElementById('kpi-throughput').textContent = `${k.throughput_per_sec}/s`;
    document.getElementById('kpi-symbols').textContent = k.symbols_active;
    document.getElementById('kpi-uptime').textContent = fmtUptime(k.uptime_sec);

    const ticker = document.getElementById('ticker');
    const items = Object.entries(k.latest_prices)
      .map(([sym, price]) => `<span>${sym} <strong>$${fmtNum(price)}</strong></span>`)
      .join('');
    ticker.innerHTML = items + items; // duplicate for seamless scroll
  } catch (e) {
    setConnStatus(false);
  }
}

async function refreshChart() {
  try {
    const series = await fetchJSON(`/api/series/${activeSymbol}`);
    const labels = series.map(p => new Date(p.t * 1000).toLocaleTimeString());
    const prices = series.map(p => p.price);
    const anomalyPoints = series.map(p => (p.anomaly ? p.price : null));

    if (!chart) {
      const ctx = document.getElementById('priceChart').getContext('2d');
      chart = new Chart(ctx, {
        type: 'line',
        data: {
          labels,
          datasets: [
            {
              label: activeSymbol,
              data: prices,
              borderColor: '#5ec8d8',
              backgroundColor: 'rgba(94,200,216,0.08)',
              borderWidth: 1.5,
              pointRadius: 0,
              tension: 0.25,
              fill: true,
            },
            {
              label: 'Anomaly',
              data: anomalyPoints,
              borderColor: '#ff5c6c',
              backgroundColor: '#ff5c6c',
              pointRadius: 5,
              pointStyle: 'crossRot',
              showLine: false,
            },
          ],
        },
        options: {
          responsive: true,
          animation: false,
          plugins: {
            legend: { labels: { color: '#6f7a8c', font: { family: 'IBM Plex Mono', size: 11 } } },
          },
          scales: {
            x: { ticks: { color: '#6f7a8c', maxTicksLimit: 8 }, grid: { color: '#212836' } },
            y: { ticks: { color: '#6f7a8c' }, grid: { color: '#212836' } },
          },
        },
      });
    } else {
      chart.data.labels = labels;
      chart.data.datasets[0].label = activeSymbol;
      chart.data.datasets[0].data = prices;
      chart.data.datasets[1].data = anomalyPoints;
      chart.update('none');
    }
  } catch (e) {
    setConnStatus(false);
  }
}

async function refreshLogs() {
  try {
    const logs = await fetchJSON('/api/logs');
    const el = document.getElementById('log-console');
    el.innerHTML = logs
      .map(
        l => `<div class="log-line">
                <span class="log-ts">${l.ts}</span>
                <span class="log-level ${l.level}">${l.level.toUpperCase()}</span>
                <span class="log-msg">${l.message}</span>
              </div>`
      )
      .join('');
  } catch (e) {
    setConnStatus(false);
  }
}

function setConnStatus(ok) {
  const el = document.getElementById('conn-status');
  el.innerHTML = ok
    ? '<span class="status-dot"></span> LIVE'
    : '<span class="status-dot" style="background:#ff5c6c"></span> DISCONNECTED';
}

document.querySelectorAll('.tab').forEach(tab => {
  tab.addEventListener('click', () => {
    document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
    tab.classList.add('active');
    activeSymbol = tab.dataset.symbol;
    refreshChart();
  });
});

function tick() {
  refreshKpis();
  refreshChart();
  refreshLogs();
  setConnStatus(true);
}

tick();
setInterval(tick, POLL_MS);
