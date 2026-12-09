// 服务端图表渲染：复刻 web/index.html 的 renderECharts 逻辑，输出 SVG。
// 用法: node chart_render.js < payload.json（chart 事件 payload JSON）
// 输出: SVG 字符串到 stdout
const fs = require('fs');
const path = require('path');
const { createCanvas } = (() => {
  try { return require('canvas'); } catch (e) { return {}; }
})();

// 加载项目自带 echarts（SSR 模式）
const echarts = require(path.join(__dirname, 'web', 'vendor', 'echarts.min.js'));

const CHART_PALETTE = ['#4a6cf7', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#06b6d4', '#ec4899', '#64748b'];
const txtColor = '#3a3b46';
const gridColor = '#eef0f5';

function fmtNum(v) {
  if (typeof v !== 'number' || isNaN(v)) return String(v ?? '');
  if (Math.abs(v) >= 1e8) return (v / 1e8).toFixed(2) + '亿';
  if (Math.abs(v) >= 1e4) return (v / 1e4).toFixed(2) + '万';
  return String(Math.round(v * 100) / 100);
}
function fmtCompactAxis(v) {
  if (typeof v !== 'number' || isNaN(v)) return String(v ?? '');
  if (Math.abs(v) >= 1e8) return (v / 1e8).toFixed(1) + '亿';
  if (Math.abs(v) >= 1e4) return (v / 1e4).toFixed(1) + '万';
  return String(v);
}
function fmtCol(c) { return String(c); }

function buildOption(payload) {
  const cols = payload.columns || [];
  const rows = payload.rows || [];
  const isNum = (v) => v !== null && v !== '' && !isNaN(Number(v));
  const numIdx = [];
  const dimIdx = [];
  cols.forEach((c, i) => {
    const vals = rows.map(r => r[i]);
    if (vals.length && vals.every(isNum)) numIdx.push(i); else dimIdx.push(i);
  });
  if (!numIdx.length) return null;
  const labels = rows.map(r => dimIdx.map(i => r[i]).join(' '));
  const isTime = dimIdx.some(i => /date|month|日期|时间|月份|周/.test(String(cols[i])));
  const ctype = payload.chart_type || 'auto';
  const hasNeg = rows.some(r => Number(r[numIdx[0]]) < 0);

  let useDualY = (ctype === 'dual' && numIdx.length >= 2);
  if (!useDualY && numIdx.length === 2 && ctype !== 'stacked' && ctype !== 'scatter') {
    const m0 = Math.max(...rows.map(r => Math.abs(Number(r[numIdx[0]]) || 0)));
    const m1 = Math.max(...rows.map(r => Math.abs(Number(r[numIdx[1]]) || 0)));
    if (m0 > 0 && m1 > 0 && Math.max(m0 / m1, m1 / m0) >= 10) useDualY = true;
  }
  const showDataLabels = rows.length <= 12 && !useDualY && !(ctype === 'stacked') && numIdx.length === 1;

  const mkSeries = (type, stacked) => numIdx.map((i, si) => {
    const stype = (useDualY && si === 1) ? 'line' : type;
    return {
      name: fmtCol(cols[i]), type: stype,
      stack: stacked ? 'total' : undefined,
      yAxisIndex: (useDualY && si === 1) ? 1 : 0,
      data: rows.map(r => Number(r[i])),
      smooth: stype === 'line',
      symbolSize: stype === 'line' ? 7 : undefined,
      label: showDataLabels ? {
        show: true,
        position: ctype === 'barh' ? 'right' : 'top',
        color: txtColor, fontSize: 11,
        formatter: (p) => fmtCompactAxis(p.value),
      } : undefined,
      itemStyle: { borderRadius: stype === 'bar' ? (ctype === 'barh' ? [0, 4, 4, 0] : [4, 4, 0, 0]) : 0 },
      areaStyle: (stype === 'line' && !useDualY) ? { opacity: 0.14 } : undefined,
    };
  });

  const legend = numIdx.length > 1 ? { top: 4, data: numIdx.map(i => fmtCol(cols[i])), textStyle: { color: txtColor } } : undefined;
  const axisTooltip = { trigger: 'axis', confine: true, axisPointer: { type: useDualY ? 'cross' : 'shadow' } };
  const itemTooltip = { trigger: 'item', confine: true };
  const pieSeries = {
    type: 'pie', radius: ['36%', '66%'],
    label: { color: txtColor, formatter: '{b}: {d}%' },
    data: rows.map((r, i) => ({ name: labels[i], value: Number(r[numIdx[0]]) })),
  };
  const yAxisSingle = {
    type: 'value',
    axisLabel: { color: txtColor, formatter: fmtCompactAxis },
    splitLine: { lineStyle: { color: gridColor } },
  };
  const yAxisCfg = useDualY ? [
    Object.assign({ name: fmtCol(cols[numIdx[0]]), nameTextStyle: { color: txtColor, fontSize: 11 } }, yAxisSingle),
    { type: 'value', name: fmtCol(cols[numIdx[1]]), nameTextStyle: { color: txtColor, fontSize: 11 }, axisLabel: { color: txtColor, formatter: fmtCompactAxis }, splitLine: { show: false } },
  ] : yAxisSingle;
  const xAxisCfg = (rotate) => ({
    type: 'category', data: labels,
    axisLabel: { color: txtColor, rotate: rotate ? 28 : 0 },
    axisLine: { lineStyle: { color: gridColor } },
  });
  const gridCfg = { left: 16, right: useDualY ? 20 : 16, top: legend ? 44 : 24, bottom: 24, containLabel: true };

  let option;
  if (ctype === 'pie' && !hasNeg) {
    option = { color: CHART_PALETTE, tooltip: itemTooltip, series: [pieSeries] };
  } else if (ctype === 'scatter' && numIdx.length >= 2) {
    option = {
      color: CHART_PALETTE,
      tooltip: { trigger: 'item', confine: true, formatter: (p) => `${p.data[2]}<br/>${fmtCol(cols[numIdx[0]])}: ${fmtNum(p.data[0])}<br/>${fmtCol(cols[numIdx[1]])}: ${fmtNum(p.data[1])}` },
      xAxis: { type: 'value', name: fmtCol(cols[numIdx[0]]), nameTextStyle: { color: txtColor }, axisLabel: { color: txtColor, formatter: fmtCompactAxis }, splitLine: { lineStyle: { color: gridColor } } },
      yAxis: { type: 'value', name: fmtCol(cols[numIdx[1]]), nameTextStyle: { color: txtColor }, axisLabel: { color: txtColor, formatter: fmtCompactAxis }, splitLine: { lineStyle: { color: gridColor } } },
      series: [{ type: 'scatter', symbolSize: 12, data: rows.map((r, i) => [Number(r[numIdx[0]]), Number(r[numIdx[1]]), labels[i]]) }],
      grid: gridCfg,
    };
  } else if (ctype === 'barh') {
    option = {
      color: CHART_PALETTE, tooltip: axisTooltip, legend,
      xAxis: yAxisSingle,
      yAxis: { type: 'category', inverse: true, data: labels, axisLabel: { color: txtColor }, axisLine: { lineStyle: { color: gridColor } } },
      series: mkSeries('bar', false), grid: gridCfg,
    };
  } else if (ctype === 'stacked') {
    option = { color: CHART_PALETTE, tooltip: axisTooltip, legend, xAxis: xAxisCfg(labels.some(l => l.length > 6)), yAxis: yAxisSingle, series: mkSeries('bar', true), grid: gridCfg };
  } else if (ctype === 'dual') {
    option = { color: CHART_PALETTE, tooltip: axisTooltip, legend, xAxis: xAxisCfg(labels.some(l => l.length > 6)), yAxis: yAxisCfg, series: mkSeries('bar', false), grid: gridCfg };
  } else if (ctype === 'line' || (ctype === 'auto' && isTime)) {
    option = { color: CHART_PALETTE, tooltip: axisTooltip, legend, xAxis: xAxisCfg(labels.some(l => l.length > 8)), yAxis: yAxisCfg, series: mkSeries('line', false), grid: gridCfg };
  } else if (ctype === 'auto' && dimIdx.length === 1 && rows.length <= 8 && numIdx.length === 1 && !hasNeg) {
    option = { color: CHART_PALETTE, tooltip: itemTooltip, series: [pieSeries] };
  } else {
    option = { color: CHART_PALETTE, tooltip: axisTooltip, legend, xAxis: xAxisCfg(labels.some(l => l.length > 6)), yAxis: yAxisCfg, series: mkSeries('bar', false), grid: gridCfg };
  }
  return option;
}

function main() {
  let raw = '';
  process.stdin.setEncoding('utf8');
  process.stdin.on('data', (c) => raw += c);
  process.stdin.on('end', () => {
    try {
      const payload = JSON.parse(raw);
      const option = buildOption(payload);
      if (!option) { process.stderr.write('no numeric column\n'); process.exit(2); }
      const width = 860, height = 480;
      const chart = echarts.init(null, null, {
        renderer: 'svg',
        ssr: true,
        width, height,
      });
      chart.setOption(option);
      const svg = chart.renderToSVGString();
      chart.dispose();
      process.stdout.write(svg);
    } catch (e) {
      process.stderr.write(String(e && e.stack || e) + '\n');
      process.exit(1);
    }
  });
}
main();
