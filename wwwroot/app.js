import { byId as $, esc, icon, address, decorate, diagram, protocolNames } from './visuals.js';
import { edit } from './editor.js';

decorate();
let config, engine, configPath, page;
let sessions = [];
let token = localStorage.getItem('fwd_token') || '';
let stream, pollTimer, toastTimer;
let busy = false;

function toast(message) {
  $('toast').textContent = message;
  $('toast').hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => $('toast').hidden = true, 4500);
}

async function api(path, method = 'GET', payload) {
  const headers = {};
  if (token) headers['X-Access-Token'] = token;
  if (payload) headers['Content-Type'] = 'application/json';
  const response = await fetch('/api/' + path, {
    method, headers, body: JSON.stringify(payload), signal: AbortSignal.timeout(60000)
  });
  if (response.status === 401) {
    stream?.close();
    if (!$('auth').open) $('auth').showModal();
    throw new Error('请输入有效的访问令牌');
  }
  const data = await response.json().catch(() => null);
  if (!response.ok || !data) {
    throw new Error(data?.errors?.join('；') || data?.error || (response.status === 400
      ? '配置格式无效，请检查字段类型和协议名称' : `请求失败 (HTTP ${response.status})`));
  }
  return data;
}

function navigate() {
  const links = [...document.querySelectorAll('nav a')];
  const current = links.find(link => link.hash === location.hash) || links[0];
  page = current.hash.slice(1);
  links.forEach(link => link.removeAttribute('aria-current'));
  current.setAttribute('aria-current', 'page');
  document.querySelector('h1').textContent = current.textContent;
  document.querySelectorAll('[data-pages]').forEach(node => {
    node.hidden = !node.dataset.pages.split(' ').includes(page);
  });
  if (engine) renderPage();
  renderLogs();
  window.scrollTo(0, 0);
}

function theme() {
  $('theme').innerHTML = icon(document.documentElement.dataset.theme === 'dark' ? 'sun' : 'moon', 20);
}
$('theme').onclick = () => {
  const root = document.documentElement;
  root.dataset.theme = root.dataset.theme === 'dark' ? 'light' : 'dark';
  localStorage.setItem('theme', root.dataset.theme);
  theme();
};

function bytes(value, styled = false) {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  const amount = Number(value.toFixed(unit ? 2 : 1));
  return styled ? `${amount} <em>${units[unit]}</em>` : `${amount} ${units[unit]}`;
}

function status(rule) {
  if (!rule) return '未加载';
  if (!rule.enabled) return '已禁用';
  return rule.running ? '运行中' : '异常';
}

function renderMetrics() {
  const stats = engine.stats;
  const running = engine.rules.filter(rule => rule.running).length;
  $('ruleCount').textContent = engine.rules.length;
  $('running').innerHTML = `<b>${running}</b> 运行中<span>·</span>${engine.rules.filter(rule => !rule.enabled).length} 已禁用`;
  $('active').textContent = stats.activeSessions;
  $('connections').textContent = `累计连接 ${stats.totalConnections}`;
  $('inbound').innerHTML = bytes(stats.totalBytesIn, true);
  $('outbound').innerHTML = bytes(stats.totalBytesOut, true);
  $('inRate').textContent = `实时速率  ${bytes(stats.bytesInPerSec)}/s`;
  $('outRate').textContent = `实时速率  ${bytes(stats.bytesOutPerSec)}/s`;
}

function tag(endpoint) {
  const protocol = protocolNames[endpoint.protocol]?.split(' ')[0] || '—';
  return `<span class="endpoint" title="${esc(endpoint.summary)}"><span class="badge ${protocol}">${protocol}</span><code>${esc(address(endpoint))}</code></span>`;
}

function emptyRow(cols, text) {
  return `<tr><td class="empty" colspan="${cols}">${text}</td></tr>`;
}

function renderRules() {
  const keyword = $('ruleSearch').value.toLowerCase().trim();
  const filter = $('ruleFilter').value;
  const counts = new Map();
  const states = new Map(engine.rules.map(rule => [rule.id, rule]));
  for (const session of sessions) counts.set(session.ruleId, (counts.get(session.ruleId) || 0) + 1);
  $('total').textContent = config.rules.length;
  const rows = config.rules.map((rule, index) => {
    const snapshot = states.get(rule.id);
    const state = status(snapshot);
    if (filter && state !== filter) return '';
    const search = [rule.name, rule.id, rule.source.summary, ...rule.targets.flatMap(t => [t.name, t.summary])];
    if (keyword && !search.join(' ').toLowerCase().includes(keyword)) return '';
    const targets = rule.targets.filter(t => t.enabled);
    const extra = targets.length > 1 ? `<span class="count" title="${esc(targets.slice(1).map(t => t.summary).join('\n'))}">+${targets.length - 1}</span>` : '';
    return `<tr data-index="${index}">
      <td><div class="rule-name"><span>${icon('route', 18)}</span><b title="${esc(rule.id)}">${esc(rule.name)}</b></div></td>
      <td><span class="status pill" data-state="${state}">${state}</span>${snapshot?.lastError ? `<small class="danger">${esc(snapshot.lastError)}</small>` : ''}</td>
      <td>${tag(rule.source)}</td><td>${targets.length ? tag(targets[0]) + extra : '—'}</td>
      <td>${counts.get(rule.id) || 0}</td>
      <td><button class="link" data-action="edit">${icon('edit', 15)}编辑</button>
          <button class="icon-btn danger" data-action="delete" aria-label="删除规则" title="删除规则">${icon('trash', 16)}</button></td>
    </tr>`;
  }).join('');
  setMarkup('rules', rows || emptyRow(6, config.rules.length ? '没有匹配的规则' : '暂无转发规则'));
}

// Keep keyboard focus, scroll position and text selections during periodic polling.
const lastMarkup = new Map();
function setMarkup(id, html) {
  if (lastMarkup.get(id) === html) return;
  lastMarkup.set(id, html);
  $(id).innerHTML = html;
}

function renderDiagram() {
  const rule = config.rules.find(rule => rule.id === $('selectedRule').value);
  const state = status(engine.rules.find(item => item.id === rule?.id));
  setMarkup('diagram', diagram(rule, state));
}

$('selectedRule').onchange = renderDiagram;
const largeMap = $('largeMap');
const topology = $('topology');
function expandButton(open) {
  $('expand').innerHTML = icon(open ? 'close' : 'expand');
  $('expand').ariaLabel = $('expand').title = open ? '关闭拓扑' : '放大拓扑';
}
$('expand').onclick = () => {
  if (largeMap.open) return largeMap.close();
  largeMap.append(topology);
  expandButton(true);
  largeMap.showModal();
};
largeMap.onclose = () => {
  document.querySelector('.overview').prepend(topology);
  expandButton(false);
  $('expand').focus();
};

function renderSessions() {
  const keyword = $('sessionSearch').value.trim().toLowerCase();
  const rows = sessions.map((s, index) => {
    if (![s.ruleName, s.sessionKey, s.remoteEndPoint, s.protocol].join(' ').toLowerCase().includes(keyword)) return '';
    return `<tr><td>${esc(s.ruleName)}</td><td><code>${esc(s.sessionKey)}</code></td><td>${esc(s.protocol)}</td>
      <td>${esc(s.remoteEndPoint)}</td><td>${esc(s.connectedAt)}</td><td>${bytes(s.bytesIn)}</td><td>${bytes(s.bytesOut)}</td>
      <td><button class="link danger" data-index="${index}">断开</button></td></tr>`;
  }).join('');
  setMarkup('sessions', rows || emptyRow(8, keyword ? '没有匹配的会话' : '暂无活跃会话'));
}

function renderSettings() {
  const { webUi, logging } = config;
  const entries = [
    ['配置文件', configPath], ['上次重载', engine.lastReloadAt || '—'], ['Web 管理端', webUi.enabled ? `${webUi.listenIp}:${webUi.port}` : '已禁用'],
    ['访问令牌', webUi.accessToken ? '已设置' : '未设置'], ['报文记录', logging.logPayload ? (logging.hexDisplay ? 'HEX' : 'UTF-8') : '关闭'],
    ['单包显示上限', bytes(logging.maxDisplayBytes)], ['内存日志上限', `${logging.maxMemoryLogs} 条`], ['日志目录', logging.logToFile ? logging.logDirectory : '关闭']
  ];
  setMarkup('configInfo', entries.map(([name, value]) => `<div><span class="muted">${name}</span>${esc(value)}</div>`).join(''));
}

function renderPage() {
  if (page === 'overview' || page === 'sessions') renderMetrics();
  if (page === 'overview') renderDiagram();
  if (page === 'overview' || page === 'rules') renderRules();
  if (page === 'sessions') renderSessions();
  if (page === 'settings') renderSettings();
}

function setConfig(data) {
  config = data.config;
  configPath = data.configPath;
  const select = $('selectedRule');
  const previous = select.value;
  select.replaceChildren(...config.rules.map(rule => new Option(rule.name, rule.id)));
  if (config.rules.some(rule => rule.id === previous)) select.value = previous;
  select.hidden = config.rules.length === 0;
}

// Serialize polls and writes so a slow response cannot replace a newer snapshot.
let generation = 0;
async function refresh(force = false) {
  clearTimeout(pollTimer);
  const request = ++generation;
  try {
    const [data, active] = await Promise.all([api('status'), api('sessions')]);
    if (request !== generation) return;
    if (!config || force || engine?.lastReloadAt !== data.engine.lastReloadAt) {
      const next = await api('config');
      if (request !== generation) return;
      setConfig(next);
    }
    engine = data.engine;
    sessions = active;
    setMarkup('ips', data.localIps.map(ip => `<option value="${esc(ip)}"></option>`).join(''));
    const state = engine.isRunning ? '运行中' : '已停止';
    $('engine').dataset.state = state;
    $('engine').textContent = '引擎' + state;
    $('updated').innerHTML = icon('clock', 14) + '更新于 ' + new Date().toLocaleTimeString('zh-CN', { hour12: false });
    $('warning').textContent = engine.lastError || '';
    $('warning').hidden = !engine.lastError;
    renderPage();
    if (!stream || stream.readyState === EventSource.CLOSED) connectLogs();
  } catch (error) {
    if (request !== generation) return;
    $('engine').dataset.state = '异常';
    $('engine').textContent = '连接中断';
    $('warning').textContent = error.message + '，正在重试。';
    $('warning').hidden = false;
  } finally {
    if (request === generation && !$('auth').open) pollTimer = setTimeout(refresh, 2000);
  }
}

async function action(work) {
  if (busy) return;
  busy = true;
  generation++;
  clearTimeout(pollTimer);
  document.querySelector('main').inert = true;
  try {
    await work();
  } finally {
    await refresh(true);
    document.querySelector('main').inert = false;
    busy = false;
  }
}

function saveConfig(payload, base) {
  return action(async () => {
    const current = await api('config');
    if (JSON.stringify(base) !== JSON.stringify(current.config)) {
      throw new Error('网关配置已更改，请关闭面板并基于最新配置编辑。');
    }
    const result = await api('config', 'PUT', payload);
    const next = payload.webUi?.accessToken?.trim() || '';
    if (token !== next) {
      token = next;
      localStorage.setItem('fwd_token', token);
      stream?.close();
    }
    toast(result.message);
  });
}

for (const mode of ['create', 'settings', 'json']) {
  $(mode).onclick = () => config ? edit(config, mode, saveConfig) : toast('等待网关连接');
}
$('ruleSearch').oninput = $('ruleFilter').onchange = () => engine && renderRules();
$('sessionSearch').oninput = () => engine && renderSessions();
$('rules').onclick = event => {
  const button = event.target.closest('button');
  if (!button) return;
  const index = Number(button.closest('tr').dataset.index);
  if (button.dataset.action === 'edit') return edit(config, 'rule', saveConfig, index);
  if (!confirm(`删除「${config.rules[index].name}」并重启转发引擎？`)) return;
  const draft = structuredClone(config);
  draft.rules.splice(index, 1);
  saveConfig(draft, config).catch(error => toast(error.message));
};
$('reload').onclick = () => action(async () => {
  const result = await api('engine/reload', 'POST');
  toast(result.message);
}).catch(error => toast(error.message));
$('reset').onclick = () => {
  if (confirm('重置累计连接数和流量统计？')) action(() => api('stats/reset', 'POST')).catch(error => toast(error.message));
};
$('sessions').onclick = event => {
  const session = sessions[event.target.closest('button')?.dataset.index];
  if (!session || !confirm(`断开会话 ${session.sessionKey}？`)) return;
  action(async () => {
    const { ruleId, sessionKey } = session;
    const result = await api('sessions/disconnect', 'POST', { ruleId, sessionKey });
    toast(result.ok ? '已断开会话' : '此会话已结束或无法断开');
  }).catch(error => toast(error.message));
};

let logs = [];
let paused = null;
let logTimer;
let logGeneration = 0;
const logLimit = 1000;

function readLog(event) {
  try {
    const entry = JSON.parse(event.data);
    return Number.isSafeInteger(entry?.seq) && typeof entry.message === 'string' ? entry : null;
  } catch {
    return null;
  }
}

function appendLog(entry) {
  logs.push(entry);
  if (logs.length > logLimit) logs.splice(0, logs.length - logLimit);
  if (!logTimer && !document.hidden) {
    logTimer = setTimeout(() => {
      logTimer = null;
      renderLogs();
    }, 200);
  }
}

function connectLogs() {
  stream?.close();
  const query = token ? '?token=' + encodeURIComponent(token) : '';
  const source = new EventSource('/api/logs/stream' + query);
  stream = source;
  source.onopen = async () => {
    if (source !== stream) return;
    const request = ++logGeneration;
    $('streamStatus').textContent = '日志流已连接';
    // Subscribe before reading the backlog. Merge events received during that request by sequence.
    const pending = [];
    source.onmessage = event => {
      const entry = readLog(event);
      if (!entry || source !== stream || request !== logGeneration) return;
      pending.push(entry);
      if (pending.length > logLimit) pending.shift();
      appendLog(entry);
    };
    try {
      const history = await api('logs?limit=' + logLimit);
      if (source !== stream || request !== logGeneration) return;
      const unique = new Map([...history, ...pending].map(entry => [entry.seq, entry]));
      logs = [...unique.values()].sort((left, right) => left.seq - right.seq).slice(-logLimit);
      renderLogs();
    } catch (error) {
      if (source === stream && request === logGeneration) toast(error.message);
    } finally {
      if (source === stream && request === logGeneration) {
        source.onmessage = event => {
          const entry = readLog(event);
          if (entry && source === stream && request === logGeneration) appendLog(entry);
        };
      }
    }
  };
  source.onerror = () => {
    if (source === stream) $('streamStatus').textContent = '日志流连接中断，正在重连';
  };
}

function filteredLogs() {
  const keyword = $('logSearch').value.toLowerCase();
  const level = $('level').value;
  return (paused || logs).filter(item => (!level || item.level === level) &&
    [item.message, item.ruleId, item.level, item.time].join(' ').toLowerCase().includes(keyword));
}

function renderLogs() {
  if (page === 'overview') {
    const latest = logs.slice(-4).reverse();
    setMarkup('recent', latest.map(item => `<div class="event ${esc(item.level)}">
      <div><time>${esc(item.time)}</time><span class="badge">${esc(item.level)}</span></div>
      <p title="${esc(item.message)}">${esc(item.message)}</p></div>`).join('') || '<div class="empty">暂无日志</div>');
  }
  if (page !== 'logs') return;
  const list = filteredLogs();
  const box = $('logBox');
  setMarkup('logBox', list.map(item => `<div class="log ${esc(item.level)}"><time>${esc(item.time)}</time>
    <b>${esc(item.level)}</b><span>${esc(item.message)}</span></div>`).join('') || '<div class="empty">暂无匹配日志</div>');
  $('logCount').textContent = `显示 ${list.length} 条`;
  if ($('follow').checked) box.scrollTop = box.scrollHeight;
}

$('logSearch').oninput = $('level').onchange = $('follow').onchange = renderLogs;
$('pause').onclick = () => {
  paused = paused ? null : logs.slice();
  $('pause').innerHTML = paused ? icon('play') + '恢复刷新' : icon('pause') + '暂停刷新';
  renderLogs();
};
$('copy').onclick = async () => {
  const content = filteredLogs().map(item => `[${item.time}] [${item.level}] ${item.message}`).join('\n');
  if (!content) return toast('没有可复制的日志');
  try {
    await navigator.clipboard.writeText(content);
    toast('已复制筛选的日志');
  } catch {
    toast('浏览器无法访问剪贴板，请手动选择日志复制');
  }
};
$('clear').onclick = async () => {
  if (!confirm('清空网关内存中的所有日志？')) return;
  try {
    await api('logs', 'DELETE');
    logGeneration++;
    logs = [];
    if (paused) paused = [];
    renderLogs();
    connectLogs();
  } catch (error) {
    toast(error.message);
  }
};

$('auth').oncancel = event => event.preventDefault();
$('login').onsubmit = async event => {
  event.preventDefault();
  token = $('token').value.trim();
  try {
    await api('config');
    localStorage.setItem('fwd_token', token);
    $('token').value = '';
    $('authError').hidden = true;
    $('auth').close();
    refresh(true);
  } catch (error) {
    $('authError').textContent = error.message;
    $('authError').hidden = false;
  }
};
window.addEventListener('hashchange', navigate);
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) renderLogs();
});
theme();
navigate();
refresh();
