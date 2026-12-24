export const byId = id => document.getElementById(id);
export const esc = value => String(value ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;');

const paths = {
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  route: 'M4 6a2.5 2.5 0 1 0 5 0 2.5 2.5 0 1 0-5 0 M15 18a2.5 2.5 0 1 0 5 0 2.5 2.5 0 1 0-5 0 M12 6h5a3 3 0 0 1 0 6H7a3 3 0 0 0 0 6h5',
  network: 'M9 2h6v6H9z M2 16h6v6H2z M16 16h6v6h-6z M12 8v4 M5 16v-4h14v4',
  terminal: 'M4 4h16q2 0 2 2v12q0 2-2 2H4q-2 0-2-2V6q0-2 2-2z M6 9l3 3-3 3 M12 15h5',
  settings: 'M10 2h4l.6 2.4 2 .9 2.2-1.1 2.6 3.7L20 9.7v4.6l1.4 1.8-2.6 3.7-2.2-1.1-2 .9L14 22h-4l-.6-2.4-2-.9-2.2 1.1-2.6-3.7L4 14.3V9.7L2.6 8l2.6-3.8 2.2 1.1 2-.9z M8.5 12a3.5 3.5 0 1 0 7 0 3.5 3.5 0 1 0-7 0',
  sun: 'M7 12a5 5 0 1 0 10 0 5 5 0 1 0-10 0 M12 1v2m0 18v2M1 12h2m18 0h2M4 4l1.5 1.5m13 13L20 20M4 20l1.5-1.5m13-13L20 4',
  moon: 'M20.8 14.4A9.2 9.2 0 0 1 9.6 3.2a9.2 9.2 0 1 0 11.2 11.2z',
  refresh: 'M3 11a9 9 0 0 1 15-6l3 3m0-5v5h-5 M21 13a9 9 0 0 1-15 6l-3-3m0 5v-5h5',
  plus: 'M12 4v16M4 12h16', close: 'M5 5l14 14M5 19 19 5', right: 'M9 5l7 7-7 7',
  code: 'M7 6l-6 6 6 6m10-12 6 6-6 6M14 3l-4 18',
  down: 'M12 2v13m-5-5 5 5 5-5M3 15v5h18v-5',
  up: 'M12 15V2m-5 5 5-5 5 5M3 15v5h18v-5',
  expand: 'M3 9V3h6m6 0h6v6M3 15v6h6m6 0h6v-6',
  search: 'M3 10.5a7.5 7.5 0 1 0 15 0 7.5 7.5 0 1 0-15 0M16 16l5 5',
  pause: 'M8 5v14m8-14v14', play: 'M6 4v16l14-8z',
  copy: 'M8 8h13v13H8z M15 5V3H3v12h2',
  edit: 'M15 5l4 4M4 20l4-.8L21 6l-4-4L4 15zM12 20h9',
  trash: 'M3 6h18M9 6V3h6v3m-10 0 1 15h12l1-15M10 10v7m4-7v7',
  save: 'M3 3h14l4 4v14H3zM8 3v6h8V3M7 21v-8h10v8',
  server: 'M4 3h16q1 0 1 1v5q0 1-1 1H4q-1 0-1-1V4q0-1 1-1zM4 14h16q1 0 1 1v5q0 1-1 1H4q-1 0-1-1v-5q0-1 1-1zM7 6.5h.2M7 17.5h.2',
  monitor: 'M2 4h20v13H2zM12 17v4M8 21h8',
  clock: 'M3 12a9 9 0 1 0 18 0 9 9 0 1 0-18 0M12 7v5l3 2',
};

export function icon(name, size = 17) {
  return `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85"
    stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[name]}"/></svg>`;
}

// A stacked pair of forwarding chevrons, also printed on the gateway in the topology.
const mark = '<path d="M2 2h11l9 10-9 10H2l9-10zM15 2h8l9 10-9 10h-8l9-10z"/>';
const palette = [
  ['#c5baff', '#8e75ff', '#5934f3'], ['#b2dcff', '#69aaff', '#2168eb'],
  ['#a1f7e7', '#48dec3', '#00a789'], ['#ffdaaa', '#ffab65', '#ff7831']
];

function gradients(id, [light, mid, deep]) {
  return `<defs>
    <linearGradient id="top${id}" x2=".8" y2="1"><stop stop-color="${light}"/><stop offset="1" stop-color="${mid}"/></linearGradient>
    <linearGradient id="side${id}" x2="1" y2=".2"><stop stop-color="${mid}"/><stop offset=".55" stop-color="${deep}"/><stop offset="1" stop-color="${mid}"/></linearGradient>
    <linearGradient id="face${id}" x2=".7" y2="1"><stop stop-color="${mid}"/><stop offset="1" stop-color="${deep}"/></linearGradient>
  </defs>`;
}

function plate(id, y, top = 'top') {
  return `<g transform="translate(0 ${y})">
    <path d="M14 0v9q0 3 4 5l36 19q6 3 12 0l36-19q4-2 4-5V0" fill="url(#side${id})"/>
    <path d="M18-5l36-19q6-3 12 0l36 19q8 5 0 10L66 24q-6 3-12 0L18 5q-8-5 0-10Z"
      fill="url(#${top}${id})" stroke="white" stroke-width="1" stroke-opacity=".6"/>
  </g>`;
}

function cube(x, y) {
  return `<g transform="translate(${x} ${y})" stroke="white" stroke-opacity=".45" stroke-linejoin="round">
    <path fill="url(#top1)" d="M0-22 20-11 0 0-20-11z"/>
    <path fill="url(#side1)" d="M0 0 20-11V12L0 23z"/>
    <path fill="url(#top1)" d="M0 0-20-11V12L0 23z"/></g>`;
}

function illustration(id) {
  let shape;
  if (id === 0) {
    shape = plate(id, 64) + plate(id, 48) + plate(id, 32, 'face');
  } else if (id === 1) {
    shape = `<path d="M31 65 60 41 90 65 60 82Z" stroke="#639eff" stroke-width="3" fill="none"/>`
      + cube(60, 29) + cube(30, 66) + cube(90, 66);
  } else {
    shape = plate(id, 64) + `<path fill="none" stroke="white" opacity=".8" stroke-width="2" d="M28 64l32 17 32-17"/>
      <g transform="${id === 2 ? 'translate(0 76) scale(1 -1)' : 'translate(0 1)'}">
        <path d="M56 5 64 8 90 38 82 41H71v21l-8 4-16-3-1-25H28z" fill="url(#side${id})"/>
        <path d="M56 5 82 41 64 39v27l-17-3V37L28 35z" fill="url(#top${id})" stroke="white" stroke-opacity=".55"/>
      </g>`;
  }
  return `<svg class="art" viewBox="0 0 120 108" aria-hidden="true">${gradients(id, palette[id])}
    <g fill="${palette[id][1]}">
      <ellipse cx="60" cy="83" rx="41" ry="13" opacity=".2" style="filter:blur(6px)"/>
      <path d="M13 18v8m-4-4h8m87 5v8m-4-4h8M11 83v5m-2.5-2.5h5" stroke="${palette[id][1]}" stroke-width="1.5"/>
      <circle cx="84" cy="10" r="2"/><circle cx="101" cy="87" r="2.5"/></g>${shape}</svg>`;
}

export function decorate() {
  byId('mark').innerHTML = `<svg width="37" height="32" viewBox="0 0 34 24" aria-hidden="true" fill="url(#faceLogo)">${gradients('Logo', palette[0])}${mark}</svg>`;
  document.querySelectorAll('[data-icon]').forEach(node => node.insertAdjacentHTML('afterbegin', icon(node.dataset.icon)));
  document.querySelectorAll('.metrics article').forEach((node, id) => node.insertAdjacentHTML('beforeend', illustration(id)));
}

const gateway = `<svg class="gateway" viewBox="0 0 120 108" aria-hidden="true">
  ${gradients('Hub', ['#e5deff', '#987bff', '#4825de'])}
  ${[66, 49, 32].map(y => plate('Hub', y, y === 32 ? 'face' : 'top') +
    `<path stroke="#bcfff7" stroke-width="2.6" stroke-linecap="round" d="M88 ${y + 17}h.1m5-2.6h.1m5-2.6h.1"/>`).join('')}
  <g fill="white" transform="matrix(.88 -.47 .89 .47 34 34)">${mark}</g></svg>`;

export const protocolNames = {
  TcpServer: 'TCP 服务端', TcpClient: 'TCP 客户端', Udp: 'UDP', HttpServer: 'HTTP 服务端',
  HttpWebhook: 'HTTP Webhook', MqttBroker: 'MQTT Broker', Mqtt: 'MQTT 客户端'
};

export function address(endpoint) {
  if (endpoint.protocol === 'HttpWebhook') return endpoint.httpUrl;
  if (endpoint.protocol === 'Mqtt') return `${endpoint.mqttBrokerHost}:${endpoint.mqttBrokerPort}`;
  const path = endpoint.protocol === 'HttpServer' ? endpoint.httpPath : '';
  return `${endpoint.host ?? endpoint.listenIp}:${endpoint.port}${path}`;
}

function endpointNode(endpoint, source) {
  const name = protocolNames[endpoint.protocol];
  const description = endpoint.name || name;
  return `<div class="node ${source ? 'source' : 'target'}" title="${esc(endpoint.summary)}">
    <div class="node-name">${icon(source ? 'server' : 'monitor', 20)}<b>${esc(description)}</b></div>
    <code>${esc(address(endpoint))}</code>
  </div>`;
}

function wire(reply) {
  return `<div class="wire"><i></i>${reply ? '<i class="reverse"></i>' : ''}</div>`;
}

export function diagram(rule, state) {
  if (!rule) return '<div class="empty">新建规则后可查看转发拓扑</div>';
  const targets = rule.targets.filter(target => target.enabled);
  const reply = targets.some(target => target.allowReply);
  const outputs = targets.map(target => `<div class="output">${wire(target.allowReply)}${endpointNode(target, false)}</div>`);
  return `<div class="graph">
    <div class="flow">
      <div class="input">${endpointNode(rule.source, true)}${wire(reply)}</div>
      <div class="hub">${gateway}<b>IoTForwarder</b><span>${state}</span></div>
      <div class="outputs">${outputs.join('') || '<div class="muted">无启用目标</div>'}</div>
    </div></div>
    <div class="legend"><i></i>数据转发 ${reply ? '<i class="reverse"></i>允许回传' : ''}</div>`;
}
