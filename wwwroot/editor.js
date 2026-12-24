import { byId, esc, icon, protocolNames } from './visuals.js';

const dialog = byId('editor');
const fields = byId('fields');
const form = byId('editForm');
const errors = byId('editError');
const save = byId('save');

function newTarget() {
  return {
    name: '目标服务', enabled: true, protocol: 'TcpClient', allowReply: true, payloadFormat: 'Raw',
    host: '127.0.0.1', port: 16001, connectTimeoutMs: 5000, writeTimeoutMs: 5000, queueCapacity: 256,
    autoReconnect: true, reconnectIntervalMs: 3000, httpUrl: 'http://127.0.0.1:8080/ingest', httpMethod: 'POST',
    mqttBrokerHost: '127.0.0.1', mqttBrokerPort: 1883, mqttPubTopic: 'iot/forward/{rule}', mqttQos: 0
  };
}

function newRule(config) {
  const ports = new Set([config.webUi.port, ...config.rules.map(rule => rule.source.port)]);
  let port = 16000;
  while (ports.has(port) || port === 16001) port++;
  return {
    name: `转发规则 ${config.rules.length + 1}`, enabled: true,
    source: {
      protocol: 'TcpServer', listenIp: '0.0.0.0', port, framing: 'None', idleTimeoutMs: 50,
      udpSessionTimeoutSec: 120, httpPath: '/ingest', httpMethod: 'POST', httpWaitReplyMs: 0,
      mqttBrokerHost: '127.0.0.1', mqttBrokerPort: 1883, mqttSubTopic: 'iot/up/#', mqttQos: 0
    },
    targets: [newTarget()]
  };
}

// Bind fields to a private draft. Changing protocol only replaces its own endpoint fields.
function control(model, key, title, type = 'text', options = {}) {
  const label = document.createElement('label');
  const input = document.createElement(type === 'select' ? 'select' : 'input');
  if (type === 'select') {
    for (const value of options) input.add(new Option(protocolNames[value] || value, value));
    if (model[key] != null && ![...input.options].some(option => option.value === String(model[key]))) {
      input.add(new Option(model[key], model[key]));
    }
  } else {
    input.type = type;
    if (type === 'number') input.required = true;
    for (const [name, value] of Object.entries(options)) input.setAttribute(name, value);
  }
  if (type === 'checkbox') {
    input.checked = !!model[key];
    label.className = 'check';
    label.append(input, title);
  } else {
    input.value = model[key] ?? '';
    label.append(title, input);
  }
  input.name = key;
  input.oninput = () => {
    if (type === 'checkbox') model[key] = input.checked;
    else if (type === 'number' || key === 'mqttQos') model[key] = Number(input.value);
    else model[key] = input.value;
  };
  return label;
}

function controls(model, ...definitions) {
  const grid = document.createElement('div');
  grid.className = 'fields';
  grid.append(...definitions.map(definition => control(model, ...definition)));
  return grid;
}

const portRange = { min: 1, max: 65535 };
const listen = [['listenIp', '监听 IP', 'text', { list: 'ips' }], ['port', '监听端口', 'number', portRange]];
const sources = ['TcpServer', 'Udp', 'HttpServer', 'Mqtt', 'MqttBroker'];
const targets = ['TcpClient', 'Udp', 'HttpWebhook', 'Mqtt'];

function endpoint(model, source) {
  const section = document.createElement('div');
  const protocol = control(model, 'protocol', source ? '入口协议' : '目标协议', 'select', source ? sources : targets);
  const details = document.createElement('div');
  section.append(protocol, details);
  function update() {
    const kind = model.protocol;
    const definitions = [];
    if (source && kind !== 'Mqtt') definitions.push(...listen);
    if (kind === 'TcpServer') {
      definitions.push(['framing', 'TCP 拆包模式', 'select', ['None', 'Line', 'IdleTimeout']],
        ['idleTimeoutMs', '空闲合包时间 (ms)', 'number', { min: 0 }]);
    } else if (source && kind === 'Udp') {
      definitions.push(['udpSessionTimeoutSec', '会话超时 (秒)', 'number', { min: 0 }]);
    } else if (kind === 'HttpServer') {
      definitions.push(['httpPath', 'HTTP 路径'], ['httpMethod', '请求方法', 'select', ['POST', 'PUT', 'ANY']],
        ['httpWaitReplyMs', '等待回传 (ms，0 为异步)', 'number', { min: 0 }]);
    } else if (kind === 'HttpWebhook') {
      definitions.push(['httpUrl', '目标 HTTP URL', 'url'],
        ['httpMethod', '请求方法', 'select', ['POST', 'PUT', 'GET', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS']]);
    } else if (kind === 'Mqtt' || kind === 'MqttBroker') {
      if (kind === 'Mqtt') {
        definitions.push(['mqttBrokerHost', 'Broker 主机'], ['mqttBrokerPort', 'Broker 端口', 'number', portRange],
          ['mqttClientId', '客户端 ID'], ['mqttUseTls', '使用 TLS', 'checkbox']);
      }
      definitions.push(['mqttSubTopic', source ? '订阅主题' : '回传订阅主题 (可选)'],
        ['mqttPubTopic', source ? '回传主题 (可选)' : '发布主题'], ['mqttUsername', '用户名'],
        ['mqttPassword', '密码', 'password', { autocomplete: 'new-password' }], ['mqttQos', 'QoS', 'select', [0, 1, 2]]);
      if (!source) definitions.push(['mqttRetain', '保留消息 Retain', 'checkbox']);
    } else {
      definitions.push(['host', '目标 IP / 主机'], ['port', '目标端口', 'number', portRange]);
    }
    details.replaceChildren(controls(model, ...definitions));
    if (kind === 'TcpServer') {
      details.insertAdjacentHTML('beforeend', '<small>None 透传 · Line 按行拆包 · IdleTimeout 空闲合包</small>');
    }
  }
  protocol.querySelector('select').onchange = update;
  update();
  return section;
}

function targetSection(rule, target) {
  const block = document.createElement('section');
  block.innerHTML = `<div class="row"><h3>输出目标</h3><button type="button" class="link danger">${icon('trash')}删除目标</button></div>`;
  block.querySelector('button').onclick = () => {
    rule.targets.splice(rule.targets.indexOf(target), 1);
    block.remove();
  };
  block.append(controls(target, ['name', '目标名称'], ['enabled', '启用目标', 'checkbox']), endpoint(target, false),
    controls(target, ['payloadFormat', '载荷格式', 'select', ['Raw', 'HexText', 'Utf8Text', 'HexJson', 'Base64Json']],
      ['allowReply', '允许回传', 'checkbox']));
  const advanced = document.createElement('details');
  advanced.innerHTML = '<summary>队列、超时与重连</summary>';
  advanced.append(controls(target, ['queueCapacity', '队列容量', 'number', { min: 16, max: 10000 }],
    ['connectTimeoutMs', '连接超时 (ms)', 'number', { min: 500 }], ['writeTimeoutMs', '发送超时 (ms)', 'number', { min: 500 }],
    ['reconnectIntervalMs', '重连间隔 (ms)', 'number', { min: 500 }], ['autoReconnect', '自动重连', 'checkbox']));
  block.append(advanced);
  return block;
}

function ruleFields(rule) {
  fields.append(controls(rule, ['name', '规则名称'], ['enabled', '启用规则', 'checkbox']));
  const input = document.createElement('section');
  input.innerHTML = '<h3>数据入口</h3>';
  input.append(endpoint(rule.source, true));
  const add = document.createElement('button');
  add.type = 'button';
  add.innerHTML = icon('plus') + '添加目标';
  add.onclick = () => {
    const target = newTarget();
    rule.targets.push(target);
    const node = targetSection(rule, target);
    add.before(node);
    node.querySelector('input').focus();
  };
  fields.append(input, ...rule.targets.map(target => targetSection(rule, target)), add);
}

function settingsFields({ webUi, logging }) {
  fields.innerHTML = '<h3>Web 管理端</h3><small>管理端开关、监听 IP 和端口变更需重启进程。远程访问时请设置令牌。</small>';
  fields.append(controls(webUi, ['enabled', '启用 Web 管理端', 'checkbox'],
    ['accessToken', '访问令牌 (留空免鉴权)', 'password', { autocomplete: 'new-password' }], ...listen));
  fields.insertAdjacentHTML('beforeend', '<h3>日志设置</h3>');
  fields.append(controls(logging, ['logPayload', '记录报文内容', 'checkbox'], ['hexDisplay', 'HEX 显示', 'checkbox'],
    ['maxDisplayBytes', '单包显示字节', 'number', { min: 32, max: 4096 }],
    ['maxMemoryLogs', '内存日志条数', 'number', { min: 100, max: 10000 }],
    ['logToFile', '写入日志文件', 'checkbox'], ['logDirectory', '日志目录']));
}

export function edit(config, mode, submit, index) {
  const draft = structuredClone(config);
  fields.replaceChildren();
  errors.hidden = true;
  dialog.classList.toggle('raw', mode === 'json');
  const titles = { json: '原始 JSON', settings: '全局配置', create: '新建规则', rule: '编辑规则' };
  byId('editorTitle').textContent = titles[mode];
  if (mode === 'settings') settingsFields(draft);
  else if (mode === 'json') {
    fields.innerHTML = '<textarea aria-label="配置 JSON" spellcheck="false"></textarea>';
    fields.firstChild.value = JSON.stringify(draft, null, 2);
  } else {
    if (mode === 'create') index = draft.rules.push(newRule(draft)) - 1;
    ruleFields(draft.rules[index]);
  }
  form.onsubmit = async event => {
    event.preventDefault();
    if (save.disabled) return;
    errors.hidden = true;
    try {
      const payload = mode === 'json' ? JSON.parse(fields.firstChild.value) : draft;
      if (!payload || Array.isArray(payload) || typeof payload !== 'object') throw new Error('配置应为 JSON 对象');
      form.inert = true;
      save.disabled = true;
      save.textContent = '正在保存…';
      await submit(payload, config);
      dialog.close();
    } catch (error) {
      errors.textContent = error.message;
      errors.hidden = false;
    } finally {
      form.inert = false;
      save.disabled = false;
      save.innerHTML = icon('save') + '保存并重启引擎';
    }
  };
  dialog.showModal();
  fields.scrollTop = 0;
  fields.querySelector('input,textarea')?.focus();
}

byId('close').onclick = byId('cancel').onclick = () => dialog.close();
dialog.oncancel = event => { if (save.disabled) event.preventDefault(); };
dialog.onclose = () => {
  fields.replaceChildren();
  form.onsubmit = null;
};
