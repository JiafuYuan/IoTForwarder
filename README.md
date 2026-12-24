# IoTForwarder 多协议数据转发网关

基于 `.NET 8` 的跨平台（Windows / Linux）轻量级数据转发服务，支持 **TCP、UDP、HTTP、MQTT** 四种协议任意互转与一对多广播转发。

---

## 一、核心特性

- **多协议任意互转**：入口（Source）支持 `TcpServer` / `Udp` / `HttpServer`（支持同端口多路径路由）/ `Mqtt`（客户端模式）/ `MqttBroker`（内置 MQTT 服务端模式），输出目标（Target）支持 `TcpClient` / `Udp` / `HttpWebhook` / `Mqtt`，单条规则支持 **1 入口 → N 个不同协议目标** 同时转发。
- **双向回传与只读镜像**：每个目标独立配置 `allowReply`，可实现“主业务服双向通信 + 测试服/抓包服务只读镜像”，避免多目标回包冲突。
- **故障隔离**：每个目标拥有独立有界发送队列（`Channel`）与写入超时，单个慢目标或断连目标不会阻塞其他正常目标及入口读取。
- **纯配置文件驱动 + 自动热重载**：唯一配置源为 `config.json`。无论通过 Web 页面保存，还是在 Linux 下直接 `vim config.json`，程序都会先校验合法性，校验通过后自动平滑重启转发引擎；校验失败则保留旧配置继续运行。
- **内置可选 Web 配置端**：前端页面内嵌于可执行文件中（零外部依赖、完全离线可用），支持可视化规则编辑、原始 JSON 编辑、活跃会话管理与实时 SSE 日志流；生产环境可通过配置或 `--no-web` 彻底关闭 Web 端口。
- **单文件跨平台部署**：支持 `win-x64` / `linux-x64` 自包含单文件发布，原生集成 Linux `systemd` 与 Windows Service 托管。

---

## 二、快速启动

### 1. 命令行参数

| 参数 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `--config <路径>` 或 `-c <路径>` | 指定配置文件路径（文件不存在时自动生成默认配置） | 程序同级目录 `config.json` |
| `--no-web` | 强制关闭内置 Web 管理端，纯后台无界面运行 | 由 `config.json` 的 `webUi.enabled` 决定 |

### 2. 启动示例

**Windows：**
```powershell
# 默认启动（自动开启 Web 配置页 http://127.0.0.1:16099）
.\IoTForwarder.exe

# 指定配置并关闭 Web 界面
.\IoTForwarder.exe --config D:\iot\config.json --no-web
```

**Linux：**
```bash
chmod +x ./IoTForwarder

# 默认启动
./IoTForwarder --config /opt/iotforwarder/config.json

# 纯无界面后台启动
./IoTForwarder --config /opt/iotforwarder/config.json --no-web
```

---

## 三、Web 配置管理端使用说明

默认地址：`http://127.0.0.1:16099`

1. **规则配置**：可视化修改全局设置、增删转发规则与目标；点击右上角 **“保存并重启服务”** 后，后端会校验并原子写入 `config.json`，同时自动重启转发引擎生效。
2. **运行监控与日志**：查看各规则运行状态、实时吞吐速率（`B/s`）、活跃会话列表（支持手动踢出断开）及 SSE 实时日志（支持关键字过滤、暂停刷新、一键复制）。
3. **原始 JSON**：直接编辑完整 `config.json` 并一键保存应用。
4. **远程管理安全**：如需从局域网访问 Web 界面，可将 `webUi.listenIp` 改为 `0.0.0.0`，并务必设置 `webUi.accessToken`（如 `"MySecretToken"`）。访问接口需携带请求头 `X-Access-Token` 或在页面顶部弹出的令牌栏输入。
   > 注意：修改 `webUi.enabled` / `webUi.listenIp` / `webUi.port` 后，需要重启一次 `IoTForwarder` 进程才能更换 Web 监听端口；转发规则的增删改均为实时热生效，无需重启进程。

---

## 四、`config.json` 配置字段详解

### 1. 全局配置

| 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `webUi.enabled` | bool | `true` | 是否开启内置 Web 管理端（设为 `false` 则不监听任何管理端口） |
| `webUi.listenIp` | string | `"127.0.0.1"` | Web 管理端监听 IP |
| `webUi.port` | int | `16099` | Web 管理端端口 |
| `webUi.accessToken` | string | `""` | 访问令牌，留空不鉴权 |
| `logging.logPayload` | bool | `true` | 是否记录转发报文内容（高吞吐生产环境建议关闭以减少 CPU/磁盘开销） |
| `logging.hexDisplay` | bool | `true` | 报文日志按 HEX 十六进制显示（`false` 则按 UTF-8 文本显示） |
| `logging.maxDisplayBytes` | int | `256` | 单条日志最多展示的字节数（32 ~ 4096） |
| `logging.maxMemoryLogs` | int | `1000` | Web 界面内存保留的最大日志条数 |
| `logging.logToFile` | bool | `true` | 是否写入按天滚动的本地日志文件 |
| `logging.logDirectory` | string | `"logs"` | 日志目录（相对路径基于程序目录，支持绝对路径） |

### 2. 入口配置 (`rules[].source`)

| 协议 (`protocol`) | 关键字段 | 说明 |
| :--- | :--- | :--- |
| **`TcpServer`** | `listenIp`, `port`, `framing`, `idleTimeoutMs` | `framing` 支持 `None`（透传）、`Line`（按 `\n` 拆包）、`IdleTimeout`（空闲 `idleTimeoutMs` 毫秒合并为一帧，适合二进制物联网报文转 HTTP/MQTT） |
| **`Udp`** | `listenIp`, `port`, `udpSessionTimeoutSec` | 按远端 `IP:Port` 维护虚拟会话，超时无流量自动清理（默认 120 秒） |
| **`HttpServer`** | `listenIp`, `port`, `httpPath`, `httpMethod`, `httpWaitReplyMs` | **支持多条规则共用同一 `listenIp:port` 按不同 `httpPath` 分发**；`httpMethod` 支持 `POST`/`PUT`/`ANY`；`httpWaitReplyMs = 0` 时立即返回 `202 Accepted`（异步转发）；`> 0` 时等待目标回传并作为 HTTP 响应返回（超时返回 `504`） |
| **`Mqtt`** | `mqttBrokerHost`, `mqttBrokerPort`, `mqttSubTopic`, `mqttPubTopic`, `mqttQos`, `mqttUsername`, `mqttPassword`, `mqttUseTls` | **MQTT 客户端模式**：连接外部 Broker（如 EMQX / Mosquitto）并订阅 `mqttSubTopic` 作为入站数据；若配置了 `mqttPubTopic`，目标回传数据会发布到该主题 |
| **`MqttBroker`** | `listenIp`, `port`, `mqttSubTopic`, `mqttPubTopic`, `mqttQos`, `mqttUsername`, `mqttPassword` | **内置 MQTT 服务端模式**：直接在本机端口启动轻量 MQTT Broker，无需额外部署 Mosquitto/EMQX；匹配 `mqttSubTopic`（支持 `+`/`#` 通配符，留空为 `#`）的设备上报消息会自动转发到目标；配置 `mqttPubTopic`（支持 `{session}`/`{rule}`）可将目标回包下发给设备 |

### 3. 目标配置 (`rules[].targets[]`)

| 公共字段 | 说明 |
| :--- | :--- |
| `name` / `enabled` | 目标备注名 / 是否启用 |
| `protocol` | `TcpClient` / `Udp` / `HttpWebhook` / `Mqtt` |
| `allowReply` | `true` 允许将目标返回的数据回写给入口；`false` 为单向只读镜像 |
| `payloadFormat` | 见下方“载荷封装格式” |
| `queueCapacity` | 目标独立发送队列容量（默认 `256`，队满丢弃最旧消息，保护主链路） |
| `connectTimeoutMs` / `writeTimeoutMs` | 连接/发送超时毫秒数（默认 `5000`） |

**载荷封装格式 (`payloadFormat`)：**

| 格式 | Content-Type | 说明 |
| :--- | :--- | :--- |
| `Raw` | `application/octet-stream` | 原始字节流透传（TCP/UDP 互转默认） |
| `HexText` | `text/plain` | 转为大写空格分隔的 HEX 字符串（如 `AA 55 01 02`） |
| `Utf8Text` | `text/plain` | 按 UTF-8 文本透传 |
| `HexJson` | `application/json` | 封装为 JSON：`{"ruleId","ruleName","session","sourceProtocol","source","timestamp","length","hex","metadata"}` |
| `Base64Json` | `application/json` | 封装为 JSON，二进制内容放在 `base64` 字段中 |

**MQTT 发布主题模板变量 (`mqttPubTopic`)：**
支持 `{rule}` / `{ruleId}`、`{session}`、`{source}` 自动替换，例如 `sat/up/{rule}/{session}`。

---

## 五、典型场景配置示例

### 示例 1：TCP → TCP 主服双向 + 测试服只读镜像 + MQTT 旁路推送

```json
{
  "webUi": { "enabled": true, "listenIp": "127.0.0.1", "port": 16099, "accessToken": "" },
  "logging": { "logPayload": true, "hexDisplay": true, "logToFile": true, "logDirectory": "logs" },
  "rules": [
    {
      "id": "sat-tcp-main",
      "name": "卫星终端 TCP 转发",
      "enabled": true,
      "source": {
        "protocol": "TcpServer",
        "listenIp": "0.0.0.0",
        "port": 16000,
        "framing": "IdleTimeout",
        "idleTimeoutMs": 50
      },
      "targets": [
        {
          "id": "prod-tcp",
          "name": "生产主服务",
          "enabled": true,
          "protocol": "TcpClient",
          "host": "10.0.0.10",
          "port": 16001,
          "allowReply": true,
          "payloadFormat": "Raw"
        },
        {
          "id": "test-mirror",
          "name": "测试环境镜像",
          "enabled": true,
          "protocol": "TcpClient",
          "host": "10.0.0.20",
          "port": 16001,
          "allowReply": false,
          "payloadFormat": "Raw"
        },
        {
          "id": "mqtt-bus",
          "name": "MQTT 数据总线",
          "enabled": true,
          "protocol": "Mqtt",
          "mqttBrokerHost": "10.0.0.30",
          "mqttBrokerPort": 1883,
          "mqttPubTopic": "sat/up/{session}",
          "mqttQos": 0,
          "allowReply": false,
          "payloadFormat": "HexJson"
        }
      ]
    }
  ]
}
```

### 示例 2：UDP 设备数据 → HTTP Webhook 推送

```json
{
  "id": "udp-to-http",
  "name": "UDP 上报转 HTTP",
  "enabled": true,
  "source": {
    "protocol": "Udp",
    "listenIp": "0.0.0.0",
    "port": 17000,
    "udpSessionTimeoutSec": 120
  },
  "targets": [
    {
      "id": "webhook-1",
      "name": "业务入库接口",
      "enabled": true,
      "protocol": "HttpWebhook",
      "httpUrl": "http://127.0.0.1:8080/api/iot/ingest",
      "httpMethod": "POST",
      "httpHeaders": { "Authorization": "Bearer your-token" },
      "allowReply": false,
      "payloadFormat": "HexJson"
    }
  ]
}
```

### 示例 3：HTTP 请求同步透传给 TCP 服务并等待回包

```json
{
  "id": "http-sync-tcp",
  "name": "HTTP 同步下发指令",
  "enabled": true,
  "source": {
    "protocol": "HttpServer",
    "listenIp": "0.0.0.0",
    "port": 18080,
    "httpPath": "/cmd",
    "httpMethod": "POST",
    "httpWaitReplyMs": 3000
  },
  "targets": [
    {
      "id": "device-gateway",
      "name": "下游 TCP 网关",
      "enabled": true,
      "protocol": "TcpClient",
      "host": "127.0.0.1",
      "port": 19000,
      "allowReply": true,
      "payloadFormat": "Raw"
    }
  ]
}
```

---

## 六、生产部署指南

### Linux (`systemd` 守护服务)

```bash
# 1. 解压上传至 /opt/iotforwarder
sudo mkdir -p /opt/iotforwarder
sudo cp IoTForwarder /opt/iotforwarder/
sudo chmod +x /opt/iotforwarder/IoTForwarder

# 2. 安装并启动 systemd 服务
sudo cp iotforwarder.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now iotforwarder

# 3. 常用运维命令
sudo systemctl status iotforwarder
sudo journalctl -u iotforwarder -f

# 4. 修改配置（保存后自动热重载，无需重启 systemd）
sudo vim /opt/iotforwarder/config.json
```

### Windows Service

以管理员身份打开 PowerShell：
```powershell
sc.exe create IoTForwarder binPath= "C:\IoTForwarder\IoTForwarder.exe --config C:\IoTForwarder\config.json" start= auto
sc.exe start IoTForwarder

# 停止与卸载
sc.exe stop IoTForwarder
sc.exe delete IoTForwarder
```

---

## 七、常见问题排查

1. **配置保存提示“检测到自环转发”**：目标地址与同一条规则的监听端口形成了回环（如 `0.0.0.0:16000 -> 127.0.0.1:16000`），请修改目标端口或目标主机 IP。
2. **Linux 下访问不到 Web 页面**：默认 `webUi.listenIp` 为 `127.0.0.1`（仅本机可访问）。远程访问需改为 `0.0.0.0`、配置 `accessToken`，并放行防火墙端口（如 `ufw allow 16099/tcp`）。
3. **高并发压测优化**：建议在 `config.json` 中关闭 `logging.logPayload = false`，并根据吞吐适当调大目标的 `queueCapacity`（如 `1024`）。

---

## 八、构建与打包

在 Windows PowerShell 7 中运行以下命令，可生成 Windows 与 Linux x64 自包含单文件发布包及 SHA-256 校验文件。

```powershell
./scripts/Publish.ps1
```

默认产物位于 `publish/v1.0.1/`。只构建一个平台可指定 `-Runtime win-x64` 或 `-Runtime linux-x64`。自定义产物目录可使用 `-OutputDirectory`。Linux 包为 `.tar.gz`，保留主程序可执行权限。
