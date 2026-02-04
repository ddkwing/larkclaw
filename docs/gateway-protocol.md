# OpenClaw Gateway Protocol

Bridge 与 OpenClaw Gateway 之间通过 WebSocket 进行通信，使用 JSON 格式的消息。

## 连接流程

### 1. 建立 WebSocket 连接

```javascript
const ws = new WebSocket(`ws://127.0.0.1:${GATEWAY_PORT}`);
// 默认端口: 18789
```

### 2. 握手 - Connect Challenge

**收到 (from Gateway):**
```json
{
  "type": "event",
  "event": "connect.challenge"
}
```

**响应 (to Gateway):**
```json
{
  "type": "req",
  "id": "connect",
  "method": "connect",
  "params": {
    "minProtocol": 3,
    "maxProtocol": 3,
    "client": {
      "id": "gateway-client",
      "version": "0.2.0",
      "platform": "linux",
      "mode": "backend"
    },
    "role": "operator",
    "scopes": ["operator.read", "operator.write"],
    "auth": {
      "token": "your_gateway_token"
    },
    "locale": "en-US",
    "userAgent": "lark-openclaw-bridge"
  }
}
```

### 3. 连接响应

**收到 (from Gateway):**
```json
{
  "type": "res",
  "id": "connect",
  "ok": true,
  "payload": {}
}
```

如果失败：
```json
{
  "type": "res",
  "id": "connect",
  "ok": false,
  "error": {
    "message": "Authentication failed"
  }
}
```

## Agent 调用流程

### 1. 发送用户消息给 Agent

**发送 (to Gateway):**
```json
{
  "type": "req",
  "id": "agent",
  "method": "agent",
  "params": {
    "message": "用户的消息内容",
    "agentId": "main",
    "sessionKey": "lark:oc_8eec624b37db099aba789f4a4a38ac38",
    "deliver": false,
    "idempotencyKey": "uuid-here",
    "attachments": [
      {
        "mimeType": "image/png",
        "content": "base64-encoded-image-data"
      }
    ]
  }
}
```

**参数说明:**
- `message` (string, 必需): 用户消息内容
- `agentId` (string, 必需): Agent ID，默认 "main"
- `sessionKey` (string, 必需): 会话标识，格式: `lark:{chat_id}`
- `deliver` (boolean): 是否立即推送，通常为 false
- `idempotencyKey` (string): 幂等性 UUID
- `attachments` (array, 可选): 附件列表（图片等）
  - `mimeType`: MIME 类型
  - `content`: Base64 编码的内容（不含 `data:` 前缀）

### 2. Agent 响应确认

**收到 (from Gateway):**
```json
{
  "type": "res",
  "id": "agent",
  "ok": true,
  "payload": {
    "runId": "run_abc123xyz"
  }
}
```

如果失败：
```json
{
  "type": "res",
  "id": "agent",
  "ok": false,
  "error": {
    "message": "Error description"
  }
}
```

### 3. Agent 流式输出

**收到 (from Gateway) - Assistant 流:**
```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "assistant",
    "data": {
      "delta": "这是"
    }
  }
}
```

```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "assistant",
    "data": {
      "delta": "流式"
    }
  }
}
```

```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "assistant",
    "data": {
      "delta": "输出"
    }
  }
}
```

**或者完整文本 (非流式):**
```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "assistant",
    "data": {
      "text": "完整的回复内容"
    }
  }
}
```

### 4. Agent 生命周期事件

**完成:**
```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "lifecycle",
    "data": {
      "phase": "end"
    }
  }
}
```

**错误:**
```json
{
  "type": "event",
  "event": "agent",
  "payload": {
    "runId": "run_abc123xyz",
    "stream": "lifecycle",
    "data": {
      "phase": "error",
      "message": "Error description"
    }
  }
}
```

## 特殊回复

### NO_REPLY

当 Agent 判断不需要回复时，可能返回：
```
NO_REPLY
```

Bridge 收到此回复后不会发送消息到 Lark。

### HEARTBEAT_OK

心跳消息的响应：
```
HEARTBEAT_OK
```

Bridge 会忽略此回复。

## 会话键 (Session Key)

会话键用于关联同一对话的多条消息，格式：

```
lark:{chat_id}
```

示例：
```
lark:oc_8eec624b37db099aba789f4a4a38ac38
```

所有来自同一个 Lark 聊天的消息使用相同的 sessionKey，这样 OpenClaw 可以：
- 维护对话历史
- 记住上下文
- 支持多轮对话

## 附件格式

### 图片附件

从 Lark 下载的图片需要转换为 OpenClaw 支持的格式：

```javascript
attachments: [
  {
    mimeType: "image/png",      // 或 "image/jpeg"
    content: "iVBORw0KGgoAAAA..."  // Base64，不含 data: 前缀
  }
]
```

**注意：**
- 不要包含 `data:image/png;base64,` 前缀
- 直接使用纯 Base64 字符串

## 错误处理

### 连接错误

```javascript
ws.on('error', (e) => {
  console.error('[ERROR] WebSocket error:', e.message);
});
```

### 超时

默认没有设置超时，WebSocket 会一直保持连接直到收到 `lifecycle: end` 或 `error`。

### 断开重连

每次调用 `askOpenClaw` 都会建立新的 WebSocket 连接，用完即关闭，不复用连接。

## 完整示例

```javascript
async function askOpenClaw({ message, attachments, sessionKey }) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:18789`);
    let runId = null;
    let buf = '';

    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString());

      // 1. 握手
      if (msg.type === 'event' && msg.event === 'connect.challenge') {
        ws.send(JSON.stringify({
          type: 'req',
          id: 'connect',
          method: 'connect',
          params: { /* ... */ }
        }));
      }

      // 2. 发送消息
      if (msg.type === 'res' && msg.id === 'connect' && msg.ok) {
        ws.send(JSON.stringify({
          type: 'req',
          id: 'agent',
          method: 'agent',
          params: {
            message,
            agentId: 'main',
            sessionKey,
            deliver: false,
            idempotencyKey: uuid(),
            attachments
          }
        }));
      }

      // 3. 接收 runId
      if (msg.type === 'res' && msg.id === 'agent' && msg.ok) {
        runId = msg.payload.runId;
      }

      // 4. 流式输出
      if (msg.type === 'event' && msg.event === 'agent') {
        const p = msg.payload;
        if (p.runId === runId) {
          if (p.stream === 'assistant') {
            if (p.data.text) buf = p.data.text;
            if (p.data.delta) buf += p.data.delta;
          }
          if (p.stream === 'lifecycle') {
            if (p.data.phase === 'end') {
              ws.close();
              resolve(buf.trim());
            }
            if (p.data.phase === 'error') {
              ws.close();
              reject(new Error(p.data.message));
            }
          }
        }
      }
    });

    ws.on('error', reject);
  });
}
```

## 参考

- OpenClaw Gateway 默认端口: 18789
- Gateway 配置: `~/.openclaw/openclaw.json`
- Gateway Token: `openclaw.json` 中的 `gateway.auth.token`
