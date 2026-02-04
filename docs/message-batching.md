# 消息批处理机制

## 概述

为了提高效率和减少 API 调用，bridge 实现了消息批处理机制，可以将短时间内收到的多条消息合并成一次 OpenClaw 调用。

## 工作原理

### 1. 消息队列

每个会话（sessionKey）有独立的消息队列：

```
lark:oc_chat1  →  [msg1, msg2, msg3]  →  批处理
lark:oc_chat2  →  [msg4, msg5]        →  批处理
```

### 2. 时间窗口

收到第一条消息后，启动定时器（默认 1 秒），收集这段时间内的所有消息：

```
t=0ms    msg1 到达  → 启动定时器（1000ms）
t=200ms  msg2 到达  → 重置定时器（1000ms）
t=500ms  msg3 到达  → 重置定时器（1000ms）
t=1500ms 定时器触发 → 批量处理 [msg1, msg2, msg3]
```

### 3. 批量限制

当队列中的消息达到最大数量（默认 5 条）时，立即处理，不等待定时器：

```
msg1, msg2, msg3, msg4, msg5 → 立即处理（批量已满）
```

### 4. 消息合并

多条消息合并成一条发送给 OpenClaw：

**单条消息：**
```
Hello
```

**批量消息：**
```
[11:23] [用户A]: Hello
[11:23] [用户B]: Hi there
[11:24] [用户A]: How are you?
```

## 配置

在 `.env` 文件中配置：

```bash
# 时间窗口（毫秒），默认 1000ms
LARK_BATCH_WINDOW_MS=1000

# 每批最多消息数，默认 5 条
LARK_MAX_BATCH_SIZE=5
```

### 参数调优

**时间窗口（BATCH_WINDOW_MS）：**
- 过小（< 500ms）：批处理效果不明显，消息还是会分散处理
- 过大（> 3000ms）：用户等待时间太长，体验差
- 推荐：1000-2000ms

**批量大小（MAX_BATCH_SIZE）：**
- 过小（< 3）：批处理效果有限
- 过大（> 10）：单次调用包含太多消息，OpenClaw 处理时间长
- 推荐：3-7 条

## 场景示例

### 场景 1：群聊快速讨论

```
[11:23:01] Alice: 这个问题怎么解决？
[11:23:02] Bob: 我也遇到了
[11:23:03] Alice: 有人知道吗？
```

**不使用批处理：**
- 3 次 OpenClaw 调用
- 3 条回复

**使用批处理：**
- 1 次 OpenClaw 调用（包含所有 3 条消息）
- 1 条综合回复

### 场景 2：多人同时提问

```
[11:23:01] Alice: API 怎么用？
[11:23:01] Bob: 文档在哪？
[11:23:02] Carol: 有示例吗？
```

**批处理合并：**
```
[11:23] Alice: API 怎么用？
[11:23] Bob: 文档在哪？
[11:23] Carol: 有示例吗？
```

OpenClaw 可以一次性回答所有问题。

### 场景 3：私聊连续消息

```
[11:23:01] 用户: 我想问一下
[11:23:02] 用户: 关于部署的问题
[11:23:03] 用户: 怎么配置环境变量
```

**批处理合并：**
```
[11:23] 我想问一下
[11:23] 关于部署的问题
[11:23] 怎么配置环境变量
```

避免了不完整的回复。

## 优势

1. **减少 API 调用**：多条消息 → 1 次调用
2. **降低成本**：减少 OpenClaw API 使用量
3. **更好的上下文**：OpenClaw 一次性看到所有消息
4. **避免碎片化回复**：用户输入多条消息时不会收到多次回复
5. **减少并发压力**：避免大量并发 WebSocket 连接

## 实现细节

### MessageQueue 类

```javascript
class MessageQueue {
  constructor() {
    this.queues = new Map(); // sessionKey -> queue
  }

  add(sessionKey, messageData) {
    // 添加消息到队列
    // 重置或启动定时器
    // 检查批量大小
  }

  async processBatch(sessionKey) {
    // 处理一批消息
    // 合并消息
    // 调用 OpenClaw
    // 发送回复
  }
}
```

### 消息数据结构

```javascript
{
  messageId: 'om_xxx',
  chatId: 'oc_xxx',
  chatType: 'group',
  threadId: 'xxx',
  text: '[用户A]: Hello',
  attachments: [...],
  senderLabel: '用户A',
  timestamp: 1234567890
}
```

### 回复策略

- 回复发送到批次中**最后一条消息**
- 保持线程上下文（如果在线程中）

## 日志示例

```
[QUEUE] Added message to lark:oc_xxx, queue size: 1
[QUEUE] Added message to lark:oc_xxx, queue size: 2
[QUEUE] Added message to lark:oc_xxx, queue size: 3
[QUEUE] Processing batch for lark:oc_xxx, 3 messages
[BATCH] Combined 3 messages into one (245 chars, 0 attachments)
[BATCH] Preview: [11:23] Alice: Hello\n[11:23] Bob: Hi\n[11:24] Alice: How are you?...
[BATCH] Got reply: Hi everyone! Let me address all your questions...
[BATCH] Sending reply to last message: om_xxx
[BATCH] Reply sent: om_yyy
```

## 注意事项

1. **不同会话隔离**：每个 sessionKey 独立批处理
2. **顺序保证**：同一会话的消息按到达顺序处理
3. **并发控制**：同一会话的批次按顺序处理，不并发
4. **附件处理**：所有消息的附件（图片）都会包含在批次中

## 禁用批处理

如果不需要批处理，设置：

```bash
LARK_BATCH_WINDOW_MS=0
LARK_MAX_BATCH_SIZE=1
```

这样每条消息会立即单独处理。

## 性能对比

**不使用批处理：**
- 10 条消息 = 10 次 API 调用
- 10 次 WebSocket 连接
- 10 条回复

**使用批处理（窗口 1s，批量 5）：**
- 10 条消息 = 2 次 API 调用（2 批）
- 2 次 WebSocket 连接
- 2 条综合回复

**效率提升：80%**

## 未来改进

1. **智能批处理**：根据消息内容判断是否适合批处理
2. **优先级队列**：重要消息优先处理
3. **会话间负载均衡**：多个会话并发处理
4. **动态调整**：根据负载自动调整窗口大小
