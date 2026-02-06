/**
 * Lark/Feishu ↔ OpenClaw Bridge (Webhook Mode)
 *
 * For Lark international which doesn't support WebSocket long-connection.
 * Receives messages via HTTP webhook, forwards to OpenClaw Gateway.
 *
 * Supports: text, post (rich text with images), image messages
 *
 * Usage:
 *   LARK_APP_ID=cli_xxx WEBHOOK_PORT=3000 node bridge-webhook.mjs
 */

import * as Lark from '@larksuiteoapi/node-sdk';
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import crypto from 'node:crypto';
import WebSocket from 'ws';
import { isLarkIP } from './lark-ip-whitelist.js';
import { uploadImage, parseMedia } from './send-image-helper.mjs';

// ─── Logging Helpers ─────────────────────────────────────────────

function log(...args) {
  const now = new Date();
  const timestamp = now.toISOString().replace('T', ' ').substring(0, 23);
  console.log(`[${timestamp}]`, ...args);
}

function logError(...args) {
  const now = new Date();
  const timestamp = now.toISOString().replace('T', ' ').substring(0, 23);
  console.error(`[${timestamp}]`, ...args);
}

// ─── Config ──────────────────────────────────────────────────────

const APP_ID = process.env.LARK_APP_ID;
const APP_SECRET = process.env.LARK_APP_SECRET;
const OPENCLAW_CONFIG_PATH = resolve(process.env.OPENCLAW_CONFIG_PATH || '~/.openclaw/openclaw.json');
const OPENCLAW_AGENT_ID = process.env.OPENCLAW_AGENT_ID || 'main';
const WEBHOOK_PORT = Number(process.env.WEBHOOK_PORT || 3000);
const VERIFICATION_TOKEN = process.env.LARK_VERIFICATION_TOKEN || '';
const ENCRYPT_KEY = process.env.LARK_ENCRYPT_KEY || '';
const OWNER_USER_ID = process.env.LARK_OWNER_USER_ID || 'tx'; // TX's user_id
const ENABLE_REACTION = process.env.LARK_ENABLE_REACTION === 'true'; // Default: false
const BATCH_WINDOW_MS = Number(process.env.LARK_BATCH_WINDOW_MS || 1000); // Batch time window
const MAX_BATCH_SIZE = Number(process.env.LARK_MAX_BATCH_SIZE || 5); // Max messages per batch

// Special control messages that should not trigger responses
const CONTROL_MESSAGES = new Set(['NO', 'NO_REPLY', 'HEARTBEAT_OK']);

// ─── Message Queue & Batch Processing ────────────────────────────

class MessageQueue {
  constructor() {
    this.queues = new Map(); // sessionKey -> { messages: [], timer: null, processing: false }
  }

  add(sessionKey, messageData) {
    if (!this.queues.has(sessionKey)) {
      this.queues.set(sessionKey, {
        messages: [],
        timer: null,
        processing: false
      });
    }

    const queue = this.queues.get(sessionKey);
    queue.messages.push(messageData);

    log(`[QUEUE] Added message to ${sessionKey}, queue size: ${queue.messages.length}`);

    // Clear existing timer
    if (queue.timer) {
      clearTimeout(queue.timer);
    }

    // Process immediately if batch is full
    if (queue.messages.length >= MAX_BATCH_SIZE) {
      log(`[QUEUE] Batch full (${MAX_BATCH_SIZE}), processing immediately`);
      this.processBatch(sessionKey);
    } else {
      // Set timer to process after window
      queue.timer = setTimeout(() => {
        this.processBatch(sessionKey);
      }, BATCH_WINDOW_MS);
    }
  }

  async processBatch(sessionKey) {
    const queue = this.queues.get(sessionKey);
    if (!queue || queue.processing || queue.messages.length === 0) {
      return;
    }

    queue.processing = true;
    const batch = [...queue.messages];
    queue.messages = [];
    if (queue.timer) {
      clearTimeout(queue.timer);
      queue.timer = null;
    }

    log(`[QUEUE] Processing batch for ${sessionKey}, ${batch.length} messages`);

    try {
      await processBatchedMessages(sessionKey, batch);
    } catch (e) {
      logError(`[QUEUE] Error processing batch:`, e.message);
    } finally {
      queue.processing = false;

      // Process next batch if more messages arrived
      if (queue.messages.length > 0) {
        log(`[QUEUE] More messages queued, scheduling next batch`);
        queue.timer = setTimeout(() => {
          this.processBatch(sessionKey);
        }, BATCH_WINDOW_MS);
      }
    }
  }
}

const messageQueue = new MessageQueue();

// ─── Message Formatting ──────────────────────────────────────────

/**
 * Format a single message with JSON metadata + content
 * @param {Object} msg - Message object
 * @param {Object} rawEvent - Lark raw event object
 * @returns {string} Formatted message string
 */
function formatMessage(msg, rawEvent) {
  // Get create time and format as ISO 8601 in UTC+8 timezone
  const createTimeMs = rawEvent?.message?.create_time || String(msg.timestamp);
  const date = new Date(parseInt(createTimeMs));

  // Convert to UTC+8 (Asia/Shanghai)
  const utc8Date = new Date(date.getTime() + (8 * 60 * 60 * 1000));

  // Format: yyyy-MM-DDThh:mm:ss+08:00 (ISO 8601)
  const year = utc8Date.getUTCFullYear();
  const month = String(utc8Date.getUTCMonth() + 1).padStart(2, '0');
  const day = String(utc8Date.getUTCDate()).padStart(2, '0');
  const hours = String(utc8Date.getUTCHours()).padStart(2, '0');
  const minutes = String(utc8Date.getUTCMinutes()).padStart(2, '0');
  const seconds = String(utc8Date.getUTCSeconds()).padStart(2, '0');
  const createTimeStr = `${year}-${month}-${day}T${hours}:${minutes}:${seconds}+08:00`;

  // Build JSON metadata (7 fields)
  const metadata = {
    message_id: msg.messageId,
    chat_type: msg.chatType || '',
    open_id: rawEvent?.sender?.sender_id?.open_id || '',
    create_time: createTimeStr,
    root_id: msg.rootId || '',
    parent_id: msg.parentId || '',
    thread_id: msg.threadId || ''
  };

  // Compact JSON (no formatting)
  const metadataLine = JSON.stringify(metadata);

  // Message content (already includes sender info like [TX]: ...)
  const content = msg.text;

  return `${metadataLine}\n${content}`;
}

/**
 * Combine multiple messages with 2 blank lines between them
 * @param {Array} batch - Message batch
 * @returns {string} Combined message string
 */
function combineBatchMessages(batch) {
  if (batch.length === 0) return '';

  if (batch.length === 1) {
    // Single message
    return formatMessage(batch[0], batch[0].rawEvent);
  }

  // Multiple messages, separated by 2 blank lines (3 newlines)
  return batch
    .map(msg => formatMessage(msg, msg.rawEvent))
    .join('\n\n\n');
}

/**
 * Parse OpenClaw reply to extract target message_id
 * Format: @REPLY_TO: <message_id>\n<content>
 * @param {string} reply - OpenClaw reply text
 * @param {Array} batch - Message batch
 * @returns {{ targetMessageId: string, content: string }}
 */
function parseReplyTarget(reply, batch) {
  // Match @REPLY_TO: <message_id>
  const match = reply.match(/^@REPLY_TO:\s*(\S+)\s*\n([\s\S]*)$/);

  if (match) {
    const targetId = match[1];
    const content = match[2].trim();

    // Validate message_id is in batch
    const targetMsg = batch.find(msg => msg.messageId === targetId);
    if (targetMsg) {
      log(`[BATCH] Target message specified: ${targetId}`);
      return { targetMessageId: targetId, content };
    } else {
      log(`[BATCH] Invalid message_id: ${targetId}, using last message`);
    }
  }

  // Default: use last message
  return {
    targetMessageId: batch[batch.length - 1].messageId,
    content: reply
  };
}

// ─── Batch Message Processor ─────────────────────────────────────

async function processBatchedMessages(sessionKey, batch) {
  if (batch.length === 0) return;

  // Combine messages using new format (JSON metadata + content)
  const combinedMessage = combineBatchMessages(batch);

  // Collect all attachments
  const allAttachments = batch.flatMap(msg => msg.attachments || []);

  log(`[BATCH] Combined ${batch.length} messages into one (${combinedMessage.length} chars, ${allAttachments.length} attachments)`);
  log(`[BATCH] First 200 chars:\n${combinedMessage.substring(0, 200)}...`);

  let reply = '';
  try {
    reply = await askOpenClaw({
      message: combinedMessage,
      attachments: allAttachments,
      sessionKey
    });
    log('[BATCH] Got reply:', reply ? reply.substring(0, 100) : '(empty)');
  } catch (e) {
    reply = `(System error) ${e?.message || String(e)}`;
    logError('[BATCH] askOpenClaw failed:', e.message);
  }

  // Check if we should send reply
  if (!reply || CONTROL_MESSAGES.has(reply)) {
    log('[BATCH] Not sending reply (control message or empty)');
    return;
  }

  // Parse reply target (support @REPLY_TO: <message_id>)
  const { targetMessageId, content } = parseReplyTarget(reply, batch);

  // Find target message
  const targetMsg = batch.find(msg => msg.messageId === targetMessageId);
  if (!targetMsg) {
    logError('[BATCH] Target message not found:', targetMessageId);
    return;
  }

  try {
    log(`[BATCH] Sending reply to message: ${targetMsg.messageId}`);

    // Check if reply contains media (image)
    const { text, mediaPath } = parseMedia(content);
    
    let replyData;
    
    if (mediaPath) {
      // Upload image and send as image message
      log('[MEDIA] Detected image:', mediaPath);
      try {
        const token = await getTenantToken();
        if (!token) {
          throw new Error('Failed to get tenant token');
        }
        
        const imageKey = await uploadImage(mediaPath, token);
        log('[MEDIA] Uploaded image, key:', imageKey);
        
        replyData = {
          msg_type: 'image',
          content: JSON.stringify({ image_key: imageKey })
        };
      } catch (err) {
        logError('[MEDIA] Failed to upload image:', err.message);
        // Fallback to text with error message
        replyData = {
          msg_type: 'text',
          content: JSON.stringify({ text: `${text}\n\n[Failed to send image: ${err.message}]` })
        };
      }
    } else {
      // Regular text message
      replyData = {
        msg_type: 'text',
        content: JSON.stringify({ text })
      };
    }

    // Thread decision:
    // 1. If chat is p2p (private chat) → always simple reply
    // 2. If already in a thread → continue in thread
    // 3. If message has parentId (is a reply) → simple reply
    // 4. Otherwise (original message) → check length
    //    - Long message (>40 chars) → create new thread
    //    - Short message (≤40 chars) → simple reply

    if (targetMsg.chatType === 'p2p') {
      // Private chat, always simple reply
      log('[THREAD] Simple reply (p2p chat)');
    } else if (targetMsg.threadId) {
      // Already in thread, continue the thread
      replyData.reply_in_thread = true;
      log('[THREAD] Continuing existing thread:', targetMsg.threadId);
    } else if (targetMsg.parentId) {
      // Message is a reply to another message, simple reply
      log('[THREAD] Simple reply (message has parentId)');
    } else {
      // Original message - check length
      const originalText = targetMsg.originalText || targetMsg.text;
      if (originalText && originalText.length > 40) {
        // Long message, create new thread
        replyData.reply_in_thread = true;
        log('[THREAD] Creating new thread for long message (', originalText.length, 'chars)');
      } else {
        // Short message, simple reply
        log('[THREAD] Simple reply for short message (', originalText?.length || 0, 'chars)');
      }
    }

    const result = await client.im.v1.message.reply({
      path: { message_id: targetMsg.messageId },
      data: replyData
    });

    log('[BATCH] Reply sent:', result?.data?.message_id);
  } catch (e) {
    logError('[BATCH] Failed to send reply:', e.message, e.response?.data || '');
  }
}

// ─── Helpers ─────────────────────────────────────────────────────

function resolve(p) {
  return p.replace(/^~/, os.homedir());
}

function mustRead(filePath, label) {
  const resolved = resolve(filePath);
  if (!fs.existsSync(resolved)) {
    logError(`[FATAL] ${label} not found: ${resolved}`);
    process.exit(1);
  }
  const val = fs.readFileSync(resolved, 'utf8').trim();
  if (!val) {
    logError(`[FATAL] ${label} is empty: ${resolved}`);
    process.exit(1);
  }
  return val;
}

const uuid = () => crypto.randomUUID();

// ─── Load secrets & config ───────────────────────────────────────

if (!APP_ID) {
  logError('[FATAL] LARK_APP_ID environment variable is required');
  process.exit(1);
}

if (!APP_SECRET) {
  logError('[FATAL] LARK_APP_SECRET environment variable is required');
  process.exit(1);
}

let clawdConfig;
try {
  clawdConfig = JSON.parse(mustRead(OPENCLAW_CONFIG_PATH, 'OpenClaw config'));
} catch {
  const legacyPath = resolve('~/.clawdbot/clawdbot.json');
  if (fs.existsSync(legacyPath)) {
    clawdConfig = JSON.parse(fs.readFileSync(legacyPath, 'utf8'));
  } else {
    logError('[FATAL] OpenClaw config not found');
    process.exit(1);
  }
}

const GATEWAY_PORT = clawdConfig?.gateway?.port || 18789;
const GATEWAY_TOKEN = clawdConfig?.gateway?.auth?.token;

if (!GATEWAY_TOKEN) {
  logError('[FATAL] gateway.auth.token missing in OpenClaw config');
  process.exit(1);
}

// ─── Feishu SDK setup (for sending replies) ──────────────────────

const client = new Lark.Client({
  appId: APP_ID,
  appSecret: APP_SECRET,
  domain: Lark.Domain.Lark,
  appType: Lark.AppType.SelfBuild,
});

// ─── Token cache for image downloads ─────────────────────────────

let tokenCache = { token: null, expireTime: 0 };

async function getTenantToken() {
  const now = Date.now() / 1000;
  if (tokenCache.token && tokenCache.expireTime > now) {
    return tokenCache.token;
  }
  
  try {
    const res = await fetch('https://open.larksuite.com/open-apis/auth/v3/tenant_access_token/internal', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ app_id: APP_ID, app_secret: APP_SECRET })
    });
    const data = await res.json();
    if (data.code === 0) {
      tokenCache.token = data.tenant_access_token;
      tokenCache.expireTime = now + data.expire - 60;
      return tokenCache.token;
    }
  } catch (e) {
    logError('[ERROR] Failed to get tenant token:', e.message);
  }
  return null;
}

// ─── User info cache & fetch ─────────────────────────────────────

const userInfoCache = new Map(); // user_id -> {name, isOwner, userId, openId}

async function getUserInfo(openId, userId) {
  // Use user_id as cache key (more stable and readable)
  const cacheKey = userId || openId;
  if (userInfoCache.has(cacheKey)) {
    return userInfoCache.get(cacheKey);
  }
  
  // Check if this is the owner (by user_id)
  const isOwner = userId === OWNER_USER_ID;
  
  // Try to fetch real name from Lark API (optional, fallback to user_id if fails)
  let name = userId || 'Unknown';
  try {
    const token = await getTenantToken();
    if (token) {
      const res = await fetch(`https://open.larksuite.com/open-apis/contact/v3/users/${openId}`, {
        headers: { 'Authorization': `Bearer ${token}` }
      });
      const data = await res.json();
      
      if (data.code === 0 && data.data?.user) {
        const user = data.data.user;
        name = user.name || user.en_name || userId || 'Unknown';
      }
    }
  } catch (e) {
    logError('[WARN] Failed to fetch user name, using user_id:', e.message);
  }
  
  const info = { name, isOwner, userId, openId };
  userInfoCache.set(cacheKey, info);
  log('[USER]', userId, '->', name, isOwner ? '(TX)' : '');
  
  return info;
}

// ─── Image download ──────────────────────────────────────────────

async function downloadImage(imageKey, messageId) {
  try {
    const token = await getTenantToken();
    if (!token) return null;
    
    const url = `https://open.larksuite.com/open-apis/im/v1/messages/${messageId}/resources/${imageKey}?type=image`;
    const res = await fetch(url, {
      headers: { 'Authorization': `Bearer ${token}` }
    });
    
    if (!res.ok) {
      logError('[WARN] Image download failed:', res.status, imageKey);
      return null;
    }
    
    const buffer = await res.arrayBuffer();
    const base64 = Buffer.from(buffer).toString('base64');
    const contentType = res.headers.get('content-type') || 'image/png';
    return { base64, contentType };
  } catch (e) {
    logError('[ERROR] Image download error:', e.message);
    return null;
  }
}

// ─── Parse post (rich text) content ──────────────────────────────

function parsePostContent(content) {
  const texts = [];
  const imageKeys = [];
  
  try {
    const parsed = typeof content === 'string' ? JSON.parse(content) : content;
    
    let contentBlocks = null;
    
    if (parsed.content && Array.isArray(parsed.content)) {
      contentBlocks = parsed.content;
    } else {
      for (const key of ['zh_cn', 'en_us', 'ja_jp', 'default']) {
        if (parsed[key]?.content) {
          contentBlocks = parsed[key].content;
          break;
        }
      }
    }
    
    if (!contentBlocks) return { texts, imageKeys };
    
    for (const paragraph of contentBlocks) {
      if (!Array.isArray(paragraph)) continue;
      
      for (const element of paragraph) {
        if (element.tag === 'text' && element.text) {
          texts.push(element.text);
        } else if (element.tag === 'img' && element.image_key) {
          imageKeys.push(element.image_key);
        } else if (element.tag === 'a' && element.text) {
          texts.push(element.href ? `[${element.text}](${element.href})` : element.text);
        }
      }
    }
  } catch (e) {
    logError('[ERROR] Post parsing error:', e.message);
  }
  
  return { texts, imageKeys };
}

// ─── Extract text from card message ──────────────────────────────

function extractCardText(cardContent) {
  const parts = [];

  try {
    // Handle template card with config
    if (cardContent.config) {
      parts.push('[Card with config]');
    }

    // Extract header title
    if (cardContent.header?.title) {
      const title = cardContent.header.title.content || cardContent.header.title.text || cardContent.header.title;
      if (typeof title === 'string') {
        parts.push(`Title: ${title}`);
      }
    }

    // Extract header template (subtitle)
    if (cardContent.header?.template) {
      parts.push(`Template: ${cardContent.header.template}`);
    }

    // Extract elements (can be nested array)
    if (Array.isArray(cardContent.elements)) {
      for (const element of cardContent.elements) {
        // Handle nested array structure
        if (Array.isArray(element)) {
          for (const subElement of element) {
            const text = extractElementText(subElement);
            if (text) parts.push(text);
          }
        } else {
          const text = extractElementText(element);
          if (text) parts.push(text);
        }
      }
    }

    // Extract card_link
    if (cardContent.card_link?.url) {
      parts.push(`Link: ${cardContent.card_link.url}`);
    }

    // If no structured data found, try to stringify key info
    if (parts.length === 0) {
      // Try to find any text-like fields at top level
      for (const [key, value] of Object.entries(cardContent)) {
        if (typeof value === 'string' && value.length > 0 && value.length < 500) {
          parts.push(`${key}: ${value}`);
        }
      }
    }
  } catch (e) {
    logError('[ERROR] Card text extraction error:', e.message);
  }

  // If still no content, provide a compact JSON representation
  if (parts.length === 0) {
    const compactJson = JSON.stringify(cardContent, null, 2);
    if (compactJson.length < 1000) {
      return `[Card]\n${compactJson}`;
    } else {
      // Too long, just show structure
      return `[Card] Fields: ${Object.keys(cardContent).join(', ')}`;
    }
  }

  return `[Card]\n${parts.join('\n')}`;
}

function extractElementText(element) {
  if (!element || typeof element !== 'object') return '';

  const tag = element.tag;

  // Text element with direct text property (common in Sentry cards)
  if (tag === 'text' && typeof element.text === 'string') {
    return element.text;
  }

  // Link element
  if (tag === 'a') {
    const linkText = element.text || element.href || '';
    if (element.href && linkText !== element.href) {
      return `${linkText} (${element.href})`;
    }
    return linkText;
  }

  // Plain text or lark_md with nested content
  if (element.text?.content) {
    return element.text.content;
  }

  // Direct text property (fallback)
  if (typeof element.text === 'string') {
    return element.text;
  }

  // Content property (for markdown, plain_text, etc.)
  if (element.content && typeof element.content === 'string') {
    return element.content;
  }

  // Markdown element
  if (tag === 'markdown' || tag === 'md') {
    return element.content || '';
  }

  // Div with text
  if (tag === 'div') {
    if (element.text) {
      if (typeof element.text === 'string') return element.text;
      if (element.text.content) return element.text.content;
    }
    // Div may have fields
    if (element.fields) {
      return element.fields.map(f => {
        if (f.text?.content) return f.text.content;
        if (typeof f.text === 'string') return f.text;
        return '';
      }).filter(Boolean).join(' | ');
    }
  }

  // Note element
  if (tag === 'note' && element.elements) {
    return element.elements.map(extractElementText).filter(Boolean).join(' ');
  }

  // Action (button) - extract label
  if (tag === 'action' && element.actions) {
    const labels = element.actions
      .map(a => a.text?.content || a.text)
      .filter(Boolean);
    if (labels.length > 0) {
      return `[Buttons]: ${labels.join(', ')}`;
    }
  }

  // Column set
  if (tag === 'column_set' && element.columns) {
    return element.columns.map(col =>
      extractElementText(col)
    ).filter(Boolean).join(' | ');
  }

  // Column
  if (tag === 'column' && element.elements) {
    return element.elements.map(extractElementText).filter(Boolean).join('\n');
  }

  // HR (separator) - ignore
  if (tag === 'hr') return '';

  // Recursively handle nested elements
  if (Array.isArray(element.fields)) {
    return element.fields.map(extractElementText).filter(Boolean).join('\n');
  }

  // Generic elements array
  if (Array.isArray(element.elements)) {
    return element.elements.map(extractElementText).filter(Boolean).join('\n');
  }

  return '';
}

// ─── Dedup ───────────────────────────────────────────────────────

const seen = new Map();
const SEEN_TTL_MS = 10 * 60 * 1000;

function isDuplicate(messageId) {
  const now = Date.now();
  for (const [k, ts] of seen) {
    if (now - ts > SEEN_TTL_MS) seen.delete(k);
  }
  if (!messageId) return false;
  if (seen.has(messageId)) return true;
  seen.set(messageId, now);
  return false;
}

// ─── Decrypt helper ──────────────────────────────────────────────

function decrypt(encrypt) {
  if (!ENCRYPT_KEY || !encrypt) return null;
  const key = crypto.createHash('sha256').update(ENCRYPT_KEY).digest();
  const encryptBuffer = Buffer.from(encrypt, 'base64');
  const iv = encryptBuffer.slice(0, 16);
  const encrypted = encryptBuffer.slice(16);
  const decipher = crypto.createDecipheriv('aes-256-cbc', key, iv);
  let decrypted = decipher.update(encrypted, undefined, 'utf8');
  decrypted += decipher.final('utf8');
  return JSON.parse(decrypted);
}

// ─── WebSocket Connection Manager with Auto-Reconnect ────────────

class GatewayConnection {
  constructor() {
    this.ws = null;
    this.connected = false;
    this.reconnectTimer = null;
    this.reconnectDelay = 1000; // Start with 1s
    this.maxReconnectDelay = 30000; // Max 30s
    this.pendingRequests = new Map(); // id -> { resolve, reject, timeout }
    this.runIdCallbacks = new Map(); // runId -> { resolve, buffer }
    this.messageId = 0;
    
    this.connect();
  }

  connect() {
    if (this.ws) {
      try { this.ws.close(); } catch {}
    }

    log('[WS] Connecting to Gateway...');
    this.ws = new WebSocket(`ws://127.0.0.1:${GATEWAY_PORT}`);
    
    this.ws.on('open', () => {
      log('[WS] Connection opened');
    });

    this.ws.on('error', (err) => {
      logError('[WS] Error:', err.message);
    });

    this.ws.on('close', () => {
      log('[WS] Connection closed, will reconnect...');
      this.connected = false;
      this.scheduleReconnect();
      
      // Reject all pending requests
      for (const [id, { reject, timeout }] of this.pendingRequests) {
        clearTimeout(timeout);
        reject(new Error('Connection closed'));
      }
      this.pendingRequests.clear();
    });

    this.ws.on('message', (raw) => {
      this.handleMessage(raw);
    });
  }

  scheduleReconnect() {
    if (this.reconnectTimer) return;
    
    log(`[WS] Reconnecting in ${this.reconnectDelay}ms...`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
      // Exponential backoff
      this.reconnectDelay = Math.min(this.reconnectDelay * 2, this.maxReconnectDelay);
    }, this.reconnectDelay);
  }

  handleMessage(raw) {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    // Connection challenge
    if (msg.type === 'event' && msg.event === 'connect.challenge') {
      this.ws.send(JSON.stringify({
        type: 'req',
        id: 'connect',
        method: 'connect',
        params: {
          minProtocol: 3,
          maxProtocol: 3,
          client: { id: 'gateway-client', version: '0.2.0', platform: 'linux', mode: 'backend' },
          role: 'operator',
          scopes: ['operator.read', 'operator.write'],
          auth: { token: GATEWAY_TOKEN },
          locale: 'en-US',
          userAgent: 'lark-openclaw-bridge',
        },
      }));
      return;
    }

    // Connection success
    if (msg.type === 'res' && msg.id === 'connect') {
      if (msg.ok) {
        log('[WS] Connected successfully');
        this.connected = true;
        this.reconnectDelay = 1000; // Reset backoff
      } else {
        logError('[WS] Connection failed:', msg.error?.message);
      }
      
      const pending = this.pendingRequests.get('connect');
      if (pending) {
        clearTimeout(pending.timeout);
        this.pendingRequests.delete('connect');
        if (msg.ok) pending.resolve();
        else pending.reject(new Error(msg.error?.message || 'connect failed'));
      }
      return;
    }

    // Handle responses to requests
    if (msg.type === 'res') {
      const pending = this.pendingRequests.get(msg.id);
      if (pending) {
        clearTimeout(pending.timeout);
        this.pendingRequests.delete(msg.id);
        
        if (msg.ok) {
          // For agent requests, store runId
          if (msg.id.startsWith('agent-') && msg.payload?.runId) {
            const runId = msg.payload.runId;
            this.runIdCallbacks.set(runId, {
              resolve: pending.resolve,
              buffer: ''
            });
          } else {
            pending.resolve(msg.payload);
          }
        } else {
          pending.reject(new Error(msg.error?.message || 'request failed'));
        }
      }
      return;
    }

    // Handle agent events
    if (msg.type === 'event' && msg.event === 'agent') {
      const p = msg.payload;
      if (!p || !p.runId) return;
      
      const callback = this.runIdCallbacks.get(p.runId);
      if (!callback) return;

      if (p.stream === 'assistant') {
        const d = p.data || {};
        if (typeof d.text === 'string') {
          log('[STREAM_CHUNK] Got text:', JSON.stringify(d.text), '| buffer before:', JSON.stringify(callback.buffer));
          callback.buffer = d.text;
          log('[STREAM_CHUNK] Buffer after text:', JSON.stringify(callback.buffer));
        }
        else if (typeof d.delta === 'string') {
          log('[STREAM_CHUNK] Got delta:', JSON.stringify(d.delta), '| buffer before:', JSON.stringify(callback.buffer));
          callback.buffer += d.delta;
          log('[STREAM_CHUNK] Buffer after delta:', JSON.stringify(callback.buffer));
        }
        return;
      }

      if (p.stream === 'lifecycle') {
        if (p.data?.phase === 'end') {
          this.runIdCallbacks.delete(p.runId);
          const rawBuffer = callback.buffer;
          const trimmedBuffer = rawBuffer.trim();
          log('[OPENCLAW_REPLY_DEBUG] Raw buffer length:', rawBuffer.length, 'Raw:', JSON.stringify(rawBuffer));
          log('[OPENCLAW_REPLY_DEBUG] Trimmed:', JSON.stringify(trimmedBuffer));
          callback.resolve(trimmedBuffer);
        }
        if (p.data?.phase === 'error') {
          this.runIdCallbacks.delete(p.runId);
          callback.reject(new Error(p.data?.message || 'agent error'));
        }
      }
    }
  }

  async ensureConnected() {
    if (this.connected) return;
    
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pendingRequests.delete('connect');
        reject(new Error('Connection timeout'));
      }, 10000);
      
      this.pendingRequests.set('connect', { resolve, reject, timeout });
    });
  }

  async send(method, params, timeoutMs = 60000) {
    await this.ensureConnected();
    
    const id = method === 'agent' ? `agent-${++this.messageId}` : `${method}-${++this.messageId}`;
    
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pendingRequests.delete(id);
        reject(new Error(`Request timeout: ${method}`));
      }, timeoutMs);
      
      this.pendingRequests.set(id, { resolve, reject, timeout });
      
      this.ws.send(JSON.stringify({
        type: 'req',
        id,
        method,
        params
      }));
    });
  }
}

// Global connection instance
const gatewayConn = new GatewayConnection();

// ─── Talk to OpenClaw Gateway (Updated to use persistent connection) ────

async function askOpenClaw({ message, attachments, sessionKey, rawEvent }) {
  const agentParams = {
    message,
    agentId: OPENCLAW_AGENT_ID,
    sessionKey,
    deliver: false,
    idempotencyKey: uuid(),
  };

  if (attachments && attachments.length > 0) {
    agentParams.attachments = attachments;
  }

  return gatewayConn.send('agent', agentParams);
}

// ─── Message handler ─────────────────────────────────────────────

async function handleMessageEvent(event) {
  try {
    // Log raw event JSON for debugging
    log('[RAW_EVENT]', JSON.stringify(event, null, 2));

    const message = event?.message;
    const sender = event?.sender;
    const chatId = message?.chat_id;
    const messageId = message?.message_id;
    const messageType = message?.message_type;
    const chatType = message?.chat_type; // 'p2p' or 'group'
    const rootId = message?.root_id || '';  // Thread root message ID
    const parentId = message?.parent_id || '';  // Parent message ID (for nested replies)
    const threadId = message?.thread_id || '';  // Thread ID (only exists if message is in a thread)

    // Extract sender information
    const senderOpenId = sender?.sender_id?.open_id || 'unknown';
    const senderUserId = sender?.sender_id?.user_id || '';

    if (!chatId) return;
    if (isDuplicate(messageId)) return;

    // IMPORTANT: Ignore messages sent by this bot itself to prevent infinite loops
    // Allow messages from other bots
    if (senderOpenId === APP_ID) {
      log('[SKIP] Ignoring message from this bot (self):', messageId);
      return;
    }

    const threadInfo = threadId ? ` thread:${threadId.slice(0, 8)}` : '';
    log('[MSG]', messageType, messageId, 'from', senderOpenId, threadInfo);
    log('[THREAD_DEBUG] rootId:', rootId, 'parentId:', parentId, 'threadId:', threadId);

    // Optionally add reaction to acknowledge receipt
    if (ENABLE_REACTION) {
      setImmediate(async () => {
        try {
          await client.im.v1.messageReaction.create({
            path: { message_id: messageId },
            data: { reaction_type: { emoji_type: 'OnIt' } } // 👌 On it
          });
          log('[REACTION] Added reaction to', messageId);
        } catch (e) {
          logError('[WARN] Failed to add reaction:', e.message, e.response?.data || '');
        }
      });
    }

    let text = '';
    let images = [];

    // Handle different message types
    if (messageType === 'text') {
      try {
        text = (JSON.parse(message.content)?.text || '').trim();
      } catch {
        return;
      }
      
    } else if (messageType === 'post') {
      // Rich text message
      const { texts, imageKeys } = parsePostContent(message.content);
      text = texts.join(' ').trim();
      
      // Download images
      for (const imageKey of imageKeys) {
        const imgData = await downloadImage(imageKey, messageId);
        if (imgData) {
          images.push(imgData);
        }
      }
      log('[POST] text:', text.substring(0, 50), 'images:', images.length);
      
    } else if (messageType === 'image') {
      // Single image message
      try {
        const content = JSON.parse(message.content || '{}');
        const imageKey = content.image_key;
        if (imageKey) {
          const imgData = await downloadImage(imageKey, messageId);
          if (imgData) {
            images.push(imgData);
          }
        }
      } catch (e) {
        logError('[ERROR] Image parse error:', e.message);
      }
      text = '[User sent an image]';

    } else if (messageType === 'interactive') {
      // Card message - extract text content
      try {
        const cardContent = JSON.parse(message.content || '{}');
        log('[CARD] Raw card structure:', JSON.stringify(cardContent, null, 2));
        text = extractCardText(cardContent);
        log('[CARD] Extracted text from card:', text);
      } catch (e) {
        logError('[ERROR] Card parse error:', e.message);
        text = '[User sent a card message - parse error]';
      }

    } else {
      // Unsupported message type
      log('[SKIP] Unsupported message type:', messageType);
      return;
    }

    if (!text && images.length === 0) return;

    // Get sender information (use user_id as primary identifier)
    const userInfo = await getUserInfo(senderOpenId, senderUserId);
    log('[SENDER]', userInfo.userId || senderUserId, userInfo.isOwner ? '(TX)' : '', 'name:', userInfo.name);

    // Group chat: check if we should respond
    if (chatType === 'group') {
      const mentions = Array.isArray(message?.mentions) ? message.mentions : [];

      // Replace @mention placeholders with @{user_id} format
      if (mentions.length > 0) {
        let processedText = text;
        mentions.forEach((mention, index) => {
          const placeholder = `@_user_${index + 1}`;
          const userId = mention.id?.user_id || mention.id?.open_id || 'unknown';
          processedText = processedText.replace(placeholder, `@{${userId}}`);
        });
        text = processedText;
      }

      // For images, always respond if there's an image
      // For text, filter out special control messages
      if (images.length === 0 && (!text || CONTROL_MESSAGES.has(text))) {
        return;
      }
    }

    // Build sessionKey for this chat
    const sessionKey = `lark:${chatId}`;

    // Build message and attachments for OpenClaw
    // message must be a string, images go in attachments
    let messageText = text || '[User sent an image]';

    // Add sender prefix for both p2p and group chats
    const senderLabel = userInfo.isOwner ? 'TX' : (userInfo.userId || userInfo.name);
    messageText = `[${senderLabel}]: ${messageText}`;
    
    const attachments = images.map(img => ({
      mimeType: img.contentType,
      content: img.base64  // base64 without data: prefix
    }));

    const threadLabel = rootId ? ' [in-thread]' : '';
    log('[MSG_DATA]', chatType, userInfo.isOwner ? '(TX)' : `(${userInfo.name})`, 'text:', messageText.substring(0, 50), 'attachments:', attachments.length, threadLabel);
    log('[SESSION]', sessionKey);

    // Add to message queue for batch processing
    messageQueue.add(sessionKey, {
      messageId,
      chatId,
      chatType,
      threadId,
      rootId,
      parentId,
      text: messageText,
      originalText: text || '[User sent an image]',  // Keep original text for topic detection
      attachments,
      timestamp: Date.now(),
      rawEvent: event  // Save raw event for metadata extraction
    });
  } catch (e) {
    logError('[ERROR] handleMessageEvent:', e);
  }
}

// ─── HTTP Server ─────────────────────────────────────────────────

const server = http.createServer(async (req, res) => {
  // IP Whitelist Check (except /health endpoint)
  if (req.url !== '/health') {
    const clientIp = req.headers['x-forwarded-for'] || req.headers['x-real-ip'] || req.socket.remoteAddress;
    if (!isLarkIP(clientIp)) {
      log('[SECURITY] Rejected request from non-Lark IP:', clientIp);
      res.writeHead(403, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Forbidden', message: 'IP not in whitelist' }));
      return;
    }
  }

  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', appId: APP_ID, supportedTypes: ['text', 'post', 'image'] }));
    return;
  }

  if (req.method !== 'POST' || !req.url?.startsWith('/webhook')) {
    res.writeHead(404);
    res.end('Not found');
    return;
  }

  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const body = Buffer.concat(chunks).toString('utf8');

  let data;
  try {
    data = JSON.parse(body);
  } catch {
    res.writeHead(400);
    res.end('Invalid JSON');
    return;
  }

  if (data.encrypt) {
    try {
      data = decrypt(data.encrypt);
    } catch (e) {
      logError('[ERROR] Decryption failed:', e.message);
      res.writeHead(400);
      res.end('Decryption failed');
      return;
    }
  }

  log('[EVENT]', data.type || data.header?.event_type || 'unknown');

  if (data.type === 'url_verification') {
    log('[OK] URL verification challenge received');
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ challenge: data.challenge }));
    return;
  }

  if (data.schema === '2.0' && data.header?.event_type === 'im.message.receive_v1') {
    res.writeHead(200);
    res.end('ok');
    handleMessageEvent(data.event);
    return;
  }

  if (data.event?.type === 'message') {
    res.writeHead(200);
    res.end('ok');
    handleMessageEvent({
      message: {
        chat_id: data.event.open_chat_id,
        message_id: data.event.open_message_id,
        message_type: data.event.msg_type,
        content: data.event.msg_type === 'text' ? JSON.stringify({ text: data.event.text_without_at_bot || data.event.text }) : null,
        chat_type: data.event.chat_type,
        mentions: data.event.open_id ? [{ id: data.event.open_id }] : [],
      }
    });
    return;
  }

  res.writeHead(200);
  res.end('ok');
});

server.listen(WEBHOOK_PORT, '0.0.0.0', () => {
  log(`[OK] Lark webhook bridge started`);
  log(`    App ID:    ${APP_ID}`);
  log(`    Port:      ${WEBHOOK_PORT}`);
  log(`    Supported: text, post (rich text), image, card`);
  log(`    Endpoint:  http://YOUR_IP:${WEBHOOK_PORT}/webhook`);
  log(`    Health:    http://YOUR_IP:${WEBHOOK_PORT}/health`);
});
