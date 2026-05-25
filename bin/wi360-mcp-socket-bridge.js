#!/usr/bin/env node
import { io } from 'socket.io-client';

const bridgeUrl = process.env.WI360_MCP_BRIDGE_URL;
const sessionId = process.env.WI360_MCP_SESSION_ID;
const sessionKey = process.env.WI360_MCP_SESSION_KEY;
const desktop = process.env.WI360_MCP_DESKTOP || 'unknown-desktop';

const fail = (message) => {
  process.stderr.write(`[wi360-mcp-socket-bridge] ${message}\n`);
  process.exit(1);
};

if (!bridgeUrl) fail('WI360_MCP_BRIDGE_URL is required');
if (!sessionId) fail('WI360_MCP_SESSION_ID is required');
if (!sessionKey) fail('WI360_MCP_SESSION_KEY is required');

const socket = io(bridgeUrl, {
  transports: ['websocket'],
  reconnection: false,
  timeout: 15000,
  auth: {
    mcp_session_id: sessionId,
    mcp_session_key: sessionKey,
  },
});

let attached = false;
const pendingChunks = [];

const forwardChunk = (chunk) => {
  socket.emit('mcp-client-message', {
    session_id: sessionId,
    session_key: sessionKey,
    data: chunk.toString('utf8'),
  }, (reply = {}) => {
    if (reply && reply.success === false) {
      fail(reply.error || 'failed to forward MCP message');
    }
  });
};

socket.on('connect', () => {
  socket.emit('mcp-session-attach', {
    session_id: sessionId,
    session_key: sessionKey,
  }, (reply = {}) => {
    if (!reply.success) {
      fail(reply.error || 'failed to attach MCP session');
    }
    attached = true;
    while (pendingChunks.length > 0) {
      forwardChunk(pendingChunks.shift());
    }
    process.stderr.write(`[wi360-mcp-socket-bridge] attached ${desktop} until ${reply.expires_at || 'unknown'}\n`);
    process.stdin.resume();
  });
});

socket.on('connect_error', (error) => {
  fail(`connect failed: ${error.message || error}`);
});

socket.on('mcp-server-message', (message = {}) => {
  if (message.session_id !== sessionId) return;
  process.stdout.write(String(message.data || ''));
});

socket.on('mcp-server-stderr', (message = {}) => {
  if (message.session_id !== sessionId) return;
  process.stderr.write(String(message.data || ''));
  if (!String(message.data || '').endsWith('\n')) process.stderr.write('\n');
});

socket.on('mcp-session-error', (message = {}) => {
  fail(message.error || 'remote MCP session error');
});

socket.on('mcp-session-closed', (message = {}) => {
  if (message.session_id && message.session_id !== sessionId) return;
  process.stderr.write('[wi360-mcp-socket-bridge] remote MCP session closed\n');
  process.exit(0);
});

process.stdin.pause();
process.stdin.on('data', (chunk) => {
  if (!attached) {
    pendingChunks.push(Buffer.from(chunk));
    return;
  }
  forwardChunk(chunk);
});

process.stdin.on('end', () => {
  socket.close();
});

process.on('SIGINT', () => {
  socket.close();
  process.exit(130);
});

process.on('SIGTERM', () => {
  socket.close();
  process.exit(143);
});
