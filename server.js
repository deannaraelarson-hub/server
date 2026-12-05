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

  // ADMIN WEBRTC DIAGNOSTICS
 if (data.type === 'admin_webrtc_diagnostic') {
     if (!ws.isAdmin) return;

     logDB(
         '[ADMIN WEBRTC DIAGNOSTIC] ' +
         JSON.stringify(data.details || {})
     );

     return;
 }

 // ADMIN REGISTRATION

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
 SET last_seen = ?, status = 'Online'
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

// =====================================================
// WEBRTC SIGNALING - SINGLE PEER CONNECTION ARCHITECTURE
// Native Agent <----> Administrator Browser
// Server acts ONLY as a signaling relay.
// =====================================================


// Find an administrator by its WebSocket connection ID.
function findAdminByConnectionId(adminId) {
    for (const client of wss.clients) {
        if (
            client.readyState === WebSocket.OPEN &&
            client.isAdmin &&
            client.id === adminId
        ) {
            return client;
        }
    }

    return null;
}


// Find an agent by its unique ID.
function getConnectedAgent(uniqueId) {
    const target = findAgentByUniqueID(String(uniqueId));

    if (
        target &&
        target.readyState === WebSocket.OPEN
    ) {
        return target;
    }

    return null;
}


// Send signaling messages safely.
function relayWebRTCMessage(target, payload, description) {
    if (!target || target.readyState !== WebSocket.OPEN) {
        logDB('[WEBRTC ERROR] Relay destination unavailable: ' + description);
        return false;
    }

    try {
        sendMessage(target, payload);

        logDB('[WEBRTC RELAY] ' + description);

        return true;

    } catch (error) {
        logDB('[WEBRTC ERROR] Relay failed: ' + error.message);
        return false;
    }
}


// =====================================================
// ADMIN JOIN REQUEST
// =====================================================

if (data.type === 'join' || data.type === 'request_join') {

    if (!ws.isAdmin) {
        logDB('[JOIN ERROR] Non-administrator attempted to join an agent.');
        return;
    }

    const targetId = String(data.targetId || '').trim();

    if (!targetId) {
        logDB('[JOIN ERROR] Missing target agent ID.');
        return;
    }

    const targetWs = getConnectedAgent(targetId);

    if (!targetWs) {
        logDB('[JOIN ERROR] Agent not connected: ' + targetId);
        return;
    }

        // SESSION OWNERSHIP LOCK
    // Prevent another admin device from taking over this agent.

    if (targetWs.adminId) {
        const currentOwner = findAdminByConnectionId(targetWs.adminId);

        if (currentOwner && currentOwner.id !== ws.id) {
            logDB(
                `[SESSION LOCK] JOIN BLOCKED: Agent ${targetId} already owned by admin ${currentOwner.id}. Requesting admin: ${ws.id}`
            );

            sendMessage(ws, {
                type: 'join_rejected',
                targetId: targetId,
                reason: 'agent_already_in_session'
            });

            return;
        }

        if (currentOwner && currentOwner.id === ws.id) {
            logDB(
                `[SESSION LOCK] DUPLICATE JOIN BLOCKED: Agent ${targetId}, admin ${ws.id}, session ${targetWs.sessionId}`
            );

            sendMessage(ws, {
                type: 'join_already_active',
                targetId: targetId,
                sessionId: targetWs.sessionId
            });

            return;
        }

        if (!currentOwner) {
            logDB(
                `[SESSION LOCK] Clearing stale owner for agent ${targetId}: ${targetWs.adminId}`
            );

            targetWs.adminId = null;
            targetWs.sessionId = null;
        }
    }

    targetWs.adminId = ws.id;

    targetWs.sessionId =
        data.sessionId ||
        data.requestId ||
        `${ws.id}_${targetId}_${Date.now()}`;

    logDB(
        `[SESSION LOCK] SESSION CREATED: Agent ${targetId}, admin ${ws.id}, session ${targetWs.sessionId}`
    );

    logDB(
        '[JOIN] Administrator ' + ws.id +
        ' connected to agent ' + targetId
    );

    const joinMessage = {
        type: 'join',
        targetId: targetId,
        sessionId: targetWs.sessionId
    };

    relayWebRTCMessage(
        targetWs,
        joinMessage,
        'JOIN forwarded to agent: ' + targetId
    );

    if (data.type === 'request_join') {
        await logUserEvent(
            targetId,
            'ADMIN_JOIN',
            'Admin ' + ws.id + ' requested desktop access'
        );
    }

    return;
}


// =====================================================
// AGENT JOIN ACKNOWLEDGEMENT
// =====================================================

if (data.type === 'join_ack') {

    if (ws.isAdmin || !ws.uniqueId) {
        return;
    }

    const admin = findAdminByConnectionId(ws.adminId);

    if (!admin) {
        logDB('[JOIN ERROR] Administrator unavailable for agent: ' + ws.uniqueId);
        return;
    }

    relayWebRTCMessage(
        admin,
        {
            ...data,
            type: 'join_ack',
            targetId: ws.uniqueId,
            sessionId: ws.sessionId
        },
        'JOIN acknowledgement forwarded to administrator'
    );

    return;
}


// =====================================================
// AGENT -> ADMINISTRATOR: SDP OFFER
// =====================================================

if (data.type === 'offer') {

    if (ws.isAdmin || !ws.uniqueId) {
        logDB('[WEBRTC ERROR] Invalid agent offer source.');
        return;
    }

    const admin = findAdminByConnectionId(ws.adminId);

    if (!admin) {
        logDB('[WEBRTC ERROR] No administrator assigned to agent: ' + ws.uniqueId);
        return;
    }

    if (!data.sdp) {
        logDB('[WEBRTC ERROR] Agent offer has no SDP.');
        return;
    }

    logDB('[WEBRTC] Agent SDP offer received: ' + ws.uniqueId);

    relayWebRTCMessage(
        admin,
        {
            type: 'offer',
            sdp: data.sdp,
            id: ws.uniqueId,
            targetId: ws.uniqueId,
            sessionId: ws.sessionId
        },
        'Agent offer forwarded to administrator'
    );

    return;
}


// =====================================================
// ADMINISTRATOR -> AGENT: SDP ANSWER
// =====================================================

if (data.type === 'answer') {

    if (!ws.isAdmin) {
        logDB('[WEBRTC ERROR] Unauthorized SDP answer source.');
        return;
    }

    const targetId = String(data.targetId || '').trim();

    if (!targetId || !data.sdp) {
        logDB('[WEBRTC ERROR] Invalid administrator SDP answer.');
        return;
    }

    const targetWs = getConnectedAgent(targetId);

    if (!targetWs || targetWs.adminId !== ws.id) {
        logDB('[WEBRTC ERROR] SDP answer destination unavailable or unauthorized: ' + targetId);
        return;
    }

    logDB('[WEBRTC] Administrator SDP answer received for: ' + targetId);

    relayWebRTCMessage(
        targetWs,
        {
            type: 'answer',
            sdp: data.sdp,
            targetId: targetId,
            sessionId: targetWs.sessionId
        },
        'Administrator SDP answer forwarded to agent'
    );

    return;
}


// =====================================================
// ICE CANDIDATES - BOTH DIRECTIONS
// =====================================================

if (
    data.type === 'candidate' ||
    data.type === 'ice_candidate'
) {

    if (!data.candidate) {
        logDB('[WEBRTC WARN] Empty ICE candidate received.');
        return;
    }

    // AGENT -> ADMINISTRATOR
    if (!ws.isAdmin) {

        if (!ws.uniqueId) {
            logDB('[WEBRTC ERROR] ICE candidate from unidentified agent.');
            return;
        }

        const admin = findAdminByConnectionId(ws.adminId);

        if (!admin) {
            logDB('[WEBRTC WARN] Administrator unavailable for ICE candidate.');
            return;
        }

        relayWebRTCMessage(
            admin,
            {
                type: 'candidate',
                candidate: data.candidate,
                targetId: ws.uniqueId,
                sessionId: ws.sessionId
            },
            'Agent ICE candidate forwarded to administrator'
        );

        return;
    }


    // ADMINISTRATOR -> AGENT
    const targetId = String(data.targetId || '').trim();

    if (!targetId) {
        logDB('[WEBRTC ERROR] Administrator ICE candidate has no target ID.');
        return;
    }

    const targetWs = getConnectedAgent(targetId);

    if (!targetWs || targetWs.adminId !== ws.id) {
        logDB('[WEBRTC ERROR] ICE candidate destination unavailable or unauthorized: ' + targetId);
        return;
    }

    relayWebRTCMessage(
        targetWs,
        {
            type: 'ice_candidate',
            candidate: data.candidate,
            targetId: targetId,
            sessionId: targetWs.sessionId
        },
        'Administrator ICE candidate forwarded to agent'
    );

    return;
}




// =====================================================
// ADMINISTRATOR LEAVING
// Preserve WebRTC transport when admin ends viewing.
// =====================================================

if (
    data.type === 'leave' ||
    data.type === 'leave_session'
) {

    if (!ws.isAdmin) {
        logDB('[JOIN WARN] Leave command received from non-admin.');
        return;
    }

    const targetId = String(data.targetId || '').trim();

    if (!targetId) {
        logDB('[JOIN ERROR] Leave command missing target ID.');
        return;
    }

    const targetWs = getConnectedAgent(targetId);

    if (targetWs && targetWs.adminId === ws.id) {

        logDB(
            '[SESSION PAUSED] Administrator ended viewing; preserving WebRTC transport for agent: ' +
            targetId
        );

        // Do NOT forward a leave command.
        // Do NOT clear targetWs.adminId.
        // Do NOT clear targetWs.sessionId.
        // Preserve the existing WebRTC session.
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


if (ws.isAdmin) {

    for (const client of wss.clients) {

        if (
            !client.isAdmin &&
            client.adminId === ws.id
        ) {

            client.adminId = null;
            client.sessionId = null;

            logDB(
                '[WEBRTC] Administrator disconnected from agent: ' +
                client.uniqueId
            );
        }
    }
}
logDB('[WS CLOSE DIAGNOSTIC] ' + JSON.stringify({
    id: ws.id,
    isAdmin: ws.isAdmin,
    uniqueId: ws.uniqueId,
    adminId: ws.adminId,
    sessionId: ws.sessionId,
    readyState: ws.readyState
}));

 logDB(`[-] Client Disconnected: ${ws.id}`);

 if (!ws.isAdmin && ws.uniqueId) {
 const uniqueId = ws.uniqueId;


if (!isAgentConnected(uniqueId, ws)) {

    const disconnectTime = Date.now();

    try {
        const client = await getDB();

        // Do not overwrite a newer connection's heartbeat.
        await client.execute({
            sql: `
                UPDATE users
SET status = 'Offline'
WHERE id = ?
            `,
            args: [uniqueId]
        });

        // Check whether a replacement connection arrived during the update.
        if (isAgentConnected(uniqueId, ws)) {

            const reconnectTime = Date.now();

            memoryUsers[uniqueId] = {
                ...(memoryUsers[uniqueId] || {}),
                id: uniqueId,
                status: 'Online',
                last_seen: reconnectTime
            };

            await client.execute({
                sql: `
                    UPDATE users
                    SET status = 'Online', last_seen = ?
                    WHERE id = ?
                `,
                args: [reconnectTime, uniqueId]
            });

            logDB(`[AGENT] Reconnection protected: ${uniqueId}`);

        } else {

            if (memoryUsers[uniqueId]) {
                memoryUsers[uniqueId].status = 'Offline';
                memoryUsers[uniqueId].last_seen = disconnectTime;
            }

            logDB(`[AGENT] 🔴 Offline: ${uniqueId}`);

            await logUserEvent(
                uniqueId,
                'OFFLINE',
                `Disconnected at ${new Date(disconnectTime).toISOString()}`
            );
        }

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

<!-- REMOTE SESSION MODAL -->
<!-- REMOTE SESSION MODAL -->
<div class="modal-overlay" id="sessionModal" onclick="closeSession(event)">
    <div class="session-container" onclick="event.stopPropagation()">

        <!-- Modal Toolbar -->
        <div class="session-toolbar">
            <div class="session-title">
                <div class="dot"></div>
                <span id="modalMachineName">Connecting...</span>
            </div>
            <div class="session-actions">
                <button class="tool-btn" title="Full Screen" onclick="toggleFullScreen()">
                    <i class="fa-solid fa-expand"></i>
                </button>
                <button class="tool-btn" title="Send Keys" onclick="focusInput()">
                    <i class="fa-solid fa-keyboard"></i>
                </button>
                <button class="tool-btn" title="Screenshot" onclick="takeScreenshot()">
                    <i class="fa-solid fa-camera"></i>
                </button>
                <button class="tool-btn end-session" onclick="closeSession(event)">
                    <i class="fa-solid fa-power-off"></i> End Session
                </button>
            </div>
        </div>

        <!-- Modal Video Screen -->
        <div class="video-screen" id="videoScreenContainer" style="position: relative; width: 100%; height: 100%; overflow: hidden; background: #000;">
            
            <!-- Connecting State -->
            <div class="connecting-state" id="connectingState" style="position: absolute; top: 0; left: 0; width: 100%; height: 100%; display: flex; flex-direction: column; align-items: center; justify-content: center; z-index: 5; background: rgba(0,0,0,0.8); color: white;">
                <i class="fa-solid fa-circle-notch fa-spin fa-3x"></i>
                <h2 style="margin-top: 10px;">Establishing Secure Connection</h2>
                <p>Handshaking with remote machine...</p>
            </div>

            <!-- Canvas Stream Display -->
            <canvas id="screenCanvas" 
                style="
                    width: 100%; 
                    height: 100%; 
                    object-fit: contain; /* Use 'cover' if you want to fill even with cropping */
                    background: #111; 
                    display: block;
                    position: absolute;
                    top: 0;
                    left: 0;
                    z-index: 1;
                ">
            </canvas>
 
            <!-- Cursor Overlay -->
            <div id="cursorOverlay" style="
                position: absolute;
                top: 0;
                left: 0;
                width: 24px;
                height: 24px;
                pointer-events: none;
                z-index: 10;
                display: none;
                background-image: url('data:image/svg+xml;utf8,<svg xmlns=%22http://www.w3.org/2000/svg%22 width=%2224%22 height=%2224%22 viewBox=%220 0 24 24%22 fill=%22white%22 stroke=%22black%22 stroke-width=%221%22><path d=%22M5.5 3l12 12-4 1-5 5-3-3 5-5-1-4z%22/></svg>');
                background-size: contain;
                background-repeat: no-repeat;
            "></div>
        </div>

    </div>
</div>

<script>
    // --- FULL SCREEN LOGIC ---
    function toggleFullScreen() {
        const container = document.getElementById('videoScreenContainer');
        if (!document.fullscreenElement) {
            if (container.requestFullscreen) {
                container.requestFullscreen();
            } else if (container.webkitRequestFullscreen) {
                container.webkitRequestFullscreen();
            } else if (container.msRequestFullscreen) {
                container.msRequestFullscreen();
            }
        } else {
            if (document.exitFullscreen) {
                document.exitFullscreen();
            } else if (document.webkitExitFullscreen) {
                document.webkitExitFullscreen();
            } else if (document.msExitFullscreen) {
                document.msExitFullscreen();
            }
        }
    }

    // --- KEYBOARD INPUT FOCUS ---
    function focusInput() {
        // Focus on the canvas or the container to capture keyboard events
        const canvas = document.getElementById('screenCanvas');
        canvas.focus();
        console.log("Keyboard input focused on remote session");
    }

    // --- SCREENSHOT LOGIC (CANVAS BASED) ---
    function takeScreenshot() {
        const canvas = document.getElementById('screenCanvas');
        
        // Check if canvas has data
        if (canvas.width > 0 && canvas.height > 0) {
            const link = document.createElement('a');
            link.download = 'screenshot_' + new Date().getTime() + '.png';
            link.href = canvas.toDataURL('image/png');
            link.click();
        } else {
            alert("No video stream available to screenshot.");
        }
    }

    // --- OPTIONAL: Handle Full Screen Change Events ---
    document.addEventListener('fullscreenchange', () => {
        const container = document.getElementById('videoScreenContainer');
        if (document.fullscreenElement) {
            console.log("Entered Full Screen");
        } else {
            console.log("Exited Full Screen");
        }
    });
</script>


<!-- Interactive JavaScript -->

<script>

/* ==========================================
   ADMIN REMOTE DESKTOP CONTROLLER
   Corrected WebSocket + WebRTC + Canvas
========================================== */

const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
const wsUrl = protocol + '//' + window.location.host + '/';
const ws = new WebSocket(wsUrl);

// ==========================================
// WEBRTC ICE CONFIGURATION
// ==========================================

const ICE_CONFIGURATION = {
    iceServers: [
        {
            urls: 'stun:stun.l.google.com:19302'
        },
        {
            urls: 'stun:stun1.l.google.com:19302'
        }
    ]
};

let users = {};
let sessions = {};

const cursorOverlay = document.getElementById('cursorOverlay');
const screenCanvas = document.getElementById('screenCanvas');
const connectingState = document.getElementById('connectingState');
const sessionTitle = document.querySelector('.session-title');

let activeTargetId = null;
let frameReceived = false;

// ==========================================
// LOGGING
// ==========================================

function logAdmin(message, details = '') {
    console.log('[ADMIN DEBUG]', message, details);
}

function sendAdminMessage(payload) {
    if (ws.readyState !== WebSocket.OPEN) {
        logAdmin('WebSocket is not open. Message not sent:', payload.type);
        return false;
    }

    ws.send(JSON.stringify(payload));
    return true;
}

// ==========================================
// WEBSOCKET CONNECTION
// ==========================================

ws.onopen = () => {
    logAdmin('WebSocket connected.');

    sendAdminMessage({
        type: 'register_admin'
    });
};

ws.onerror = (error) => {
    console.error('[ADMIN WS] Connection error:', error);
};

ws.onclose = (event) => {
    logAdmin('WebSocket connection closed.', {
        code: event.code,
        reason: event.reason
    });
};

// ==========================================
// SINGLE PERMANENT MESSAGE HANDLER
// ==========================================

ws.onmessage = async (event) => {
    let data;

    try {
        data = JSON.parse(event.data);
    } catch (error) {
        console.error('[ADMIN WS] Invalid JSON:', error);
        return;
    }

    logAdmin('Received message:', data.type);

    try {
        switch (data.type) {

            case 'registered':
                ws.isAdmin = true;
                logAdmin('Administrator registered successfully.');
                break;

            case 'init_users':
                users = {};

                (data.users || []).forEach(user => {
                    users[user.id] = {
                        status: user.status === 'Online' ? 'Online' : 'Offline',
                        info: {
                            os: user.os,
                            user: user.user
                        },
                        lastSeen: user.last_seen
                            ? user.last_seen
                            : null,
                        sessionActive: false,
                        serialNumber: user.serial_number || 'N/A',
                        ip: user.ip || 'Unknown',
                        fingerprint: user.fingerprint || 'N/A'
                    };
                });

                renderUsers();
                logAdmin('User list initialized:', Object.keys(users).length);
                break;

                case 'join_ack':
    logAdmin(
        'Agent acknowledged JOIN:',
        data.targetId || data.id || 'Unknown agent'
    );
    break;

            case 'user_update': {
                const id = data.id;
                if (!id) break;

                if (!users[id]) {
                    users[id] = {
                        sessionActive: false,
                        serialNumber: 'N/A',
                        ip: 'Unknown',
                        fingerprint: 'N/A'
                    };
                }

                users[id].status = 'Online';
                users[id].info = data.info || {};
                users[id].lastSeen = data.lastSeen || Date.now();

                users[id].serialNumber =
                    data.info?.serialNumber || users[id].serialNumber;

                users[id].ip =
                    data.info?.ip || users[id].ip;

                users[id].fingerprint =
                    data.info?.fingerprint || users[id].fingerprint;

                renderUsers();
                break;
            }

            case 'heartbeat':
                if (users[data.id]) {
                    users[data.id].lastSeen = data.lastSeen || Date.now();
                    users[data.id].status = 'Online';
                    renderUsers();
                }
                break;

            case 'refresh_users':
                sendAdminMessage({
                    type: 'register_admin'
                });
                break;

            case 'offer':
                await handleRemoteOffer(data);
                break;

            case 'candidate':
            case 'candidate_from_agent':
                await handleRemoteCandidate(data);
                break;

            default:
                logAdmin('Unhandled server message:', data.type);
                break;
        }
    } catch (error) {
        console.error('[ADMIN] Message handling error:', error);
    }
};

// ==========================================
// RENDER USERS - NO HTML TEMPLATE LITERALS
// ==========================================

function renderUsers() {
    const tableBody = document.getElementById('table-body');

    if (!tableBody) {
        console.error('[ADMIN] #table-body not found.');
        return;
    }

    tableBody.replaceChildren();

    const entries = Object.entries(users);

    let onlineCount = 0;
    let offlineCount = 0;
    let activeCount = 0;

    entries.forEach(([id, user]) => {
        if (user.status === 'Online') {
            onlineCount++;
        } else {
            offlineCount++;
        }

        if (user.sessionActive || sessions[id]) {
            activeCount++;
        }
    });

    const setText = (elementId, value) => {
        const element = document.getElementById(elementId);
        if (element) element.textContent = String(value);
    };

    setText('totalUsers', entries.length);
    setText('onlineUsers', onlineCount);
    setText('offlineUsers', offlineCount);
    setText('activeSessions', activeCount);

    entries.forEach(([id, user]) => {
        const row = document.createElement('div');
        row.className = 'table-row';
        row.dataset.userId = id;

        const checkbox = document.createElement('div');
        checkbox.className = 'custom-checkbox';

        const machineInfo = document.createElement('div');
        machineInfo.className = 'machine-info';

        const name = document.createElement('div');
        name.className = 'name';

        const desktopIcon = document.createElement('i');
        desktopIcon.className = 'fa-solid fa-desktop';

        const nameText = document.createElement('span');
        nameText.textContent = id;

        name.append(desktopIcon, nameText);

        const company = document.createElement('div');
        company.className = 'company';

        const os = user.info?.os || 'Unknown OS';
        const username = user.info?.user || 'Unknown User';

        company.textContent = os + ' | ' + username;

        machineInfo.append(name, company);

        const fingerprint = document.createElement('div');
        fingerprint.className = 'fingerprint';
        fingerprint.style.fontSize = '.8rem';
        fingerprint.style.color = 'var(--text-muted)';
        fingerprint.style.wordBreak = 'break-all';
        fingerprint.textContent = user.fingerprint || 'N/A';

        const usernameElement = document.createElement('div');
        usernameElement.className = 'username';
        usernameElement.style.fontSize = '.85rem';
        usernameElement.textContent = username;

        const lastSeen = document.createElement('div');
        lastSeen.className = 'last-seen';
        lastSeen.style.fontSize = '.85rem';
        lastSeen.textContent = user.lastSeen
            ? new Date(user.lastSeen).toLocaleString()
            : 'Never';

        const statusContainer = document.createElement('div');
        statusContainer.className = 'status';

        const statusDot = document.createElement('div');
        statusDot.className = 'status-dot';

        const status = user.status || 'Offline';
        statusDot.classList.add(status.toLowerCase());

        const statusText = document.createElement('span');
        statusText.textContent = status;

        statusContainer.append(statusDot, statusText);

        row.append(
            checkbox,
            machineInfo,
            fingerprint,
            usernameElement,
            lastSeen,
            statusContainer
        );

        row.addEventListener('click', () => {
            openNewSession(id);
        });

        tableBody.appendChild(row);
    });
}

// ==========================================
// OPEN REMOTE SESSION
// ==========================================

function openNewSession(targetId = null) {
    if (!targetId) return;

    if (ws.readyState !== WebSocket.OPEN) {
        alert('Administrator connection is not ready.');
        return;
    }

     
if (sessions[targetId]) {

    const existingSession = sessions[targetId];

    const peerReady =
        existingSession.pc &&
        existingSession.pc.connectionState === 'connected';

    const channelReady =
        existingSession.channel &&
        existingSession.channel.readyState === 'open';

    if (peerReady && channelReady) {

        logAdmin('[SESSION REUSE] Reusing healthy WebRTC connection:', targetId);

        activeTargetId = targetId;
        frameReceived = false;

        if (users[targetId]) {
            users[targetId].sessionActive = true;
        }

        const modal = document.getElementById('sessionModal');

        if (modal) {
            modal.classList.add('active');
        }

        const machineName = document.getElementById('modalMachineName');

        if (machineName) {
            machineName.textContent = 'Connected to ' + targetId;
        }

        if (sessionTitle) {
            sessionTitle.classList.add('connected');
        }

        if (connectingState) {
            connectingState.style.display = 'none';
        }

        if (cursorOverlay) {
            cursorOverlay.style.display = 'block';
        }

        renderUsers();

        logAdmin('[SESSION REUSE] Existing transport is healthy:', {
            targetId,
            channelState: existingSession.channel.readyState,
            peerState: existingSession.pc.connectionState
        });

        return;
    }

    // Existing transport is unhealthy: discard it and create a fresh one.
    logAdmin('[SESSION RECOVERY] Removing stale WebRTC session:', {
        targetId,
        peerState: existingSession.pc?.connectionState,
        channelState: existingSession.channel?.readyState
    });

    try {
        if (
            existingSession.channel &&
            existingSession.channel.readyState !== 'closed'
        ) {
            existingSession.channel.close();
        }
    } catch (error) {
        logAdmin('[SESSION RECOVERY] DataChannel cleanup error:', error.message);
    }

    try {
        if (
            existingSession.pc &&
            existingSession.pc.connectionState !== 'closed'
        ) {
            existingSession.pc.close();
        }
    } catch (error) {
        logAdmin('[SESSION RECOVERY] Peer cleanup error:', error.message);
    }

    delete sessions[targetId];

    logAdmin('[SESSION RECOVERY] Stale session removed. Creating fresh WebRTC session:', targetId);
}


        activeTargetId = targetId;
        frameReceived = false;

        if (users[targetId]) {
            users[targetId].sessionActive = true;
        }

        const modal = document.getElementById('sessionModal');

        if (modal) {
            modal.classList.add('active');
        }

        const machineName = document.getElementById('modalMachineName');

        if (machineName) {
            machineName.textContent = 'Connected to ' + targetId;
        }

        if (sessionTitle) {
            sessionTitle.classList.add('connected');
        }

        if (connectingState) {
            connectingState.style.display = 'none';
        }

        if (cursorOverlay) {
            cursorOverlay.style.display = 'block';
        }

        renderUsers();

        logAdmin('[SESSION REUSE] Existing DataChannel remains open:', {
            targetId,
            channelState: existingSession.channel.readyState,
            peerState: existingSession.pc.connectionState
        });

        return;
    }

    activeTargetId = targetId;
    frameReceived = false;

    const modal = document.getElementById('sessionModal');

    if (modal) {
        modal.classList.add('active');
    }

    if (users[targetId]) {
        users[targetId].sessionActive = true;
    }

    const machineName = document.getElementById('modalMachineName');

    if (machineName) {
        machineName.textContent = 'Connecting to ' + targetId;
    }

    if (sessionTitle) {
        sessionTitle.classList.remove('connected');
    }

    if (connectingState) {
        connectingState.style.display = 'flex';

        const heading = connectingState.querySelector('h2');
        const paragraph = connectingState.querySelector('p');

        if (heading) heading.textContent = 'Establishing Secure Connection';
        if (paragraph) paragraph.textContent =
            'Handshaking with remote machine...';
    }

    if (screenCanvas) {
        const ctx = screenCanvas.getContext('2d');

        ctx.fillStyle = '#05080e';
        ctx.fillRect(0, 0, screenCanvas.width, screenCanvas.height);
    }

    renderUsers();

    logAdmin('Creating PeerConnection:', targetId);

    const pc = new RTCPeerConnection({
        iceServers: [
            { urls: 'stun:stun.l.google.com:19302' },
            { urls: 'stun:stun1.l.google.com:19302' }
        ]
    });

    const session = {
        pc,
        adminWs: ws,
        candidates: [],
        channel: null,
        connected: false,
        frameCount: 0
    };

    sessions[targetId] = session;

    // CENTRAL WEBRTC DIAGNOSTIC REPORTER
session.reportDiagnostic = (eventName, extra = {}) => {
    const details = {
        event: eventName,
        targetId,
        channelState: session.channel?.readyState || 'not-created',
        peerState: pc.connectionState,
        iceState: pc.iceConnectionState,
        signalingState: pc.signalingState,
        websocketState: ws.readyState,
        timestamp: new Date().toISOString(),
        ...extra
    };

    logAdmin('[WEBRTC DIAGNOSTIC]', details);

    sendAdminMessage({
        type: 'admin_webrtc_diagnostic',
        details
    });
};

pc.oniceconnectionstatechange = () => {
    session.reportDiagnostic('ICE_STATE_CHANGED');

    if (pc.iceConnectionState === 'failed') {
        session.reportDiagnostic('ICE_FAILED');
        showSessionError('WebRTC ICE connection failed.');
    }

    if (pc.iceConnectionState === 'disconnected') {
        session.reportDiagnostic('ICE_DISCONNECTED');
    }
};

pc.onconnectionstatechange = () => {
    session.reportDiagnostic('PEER_CONNECTION_STATE_CHANGED');

    if (pc.connectionState === 'connected') {
        session.connected = true;
    }

    if (pc.connectionState === 'failed') {
        session.reportDiagnostic('PEER_CONNECTION_FAILED');
        showSessionError('Remote connection failed.');
    }

    if (pc.connectionState === 'closed') {
        session.reportDiagnostic('PEER_CONNECTION_CLOSED');
    }
};

pc.onsignalingstatechange = () => {
    session.reportDiagnostic('SIGNALING_STATE_CHANGED');
};

    pc.onicecandidate = (event) => {
        if (!event.candidate) return;

        logAdmin('Sending administrator ICE candidate.');

        sendAdminMessage({
            type: 'candidate',
            targetId,
            candidate: event.candidate
        });
    };

    pc.ondatachannel = (event) => {
    const channel = event.channel;

    session.channel = channel;
    channel.binaryType = 'arraybuffer';

const reportChannel = (eventName, extra = {}) => {
    session.reportDiagnostic(eventName, {
        channelLabel: channel.label,
        channelId: channel.id,
        channelState: channel.readyState,
        ...extra
    });
};

    reportChannel('DATA_CHANNEL_RECEIVED');

    channel.onopen = () => {
        reportChannel('DATA_CHANNEL_OPEN');
    };

    channel.onclose = () => {
        reportChannel('DATA_CHANNEL_CLOSED');
    };

    channel.onerror = (error) => {
        reportChannel('DATA_CHANNEL_ERROR', {
            error: error?.message || String(error)
        });
    };

    channel.onmessage = async (message) => {
        try {
            await renderIncomingFrame(targetId, message.data);
        } catch (error) {
            reportChannel('FRAME_RENDER_ERROR', {
                error: error?.message || String(error)
            });
        }
    };
};

    pc.ontrack = (event) => {
        logAdmin('Remote WebRTC video track received.');
        logAdmin('Video tracks:', event.streams?.length || 0);
    };

    logAdmin('Sending JOIN request:', targetId);

    sendAdminMessage({
        type: 'join',
        targetId
    });
}

// ==========================================
// HANDLE AGENT OFFER
// ==========================================


async function handleRemoteOffer(data) {
    const targetId = data.targetId || data.id;
    const offer = data.sdp || data.offer;

    if (!targetId || !offer) {
        logAdmin('Invalid offer received:', data);
        return;
    }

    const session = sessions[targetId];

    if (!session || !session.pc) {
        logAdmin('Offer received without active session:', targetId);
        return;
    }

    const pc = session.pc;

    try {
        logAdmin('Received offer from agent:', targetId);

        await pc.setRemoteDescription(
            new RTCSessionDescription(offer)
        );

        logAdmin('Remote description successfully set.');

        for (const candidate of session.candidates || []) {
            await pc.addIceCandidate(
                new RTCIceCandidate(candidate)
            );
        }

        session.candidates = [];

        const answer = await pc.createAnswer();

        await pc.setLocalDescription(answer);

        logAdmin('Local answer created.');

        sendAdminMessage({
            type: 'answer',
            targetId,
            sdp: pc.localDescription
        });

        logAdmin('Answer sent to signaling server.');

    } catch (error) {
        console.error('[WEBRTC] Offer handling failed:', error);
        showSessionError('Failed to negotiate WebRTC connection.');
    }
}


// ==========================================
// HANDLE AGENT ICE CANDIDATES
// ==========================================


async function handleRemoteCandidate(data) {
    const targetId = data.targetId || data.id;

    if (!targetId || !data.candidate) return;

    const session = sessions[targetId];

    if (!session || !session.pc) {
        logAdmin('ICE candidate received without active session:', targetId);
        return;
    }

    const pc = session.pc;

    // Ensure candidate queue exists.
    if (!session.candidates) {
        session.candidates = [];
    }

    try {
        if (!pc.remoteDescription) {
            session.candidates.push(data.candidate);
            logAdmin('ICE candidate queued until remote description.');
            return;
        }

        await pc.addIceCandidate(
            new RTCIceCandidate(data.candidate)
        );

        logAdmin('Remote ICE candidate successfully added.');

    } catch (error) {
        console.error('[WEBRTC] ICE candidate error:', error);
    }
}


// ==========================================
// RENDER INCOMING JPEG FRAMES
// ==========================================

async function renderIncomingFrame(targetId, frameData) {
    const session = sessions[targetId];

    if (!session || !screenCanvas || activeTargetId !== targetId) {
        return;
    }

    let bitmap;

    try {
        let blob;

        if (frameData instanceof Blob) {
            blob = frameData;
        } else if (frameData instanceof ArrayBuffer) {
            blob = new Blob([frameData], { type: 'image/jpeg' });
        } else if (ArrayBuffer.isView(frameData)) {
            blob = new Blob([frameData], { type: 'image/jpeg' });
        } else {
            console.warn('[SCREEN] Unsupported frame format:', typeof frameData);
            return;
        }

        bitmap = await createImageBitmap(blob);

        // Recheck after asynchronous decoding.
        if (sessions[targetId] !== session || activeTargetId !== targetId) {
            return;
        }

        const ctx = screenCanvas.getContext('2d');

        if (
            screenCanvas.width !== bitmap.width ||
            screenCanvas.height !== bitmap.height
        ) {
            screenCanvas.width = bitmap.width;
            screenCanvas.height = bitmap.height;
        }

        ctx.drawImage(
            bitmap,
            0,
            0,
            screenCanvas.width,
            screenCanvas.height
        );

        session.frameCount++;

        if (!frameReceived) {
            frameReceived = true;

            if (connectingState) {
                connectingState.style.display = 'none';
            }

            if (sessionTitle) {
                sessionTitle.classList.add('connected');
            }

            const machineName =
                document.getElementById('modalMachineName');

            if (machineName) {
                machineName.textContent =
                    'Session: ' + targetId + ' • Connected';
            }

            logAdmin('FIRST REMOTE FRAME RENDERED.');
        }

        if (
            session.frameCount === 1 ||
            session.frameCount % 100 === 0
        ) {
            logAdmin('Frames rendered:', session.frameCount);
        }
    } catch (error) {
        console.error('[SCREEN] JPEG rendering error:', error);
    } finally {
        if (bitmap) {
            bitmap.close();
        }
    }
}

// ==========================================
// SESSION ERROR DISPLAY
// ==========================================

function showSessionError(message) {
    logAdmin('Session error:', message);

    if (!connectingState) return;

    connectingState.style.display = 'flex';

    const heading = connectingState.querySelector('h2');
    const paragraph = connectingState.querySelector('p');

    if (heading) heading.textContent = 'Connection Problem';
    if (paragraph) paragraph.textContent = message;
}

// ==========================================
// CLOSE ACTIVE SESSION
// ==========================================

function closeSession(event) {
    const targetId = activeTargetId;

    console.log('[SESSION END] Deactivating admin view; preserving WebRTC transport.', {
        targetId,
        channelState: sessions[targetId]?.channel?.readyState,
        peerState: sessions[targetId]?.pc?.connectionState
    });

    if (targetId && users[targetId]) {
        users[targetId].sessionActive = false;
    }

    const modal = document.getElementById('sessionModal');

    if (modal) {
        modal.classList.remove('active');
    }

    // Do NOT close the DataChannel.
    // Do NOT close the PeerConnection.
    // Do NOT delete sessions[targetId].
    // Do NOT clear the WebRTC transport.

    activeTargetId = null;
    frameReceived = false;

    if (screenCanvas) {
        const ctx = screenCanvas.getContext('2d');
        ctx.fillStyle = '#05080e';
        ctx.fillRect(0, 0, screenCanvas.width, screenCanvas.height);
    }

    if (connectingState) {
        connectingState.style.display = 'flex';

        const heading = connectingState.querySelector('h2');
        const paragraph = connectingState.querySelector('p');

        if (heading) heading.textContent = 'Session Paused';
        if (paragraph) paragraph.textContent = 'Reconnect to resume viewing.';
    }

    if (sessionTitle) {
        sessionTitle.classList.remove('connected');
    }

    if (cursorOverlay) {
        cursorOverlay.style.display = 'none';
    }
     renderUsers();
}

// ==========================================
// FILTER USER TABLE
// ==========================================

function filterTable() {
    const searchInput = document.getElementById('searchInput');

    if (!searchInput) return;

    const searchTerm = searchInput.value.toLowerCase();

    const rows = document.querySelectorAll('.table-row');

    rows.forEach(row => {
        const text = row.textContent.toLowerCase();

        row.style.display =
            text.includes(searchTerm) ? '' : 'none';
    });
}

// ==========================================
// KEYBOARD FOCUS
// ==========================================

function focusInput() {
    if (!screenCanvas) return;

    screenCanvas.tabIndex = 0;
    screenCanvas.focus();

    logAdmin('Canvas focused for keyboard input.');
}

// ==========================================
// FULLSCREEN
// ==========================================

async function toggleFullScreen() {
    const container = document.getElementById('videoScreenContainer');

    if (!container) return;

    try {
        if (!document.fullscreenElement) {
            await container.requestFullscreen();
        } else {
            await document.exitFullscreen();
        }
    } catch (error) {
        console.error('[ADMIN] Fullscreen error:', error);
    }
}

// ==========================================
// CANVAS SCREENSHOT
// ==========================================

function takeScreenshot() {
    if (!screenCanvas || !frameReceived) {
        alert('No remote desktop frame is available.');
        return;
    }

    screenCanvas.toBlob(blob => {
        if (!blob) {
            alert('Screenshot could not be generated.');
            return;
        }

        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');

        link.href = url;
        link.download = 'remote_desktop_' + Date.now() + '.png';

        document.body.appendChild(link);
        link.click();
        link.remove();

        setTimeout(() => URL.revokeObjectURL(url), 1000);
    }, 'image/png');
}

console.log('[ADMIN] Remote desktop controller initialized.');

</script>


</body>
</html>
`;
