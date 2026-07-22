const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(express.json({ limit: '5mb' }));

const PORT = process.env.PORT || 10000;
const INVITE_FILE = path.join(__dirname, 'invite-codes.json');
const STATE_FILE = path.join(__dirname, 'group-states.json');

// --- In-memory stores ---
const rooms = new Map();        // groupId -> Set<ws>
const inviteCodes = new Map();  // code (UPPERCASE) -> { groupId, groupJson, expiresAt }
const groupStates = new Map();  // groupId -> { groupJson, dataJson, updatedAt }

// Tracks the last /keepalive ping so clients can coordinate their schedules.
// Updated only by /keepalive (not every request) so multiple clients can
// piggyback on one active pinger's cycle instead of all pinging independently.
let lastKeepaliveTime = Date.now();

// --- Persistence helpers (survive Render restarts) ---

function loadFromFile(filePath) {
	try {
		if (fs.existsSync(filePath)) {
			return JSON.parse(fs.readFileSync(filePath, 'utf8'));
		}
	} catch (e) {
		console.warn(`Failed to load ${filePath}:`, e.message);
	}
	return null;
}

function saveToFile(filePath, map) {
	try {
		fs.writeFileSync(filePath, JSON.stringify(Object.fromEntries(map)), 'utf8');
	} catch (e) {
		console.warn(`Failed to save ${filePath}:`, e.message);
	}
}

function loadInviteCodes() {
	const data = loadFromFile(INVITE_FILE);
	if (data) {
		const now = Date.now();
		for (const [code, entry] of Object.entries(data)) {
			if (entry.expiresAt > now) {
				inviteCodes.set(code.toUpperCase(), entry);
			}
		}
		console.log(`Loaded ${inviteCodes.size} invite codes from disk`);
	}
}

function loadGroupStates() {
	const data = loadFromFile(STATE_FILE);
	if (data) {
		for (const [groupId, state] of Object.entries(data)) {
			groupStates.set(groupId, state);
		}
		console.log(`Loaded ${groupStates.size} group states from disk`);
	}
}

// Load on startup
loadInviteCodes();
loadGroupStates();

// --- REST: Health ---

app.get('/health', (_req, res) => {
	const roomCount = rooms.size;
	let connectionCount = 0;
	for (const clients of rooms.values()) connectionCount += clients.size;
	res.json({
		status: 'ok',
		rooms: roomCount,
		connections: connectionCount,
		inviteCodes: inviteCodes.size,
		groupStates: groupStates.size
	});
});

// --- REST: Keepalive ---
// Clients call this periodically (~every 12 min) to prevent Render free-tier
// spindown, which wipes the ephemeral filesystem and loses invite codes.
// Response includes lastPingAgoSeconds so clients can align schedules and
// avoid redundant pings when multiple users are online.

app.get('/keepalive', (_req, res) => {
	const now = Date.now();
	const lastPingAgoSeconds = Math.floor((now - lastKeepaliveTime) / 1000);
	lastKeepaliveTime = now;
	res.json({
		now,
		lastPingAgoSeconds
	});
});

// --- REST: Invite Codes ---

app.post('/api/invite', (req, res) => {
	const { code, groupId, groupJson } = req.body;
	if (!code || !groupId || !groupJson) {
		return res.status(400).json({ error: 'Missing code, groupId, or groupJson' });
	}
	inviteCodes.set(code.toUpperCase(), {
		groupId,
		groupJson,
		expiresAt: Date.now() + 24 * 60 * 60 * 1000
	});
	saveToFile(INVITE_FILE, inviteCodes);
	console.log(`Stored invite code ${code.toUpperCase()} for group ${groupId}`);
	res.json({ ok: true });
});

app.get('/api/invite/:code', (req, res) => {
	const key = req.params.code.toUpperCase();
	const entry = inviteCodes.get(key);
	if (!entry || entry.expiresAt < Date.now()) {
		inviteCodes.delete(key);
		saveToFile(INVITE_FILE, inviteCodes);
		console.log(`Invite code ${key} not found or expired`);
		return res.status(404).json({ error: 'Invalid or expired invite code' });
	}
	console.log(`Invite code ${key} looked up successfully`);
	res.json({ groupId: entry.groupId, groupJson: entry.groupJson });
});

app.delete('/api/invite/:code', (req, res) => {
	const key = req.params.code.toUpperCase();
	inviteCodes.delete(key);
	saveToFile(INVITE_FILE, inviteCodes);
	console.log(`Invite code ${key} consumed`);
	res.json({ ok: true });
});

// --- REST: Group State (catch-up sync for offline members) ---
//
// There is deliberately no POST endpoint: state is only written through the
// signed WebSocket 'state' message (below), and clients verify that signature
// before applying a fetched snapshot. An unauthenticated POST would let anyone
// who knows a groupId seed a forged snapshot that the next member adopts.

app.get('/api/state/:groupId', (req, res) => {
	const { groupId } = req.params;
	const state = groupStates.get(groupId);
	if (!state) {
		return res.status(404).json({ error: 'No state found for this group' });
	}
	// Includes publisher/timestamp/signature so the fetching client can verify
	// the snapshot was produced by a member holding the group secret.
	res.json(state);
});

// --- HTTP + WebSocket server ---

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
	ws._rooms = new Set();
	ws._playerName = null;
	ws._world = 0;
	// Liveness flag for the heartbeat sweep below. A client that crashes or loses
	// network never sends a close frame; without ping/pong its readyState stays
	// OPEN and it would sit in presence forever.
	ws.isAlive = true;
	ws.on('pong', () => { ws.isAlive = true; });

	ws.on('message', (raw) => {
		let msg;
		try { msg = JSON.parse(raw); } catch { return; }

		if (msg.type === 'join' && msg.groupId) {
			// Join room
			if (!rooms.has(msg.groupId)) rooms.set(msg.groupId, new Set());
			rooms.get(msg.groupId).add(ws);
			ws._rooms.add(msg.groupId);
			ws._playerName = msg.playerName || null;
			ws._world = typeof msg.world === 'number' ? msg.world : 0;
			// Notify room size
			broadcastRoomSize(msg.groupId);
			// Presence: tell everyone (incl. this joiner) exactly who is connected
			// to the room right now. This is the authoritative "who is online" signal
			// — a member is online iff their client holds an open ws here, which needs
			// no friends-list relationship. Re-sending 'join' (e.g. after a world hop)
			// refreshes their world and re-broadcasts. See broadcastPresence.
			broadcastPresence(msg.groupId);
			// Catch-up is no longer pushed here. The joining client fetches the
			// stored snapshot itself via GET /api/state/:groupId (a request it
			// initiates to the configured relay, so it can trust the response).
			// Live pushes below are authenticated per-message instead.
		}
		else if (msg.type === 'leave' && msg.groupId) {
			leaveRoom(ws, msg.groupId);
		}
		else if (msg.type === 'sync' && msg.groupId && msg.event) {
			// Broadcast to all OTHER clients in the room
			const clients = rooms.get(msg.groupId);
			if (!clients) return;
			const payload = JSON.stringify({ type: 'sync', groupId: msg.groupId, event: msg.event });
			for (const client of clients) {
				if (client !== ws && client.readyState === 1) {
					client.send(payload);
				}
			}
		}
		else if (msg.type === 'state' && msg.groupId) {
			// Client is pushing updated state — store it for GET /api/state catch-up.
			// Keep publisher/timestamp/signature so a later fetch can be verified.
			if (msg.groupJson) {
				groupStates.set(msg.groupId, {
					groupJson: msg.groupJson,
					dataJson: msg.dataJson || null,
					publisher: msg.publisher || null,
					timestamp: msg.timestamp || null,
					signature: msg.signature || null,
					updatedAt: Date.now()
				});
				saveToFile(STATE_FILE, groupStates);

				// Broadcast the update live to all OTHER clients in the room so
				// changes appear without a restart. The signature/publisher/timestamp
				// are relayed verbatim; the relay cannot forge them (it has no group
				// secret), and receivers verify the HMAC before applying, so a client
				// that lacks the secret cannot inject a state that peers will accept.
				const clients = rooms.get(msg.groupId);
				if (clients) {
					const payload = JSON.stringify({
						type: 'state',
						groupId: msg.groupId,
						groupJson: msg.groupJson,
						dataJson: msg.dataJson || null,
						publisher: msg.publisher || null,
						timestamp: msg.timestamp || null,
						signature: msg.signature || null,
						live: true
					});
					for (const client of clients) {
						if (client !== ws && client.readyState === 1) {
							client.send(payload);
						}
					}
				}
			}
		}
	});

	ws.on('close', () => {
		for (const groupId of ws._rooms) {
			leaveRoom(ws, groupId);
		}
	});
});

function leaveRoom(ws, groupId) {
	const clients = rooms.get(groupId);
	if (clients) {
		clients.delete(ws);
		if (clients.size === 0) {
			rooms.delete(groupId);
		} else {
			broadcastRoomSize(groupId);
			// Someone left — refresh everyone's presence so they drop offline promptly.
			broadcastPresence(groupId);
		}
	}
	ws._rooms.delete(groupId);
}

function broadcastRoomSize(groupId) {
	const clients = rooms.get(groupId);
	if (!clients) return;
	const payload = JSON.stringify({ type: 'members', groupId, count: clients.size });
	for (const client of clients) {
		if (client.readyState === 1) client.send(payload);
	}
}

// Broadcast the authoritative list of players currently connected to the room.
// De-duplicates by player name (same account on two clients counts once) and
// keeps a real world number over 0 when available. Clients treat anyone in this
// list as online, independent of friends chat / friends list.
function broadcastPresence(groupId) {
	const clients = rooms.get(groupId);
	if (!clients) return;
	const byName = new Map(); // lower-name -> { name, world }
	for (const client of clients) {
		if (client.readyState !== 1) continue;
		const name = client._playerName;
		if (!name) continue;
		const key = name.toLowerCase();
		const existing = byName.get(key);
		const world = typeof client._world === 'number' ? client._world : 0;
		if (!existing) {
			byName.set(key, { name, world });
		} else if ((!existing.world || existing.world <= 0) && world > 0) {
			existing.world = world;
		}
	}
	const players = Array.from(byName.values());
	const payload = JSON.stringify({ type: 'presence', groupId, players });
	for (const client of clients) {
		if (client.readyState === 1) client.send(payload);
	}
}

// --- Dead-socket heartbeat sweep ---
// Ping every client ~30s; terminate any that didn't pong since the last sweep.
// terminate() fires the socket's 'close' event -> leaveRoom -> presence
// re-broadcast, so a crashed/dropped member falls off everyone's roster within
// ~60s instead of lingering "online" until the OS TCP timeout (minutes/never).
const HEARTBEAT_INTERVAL_MS = 30 * 1000;
setInterval(() => {
	for (const ws of wss.clients) {
		if (ws.isAlive === false) {
			ws.terminate();
			continue;
		}
		ws.isAlive = false;
		try { ws.ping(); } catch (e) { /* socket already dying */ }
	}
}, HEARTBEAT_INTERVAL_MS);

// --- Cleanup expired invite codes every hour ---
setInterval(() => {
	const now = Date.now();
	let removed = 0;
	for (const [code, entry] of inviteCodes) {
		if (entry.expiresAt < now) {
			inviteCodes.delete(code);
			removed++;
		}
	}
	if (removed > 0) {
		saveToFile(INVITE_FILE, inviteCodes);
		console.log(`Cleaned up ${removed} expired invite codes`);
	}
}, 60 * 60 * 1000);

server.listen(PORT, () => {
	console.log(`Relay server running on port ${PORT}`);
});
