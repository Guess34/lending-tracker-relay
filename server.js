const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 10000;

// --- In-memory stores ---
const rooms = new Map();       // groupId -> Set<ws>
const inviteCodes = new Map(); // code -> { groupId, groupJson, expiresAt }

// --- REST endpoints ---

app.get('/health', (_req, res) => {
	const roomCount = rooms.size;
	let connectionCount = 0;
	for (const clients of rooms.values()) connectionCount += clients.size;
	res.json({ status: 'ok', rooms: roomCount, connections: connectionCount });
});

app.post('/api/invite', (req, res) => {
	const { code, groupId, groupJson } = req.body;
	if (!code || !groupId || !groupJson) {
		return res.status(400).json({ error: 'Missing code, groupId, or groupJson' });
	}
	inviteCodes.set(code, {
		groupId,
		groupJson,
		expiresAt: Date.now() + 24 * 60 * 60 * 1000
	});
	res.json({ ok: true });
});

app.get('/api/invite/:code', (req, res) => {
	const entry = inviteCodes.get(req.params.code);
	if (!entry || entry.expiresAt < Date.now()) {
		inviteCodes.delete(req.params.code);
		return res.status(404).json({ error: 'Invalid or expired invite code' });
	}
	res.json({ groupId: entry.groupId, groupJson: entry.groupJson });
});

app.delete('/api/invite/:code', (req, res) => {
	inviteCodes.delete(req.params.code);
	res.json({ ok: true });
});

// --- HTTP + WebSocket server ---

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
	ws._rooms = new Set();
	ws._playerName = null;

	ws.on('message', (raw) => {
		let msg;
		try { msg = JSON.parse(raw); } catch { return; }

		if (msg.type === 'join' && msg.groupId) {
			// Join room
			if (!rooms.has(msg.groupId)) rooms.set(msg.groupId, new Set());
			rooms.get(msg.groupId).add(ws);
			ws._rooms.add(msg.groupId);
			ws._playerName = msg.playerName || null;
			// Notify room size
			broadcastRoomSize(msg.groupId);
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

// --- Cleanup expired invite codes every hour ---
setInterval(() => {
	const now = Date.now();
	for (const [code, entry] of inviteCodes) {
		if (entry.expiresAt < now) inviteCodes.delete(code);
	}
}, 60 * 60 * 1000);

server.listen(PORT, () => {
	console.log(`Relay server running on port ${PORT}`);
});
