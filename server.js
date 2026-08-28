const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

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

// --- Durable storage ---------------------------------------------------------
//
// Render's free tier gives this process an EPHEMERAL filesystem: it is wiped on
// every redeploy AND every wake from the 15-minute idle spindown. Anything kept
// only in these JSON files silently disappears — which is how a member who
// joined while the owner was offline could vanish from the group entirely.
//
// So when Upstash Redis credentials are present we persist there instead, and
// the wipes stop mattering. Without them we fall back to the original files, so
// the server keeps working unconfigured (just as lossily as before).
//
// Set in the Render dashboard -> Environment:
//   UPSTASH_REDIS_REST_URL
//   UPSTASH_REDIS_REST_TOKEN
// Never commit these.

// Values pasted into a dashboard routinely carry a trailing newline, a
// non-breaking space, or a zero-width character. trim() does NOT remove
// zero-width characters, and fetch() then rejects the value with an opaque
// "Failed to parse URL" that looks nothing like an invisible-character
// problem. So: keep only printable ASCII, then normalise via the URL parser.
const RAW_UPSTASH_URL = process.env.UPSTASH_REDIS_REST_URL || '';
const RAW_UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';

function printableAscii(s) {
	return String(s).replace(/[^\x21-\x7E]/g, '');
}

// Upstash's console shows credentials as KEY="value", so the quotes are very
// easy to copy along with the value. Render stores them literally, and the
// result fails in a way that looks nothing like a stray quote.
function unquote(s) {
	return String(s).replace(/^['"]+/, '').replace(/['"]+$/, '');
}

let urlDiagnostic = null;
const UPSTASH_URL = (() => {
	const cleaned = unquote(printableAscii(RAW_UPSTASH_URL));
	if (!cleaned) return '';
	const withScheme = /^https?:\/\//i.test(cleaned) ? cleaned : `https://${cleaned}`;
	try {
		// .origin drops any stray path/query and yields a canonical base
		return new URL(withScheme).origin;
	} catch (e) {
		// Report what was actually received (the URL is not the secret; the token
		// is, and it is never surfaced) so this is diagnosable without logs.
		urlDiagnostic = {
			problem: e.message,
			rawLength: RAW_UPSTASH_URL.length,
			cleanedLength: cleaned.length,
			strippedCharCodes: Array.from(RAW_UPSTASH_URL)
				.filter((c) => !/[\x21-\x7E]/.test(c))
				.map((c) => c.charCodeAt(0))
		};
		return '';
	}
})();
const UPSTASH_TOKEN = unquote(printableAscii(RAW_UPSTASH_TOKEN));
const useUpstash = Boolean(UPSTASH_URL && UPSTASH_TOKEN);

if (RAW_UPSTASH_URL && !UPSTASH_URL) {
	console.error('UPSTASH_REDIS_REST_URL could not be parsed as a URL:', urlDiagnostic,
		'\nCopy the REST URL from the Upstash console, e.g. https://xxxx.upstash.io');
}

const UPSTASH_TIMEOUT_MS = 5000;   // no request may hang the process
const STORAGE_LOAD_BUDGET_MS = 10000; // hard cap on how long boot waits for storage
const MAX_VALUE_BYTES = 800 * 1024;   // stay under Upstash's request-size limit

// One key per record rather than one big blob, so a write only sends the record
// that changed. NOTE: a single group's own snapshot can still grow large — see
// the MAX_VALUE_BYTES guard in kvPut, which reports instead of failing silently.
const K_STATE = (id) => `lt:state:${id}`;
const K_INVITE = (code) => `lt:invite:${code}`;
const K_STATE_INDEX = 'lt:states';    // SET of groupIds
const K_SEALED = 'lt:sealed';         // SET of disbanded groupIds
// A sealed record is KEPT, not deleted. The tombstone is what an offline
// member needs in order to learn the group is gone - delete the record and
// their catch-up 404s, leaving them on a group that no longer exists. What
// remains holds no roster, no items and no secret, so the cost is bytes.
const SEAL_TTL_SECONDS = 60 * 24 * 3600;
const K_INVITE_INDEX = 'lt:invites';  // SET of codes

// storageHealthy = "we successfully READ our durable state at boot". Until that
// is true we must never WRITE, or a transient read failure at startup would let
// the first client's partial view overwrite everyone's real data — exactly the
// data loss this whole change exists to prevent.
let storageHealthy = !useUpstash;   // file mode has nothing to fail
let storageLastError = null;
const indexed = new Set();          // index members we know exist, to skip redundant SADDs

// Records that EXIST in storage but that we could not read back (corrupt JSON).
// These are the dangerous ones: the overall load "succeeded", so writes are
// enabled, yet for these specific records we hold nothing. Serving them as
// "absent" would invite a client to reseed and overwrite the stored copy — so
// they are quarantined: never served as 404, never written over.
const unreadable = new Set();

// Fingerprint of the last content actually written per key. Clients re-publish
// unchanged state on a timer (a keep-fresh heartbeat), which would otherwise
// spend a storage command every few minutes per client per group forever.
// Skipping identical writes makes cost track real activity instead of uptime.
// Only the meaningful fields are fingerprinted — the record's updatedAt stamp
// changes on every push and would defeat the comparison.
const lastWritten = new Map();

/**
 * Content fingerprint for a stored group record. The relay-set updatedAt stamp
 * is deliberately excluded — it changes on every push, so including it would
 * mean no two pushes ever compared equal and the dedupe would never fire.
 * U+0000 cannot occur in JSON text, so it separates the two fields with no
 * risk of one field's tail being confused for the next field's head.
 */
function stateFingerprint(groupJson, dataJson, deleteToken) {
	return `${groupJson}\u0000${dataJson || ''}\u0000${deleteToken || ''}`;
}

function noteStorageError(where, e) {
	storageLastError = { where, message: String(e && e.message || e).slice(0, 200), at: Date.now() };
	console.warn(`Upstash ${where} failed:`, storageLastError.message);
}

async function upstashFetch(path, body) {
	const res = await fetch(`${UPSTASH_URL}${path}`, {
		method: 'POST',
		headers: {
			Authorization: `Bearer ${UPSTASH_TOKEN}`,
			'Content-Type': 'application/json'
		},
		body: JSON.stringify(body),
		// Without this a hung connection would block startup forever and the
		// process would never bind a port.
		signal: AbortSignal.timeout(UPSTASH_TIMEOUT_MS)
	});
	if (!res.ok) {
		throw new Error(`${res.status} ${(await res.text()).slice(0, 200)}`);
	}
	return res.json();
}

/** One command: ['SET', key, value] -> result */
async function upstash(command) {
	return (await upstashFetch('', command)).result;
}

/**
 * Several commands in ONE round trip. /pipeline returns HTTP 200 with an array
 * of per-command {result} | {error}, so errors must be inspected explicitly —
 * res.ok alone would not catch them.
 */
async function upstashPipeline(commands) {
	if (!commands.length) return [];
	const arr = await upstashFetch('/pipeline', commands);
	const bad = Array.isArray(arr) ? arr.find((x) => x && x.error) : null;
	if (bad) throw new Error(`pipeline: ${String(bad.error).slice(0, 200)}`);
	return (arr || []).map((x) => (x ? x.result : null));
}

// Writes are serialised per key. Two state pushes for the same group can be
// milliseconds apart, and two in-flight HTTP requests have no ordering
// guarantee — without this the OLDER snapshot could land last and stick.
// Disbanded groups. Nothing may ever be written to one again.
const sealed = new Set();
const kvChains = new Map();
function kvEnqueue(key, task) {
	const prev = kvChains.get(key) || Promise.resolve();
	// Resolves true only when the write actually landed. Callers that cache a
	// "already stored this" marker must key off that, or a swallowed failure
	// would make them skip every retry.
	const next = prev.then(task, task).then(
		() => true,
		(e) => { noteStorageError(`write ${key}`, e); return false; }
	);
	kvChains.set(key, next);
	next.finally(() => { if (kvChains.get(key) === next) kvChains.delete(key); });
	return next;
}

/**
 * Store one record and index it. Fire-and-forget: a storage blip must never
 * break sync. ttlSeconds lets Redis expire the record itself, so invite codes
 * cannot outlive their validity even if the hourly sweep never runs.
 */
function kvPut(key, indexKey, member, value, ttlSeconds) {
	if (!useUpstash || !storageHealthy) return Promise.resolve(false);
	// Never write over a record we failed to read — we'd be replacing data we
	// cannot see with a view that may be less complete.
	if (unreadable.has(member)) return Promise.resolve(false);
	const json = JSON.stringify(value);
	if (json.length > MAX_VALUE_BYTES) {
		noteStorageError(`write ${key}`, new Error(`record too large (${json.length} bytes) — not persisted`));
		return Promise.resolve(false);
	}
	const setCmd = ttlSeconds > 0
		? ['SET', key, json, 'EX', String(Math.ceil(ttlSeconds))]
		: ['SET', key, json];
	const tag = `${indexKey}|${member}`;
	return kvEnqueue(key, async () => {
		if (indexed.has(tag)) {
			await upstash(setCmd);
		} else {
			// One request for both, so the value can't land without its index entry
			await upstashPipeline([setCmd, ['SADD', indexKey, member]]);
			indexed.add(tag);
		}
	});
}

/** Remove one record from storage and its index. */
function kvDelete(key, indexKey, member) {
	if (!useUpstash || !storageHealthy) return;
	const tag = `${indexKey}|${member}`;
	kvEnqueue(key, async () => {
		await upstashPipeline([['DEL', key], ['SREM', indexKey, member]]);
		indexed.delete(tag);
	});
}

/** Read every indexed record back into a Map at startup, in two round trips. */
async function kvLoadAll(indexKey, keyFor) {
	const out = new Map();
	if (!useUpstash) return out;
	const members = (await upstash(['SMEMBERS', indexKey])) || [];
	if (!members.length) return out;
	// One pipelined batch instead of N sequential GETs: boot latency is added to
	// every cold start, and this server cold-starts on every spindown wake.
	const values = await upstashPipeline(members.map((m) => ['GET', keyFor(m)]));
	const orphans = [];
	members.forEach((m, i) => {
		indexed.add(`${indexKey}|${m}`);
		const raw = values[i];
		if (!raw) {
			// Value gone (TTL expired) but the index still lists it — tidy up, or
			// these accumulate forever. Done here rather than via kvDelete because
			// writes are correctly blocked until the load succeeds.
			orphans.push(m);
			return;
		}
		try { out.set(m, JSON.parse(raw)); unreadable.delete(m); }
		catch (e) {
			// The record is THERE, we just can't decode it. Quarantine it rather
			// than letting it look absent — see the `unreadable` comment.
			unreadable.add(m);
			noteStorageError(`parse ${keyFor(m)}`, e);
		}
	});
	if (orphans.length) {
		try {
			await upstash(['SREM', indexKey, ...orphans]);
			orphans.forEach((m) => indexed.delete(`${indexKey}|${m}`));
		} catch (e) {
			noteStorageError('index cleanup', e); // cosmetic, never fatal
		}
	}
	return out;
}

// --- File persistence (fallback when Upstash isn't configured) ---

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
	if (useUpstash) return; // Upstash is the source of truth; skip the disposable disk
	try {
		fs.writeFileSync(filePath, JSON.stringify(Object.fromEntries(map)), 'utf8');
	} catch (e) {
		console.warn(`Failed to save ${filePath}:`, e.message);
	}
}

async function loadInviteCodes() {
	const now = Date.now();
	if (useUpstash) {
		const stored = await kvLoadAll(K_INVITE_INDEX, K_INVITE);
		for (const [code, entry] of stored) {
			// Expired entries are simply not loaded; Redis reaps the keys itself
			// via the TTL set in kvPut, so no write is needed here (and writes are
			// blocked until the load succeeds anyway).
			if (entry && entry.expiresAt > now) inviteCodes.set(code.toUpperCase(), entry);
		}
		console.log(`Loaded ${inviteCodes.size} invite codes from Upstash`);
		return;
	}
	const data = loadFromFile(INVITE_FILE);
	if (data) {
		for (const [code, entry] of Object.entries(data)) {
			if (entry.expiresAt > now) {
				inviteCodes.set(code.toUpperCase(), entry);
			}
		}
		console.log(`Loaded ${inviteCodes.size} invite codes from disk`);
	}
}

async function loadGroupStates() {
	if (useUpstash) {
		const stored = await kvLoadAll(K_STATE_INDEX, K_STATE);
		for (const [groupId, state] of stored) {
			groupStates.set(groupId, state);
			// Seed the write-dedupe fingerprint, so a client re-publishing the same
			// state after a restart doesn't cost a redundant write.
			lastWritten.set(groupId, stateFingerprint(state.groupJson, state.dataJson, state.deleteToken));
			if (state.sealed) sealed.add(groupId);
		}
		try {
			const ids = await upstash(['SMEMBERS', K_SEALED]);
			if (Array.isArray(ids)) for (const id of ids) sealed.add(id);
		} catch (e) {
			// Not fatal, but it means a disbanded group could accept writes again
			// until the next boot, so it must be loud.
			noteStorageError('load sealed set', e);
		}
		console.log(`Loaded ${groupStates.size} group states from Upstash (${sealed.size} sealed)`);
		return;
	}
	const data = loadFromFile(STATE_FILE);
	if (data) {
		for (const [groupId, state] of Object.entries(data)) {
			groupStates.set(groupId, state);
		}
		for (const [gid, st2] of groupStates) if (st2 && st2.sealed) sealed.add(gid);
		console.log(`Loaded ${groupStates.size} group states from disk (${sealed.size} sealed)`);
	}
}

// Load on startup. With Upstash this is the whole point: state survives the
// wipe that every redeploy and every idle-spindown wake inflicts on the disk.
//
// Two rules make this safe:
//  - the wait is BOUNDED, so a hung storage call can never stop the port opening;
//  - storageHealthy only becomes true on a genuine successful read. Until then
//    every write is refused, because booting empty and then accepting a client's
//    partial view would overwrite the very data we failed to read.
const storageReady = (async () => {
	console.log(useUpstash
		? 'Storage: Upstash Redis (durable)'
		: 'Storage: local files (EPHEMERAL — data is lost on redeploy/spindown). '
			+ 'Set UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN to persist.');
	try {
		const load = (async () => {
			await loadInviteCodes();
			await loadGroupStates();
		})();
		await Promise.race([
			load,
			new Promise((_, reject) => setTimeout(
				() => reject(new Error(`storage load exceeded ${STORAGE_LOAD_BUDGET_MS}ms`)),
				STORAGE_LOAD_BUDGET_MS).unref())
		]);
		storageHealthy = true;
		if (useUpstash) console.log('Storage load OK — writes enabled');
	} catch (e) {
		storageHealthy = false;
		noteStorageError('startup load', e);
		console.error('DEGRADED: could not read durable storage. Serving live traffic, '
			+ 'but NOT writing (so nothing already stored can be overwritten). '
			+ 'Check UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN.');
	}
})();

// A storage hiccup must never take the process down.
process.on('unhandledRejection', (e) => noteStorageError('unhandled', e));

// --- REST: Health ---

app.get('/health', (_req, res) => {
	const roomCount = rooms.size;
	let connectionCount = 0;
	for (const clients of rooms.values()) connectionCount += clients.size;
	res.json({
		status: 'ok',
		// 'upstash' = data survives redeploys and idle spindown.
		// 'ephemeral-file' = data is LOST on every wipe (credentials not set).
		storage: useUpstash ? 'upstash' : 'ephemeral-file',
		// Reality, not configuration: false means the credentials are set but the
		// data could not actually be read (bad token, quota, outage), so writes are
		// suspended to protect what is already stored.
		storageHealthy,
		storageLastError,
		// Only present when the configured URL could not be parsed. Contains no
		// secret — the token is never exposed here.
		urlDiagnostic,
		upstashHost: UPSTASH_URL || null,
		tokenLength: UPSTASH_TOKEN.length,
		rooms: roomCount,
		connections: connectionCount,
		inviteCodes: inviteCodes.size,
		groupStates: groupStates.size,
		sealedGroups: sealed.size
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
	// A disbanded group can never be re-invited into.
	if (groupId && sealed.has(groupId)) {
		return res.status(410).json({ error: 'This group has been disbanded' });
	}
	if (!code || !groupId || !groupJson) {
		return res.status(400).json({ error: 'Missing code, groupId, or groupJson' });
	}
	const key = code.toUpperCase();
	const entry = {
		groupId,
		groupJson,
		expiresAt: Date.now() + 24 * 60 * 60 * 1000
	};
	inviteCodes.set(key, entry);
	// 24h TTL so Redis expires the code itself even if this process never runs
	// its hourly sweep again (spindown/redeploy makes that likely).
	kvPut(K_INVITE(key), K_INVITE_INDEX, key, entry, 24 * 60 * 60);
	saveToFile(INVITE_FILE, inviteCodes);
	console.log(`Stored invite code ${key} for group ${groupId}`);
	res.json({ ok: true });
});

app.get('/api/invite/:code', (req, res) => {
	const key = req.params.code.toUpperCase();
	const entry = inviteCodes.get(key);
	// A code minted before the group was disbanded must not resolve.
	if (entry && sealed.has(entry.groupId)) {
		return res.status(404).json({ error: 'Invalid or expired invite code' });
	}
	if (!entry) {
		// Never seen it — this endpoint is public, so spending storage commands on
		// codes that never existed would let anyone drain the quota.
		console.log(`Invite code ${key} not found`);
		return res.status(404).json({ error: 'Invalid or expired invite code' });
	}
	if (entry.expiresAt < Date.now()) {
		inviteCodes.delete(key);
		kvDelete(K_INVITE(key), K_INVITE_INDEX, key);
		saveToFile(INVITE_FILE, inviteCodes);
		console.log(`Invite code ${key} expired`);
		return res.status(404).json({ error: 'Invalid or expired invite code' });
	}
	console.log(`Invite code ${key} looked up successfully`);
	res.json({ groupId: entry.groupId, groupJson: entry.groupJson });
});

app.delete('/api/invite/:code', (req, res) => {
	const key = req.params.code.toUpperCase();
	const existed = inviteCodes.delete(key);
	// Public endpoint: only spend storage commands on codes that actually existed.
	if (existed) {
		kvDelete(K_INVITE(key), K_INVITE_INDEX, key);
		saveToFile(INVITE_FILE, inviteCodes);
	}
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
		// "I couldn't read storage" is NOT the same as "this group has no state".
		// Answering 404 in that case would tell the client the group is empty, and
		// its own partial view would then become the new truth. 503 makes the
		// client treat it as a transient failure and retry instead.
		if (useUpstash && (!storageHealthy || unreadable.has(groupId))) {
			return res.status(503).json({ error: 'Storage unavailable — try again shortly' });
		}
		return res.status(404).json({ error: 'No state found for this group' });
	}
	// Includes publisher/timestamp/signature so the fetching client can verify
	// the snapshot was produced by a member holding the group secret.
	// The delete credential must never leave the server or the seal gate is
	// decorative. tokenBound lets you verify binding without leaking it.
	const { deleteToken, ...safe } = state;
	res.json({ ...safe, tokenBound: Boolean(deleteToken) });
});


/**
 * Disband a group: replace its stored record with the client's tombstone
 * snapshot and freeze the key against all further writes.
 *
 * The record is SEALED, not deleted. That tombstone is the only way an offline
 * member ever learns the group is gone — delete it and their catch-up fetch
 * 404s, leaving them on a group that no longer exists. What survives holds no
 * roster, no items and no secret, and expires on its own after SEAL_TTL_SECONDS.
 */
app.post('/api/seal/:groupId', (req, res) => {
	const gid = req.params.groupId;

	// Never act destructively on a view we could not read.
	if (useUpstash && (!storageHealthy || unreadable.has(gid))) {
		return res.status(503).json({ error: 'Storage unavailable, try again shortly' });
	}

	const { groupJson, dataJson, publisher, timestamp, signature } = req.body || {};
	if (!groupJson || !signature) {
		return res.status(400).json({ error: 'groupJson and signature are required' });
	}

	// No unbound tier. The disbanding client's own state push binds the token
	// moments earlier, so the legitimate path always finds a binding — and
	// refusing unbound seals is what stops anyone disbanding a stranger's group.
	const bound = (groupStates.get(gid) || {}).deleteToken;
	if (!bound) {
		return res.status(403).json({ error: 'No delete token bound for this group' });
	}
	const presented = Buffer.from(String(req.get('X-Group-Token') || ''));
	const expected = Buffer.from(String(bound));
	if (presented.length !== expected.length || !crypto.timingSafeEqual(presented, expected)) {
		return res.status(403).json({ error: 'Invalid group token' });
	}

	const record = {
		groupJson,
		dataJson: dataJson || null,
		publisher: publisher || null,
		timestamp: timestamp || null,
		signature,
		deleteToken: bound,
		sealed: true,
		updatedAt: Date.now()
	};

	sealed.add(gid);
	groupStates.set(gid, record);
	lastWritten.delete(gid);

	// Through the SAME per-key chain the heartbeat uses. Writing outside it would
	// genuinely race an in-flight push and let the pre-disband record land last.
	kvEnqueue(K_STATE(gid), async () => {
		await upstashPipeline([
			['SET', K_STATE(gid), JSON.stringify(record), 'EX', String(SEAL_TTL_SECONDS)],
			['SADD', K_SEALED, gid]
		]);
	});
	saveToFile(STATE_FILE, groupStates);

	// Every invite bound to the group dies with it.
	let invitesRemoved = 0;
	for (const [code, entry] of [...inviteCodes]) {
		if (entry && entry.groupId === gid) {
			inviteCodes.delete(code);
			kvDelete(K_INVITE(code), K_INVITE_INDEX, code);
			invitesRemoved++;
		}
	}
	if (invitesRemoved > 0) saveToFile(INVITE_FILE, inviteCodes);

	// Announce it as an ordinary live state frame, so clients that predate this
	// endpoint apply the tombstone through the path they already have.
	const clients = rooms.get(gid);
	if (clients) {
		const payload = JSON.stringify({
			type: 'state',
			groupId: gid,
			groupJson,
			dataJson: dataJson || null,
			publisher: publisher || null,
			timestamp: timestamp || null,
			signature,
			live: true
		});
		for (const client of clients) {
			if (client.readyState === 1) client.send(payload);
		}
	}

	console.log(`Group ${gid} sealed by ${publisher || 'unknown'} (${invitesRemoved} invite codes removed)`);
	res.json({ ok: true, sealed: true, invitesRemoved });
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
			// The signature MUST be forwarded. Receivers verify every sync event and
			// drop anything unsigned, so leaving it out silently killed the whole
			// live-event channel - peers only ever saw changes via the full-state
			// push below, which is why sync appeared to work at all.
			const payload = JSON.stringify({
				type: 'sync',
				groupId: msg.groupId,
				event: msg.event,
				signature: msg.signature || null
			});
			for (const client of clients) {
				if (client !== ws && client.readyState === 1) {
					client.send(payload);
				}
			}
		}
		else if (msg.type === 'state' && msg.groupId) {
			// A disbanded group is final. Refusing here is what stops a peer's
			// in-flight heartbeat landing after the disband and resurrecting the
			// roster, items and secret we just replaced with a tombstone.
			if (sealed.has(msg.groupId)) return;
			// Client is pushing updated state — store it for GET /api/state catch-up.
			// Keep publisher/timestamp/signature so a later fetch can be verified.
			if (msg.groupJson) {
				const record = {
					groupJson: msg.groupJson,
					dataJson: msg.dataJson || null,
					publisher: msg.publisher || null,
					timestamp: msg.timestamp || null,
					signature: msg.signature || null,
					updatedAt: Date.now()
				};

				// Bearer credential for POST /api/seal, bound on FIRST sight and never
				// rebindable. Derived client-side from the group secret, so only a
				// member can produce it - and a later mismatched token is ignored
				// rather than rejected, so nobody can steal a bound group.
				const prevRecord = groupStates.get(msg.groupId);
				record.deleteToken = (prevRecord && prevRecord.deleteToken)
					? prevRecord.deleteToken
					: (msg.deleteToken || null);
				// While storage is degraded we deliberately do NOT cache this in
				// memory either: doing so would make /api/state answer 200 with this
				// one client's view as authoritative catch-up, which is the same
				// "first client becomes the truth" failure the 503 guard prevents —
				// just moved from disk into RAM. Live relaying below still works.
				const degraded = useUpstash && (!storageHealthy || unreadable.has(msg.groupId));
				if (!degraded) {
					groupStates.set(msg.groupId, record);
					// Only spend a storage write when the content actually changed.
					// Clients re-publish identical state on a timer, and persisting
					// that would burn quota proportional to uptime rather than to
					// real activity.
					const fingerprint = stateFingerprint(msg.groupJson, msg.dataJson, record.deleteToken);
					if (lastWritten.get(msg.groupId) !== fingerprint) {
						// Record the fingerprint only once the write has actually landed.
						// Marking it up front would let one swallowed failure — an oversize
						// record, a transient Upstash error — suppress every identical
						// retry that follows, stranding the group at whatever was last
						// persisted with nothing in the logs after the first error.
						const gid = msg.groupId;
						kvPut(K_STATE(gid), K_STATE_INDEX, gid, record).then((stored) => {
							if (stored) lastWritten.set(gid, fingerprint);
							else lastWritten.delete(gid);
						});
						saveToFile(STATE_FILE, groupStates);
					}
				}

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
			kvDelete(K_INVITE(code), K_INVITE_INDEX, code);
			removed++;
		}
	}
	if (removed > 0) {
		saveToFile(INVITE_FILE, inviteCodes);
		console.log(`Cleaned up ${removed} expired invite codes`);
	}
}, 60 * 60 * 1000);

// Wait for stored state to load before accepting traffic, so a client that
// connects the instant we wake doesn't get told the group has no state (which
// it would then "helpfully" overwrite with its own partial view).
storageReady.finally(() => {
	server.listen(PORT, () => {
		console.log(`Relay server running on port ${PORT}`);
	});
});
