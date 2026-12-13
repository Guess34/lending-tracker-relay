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

// Challenge Board keeps many small records here, all named "cb1-...". Reading
// every one at boot would push the load toward its budget, and missing that
// budget stops writes for everyone. So they stay in storage until first asked
// for: notLoaded holds the ones the index lists that we have not read yet.
const isCbRecord = (id) => typeof id === 'string' && id.startsWith('cb1-');
// A record's name is all an outsider needs to find its group's room, and an
// invite code is all they need to join, so the errors shown on /health name a
// Challenge Board key without them.
const shownKey = (key) => (key.startsWith('lt:state:cb1-') ? 'lt:state:cb1-...'
	: key.startsWith('lt:invite:CB_') ? 'lt:invite:CB_...' : key);
const notLoaded = new Set();
const pendingReads = new Map();     // name -> its one read in flight, shared by every ask
// name -> when its last read failed (performance.now(), so a clock change
// cannot shorten or stretch the wait). While storage is failing, asking again
// at once would spend a storage command per request, so it waits a little.
const readFailedAt = new Map();
const READ_RETRY_MS = 10000;

// Set in the host's dashboard, for Lending Tracker's safety, and only shown on
// /health when set: how many Challenge Board records plugins may grow to, and a
// switch that has every Challenge Board plugin stop until it is taken off. The
// plugins do what these say; the relay itself treats their traffic as before.
const rawCbMax = (process.env.CB_MAX_RECORDS || '').trim();
const cbMaxRecords = rawCbMax !== '' && Number(rawCbMax) >= 0 && Number.isFinite(Number(rawCbMax)) ? Math.floor(Number(rawCbMax)) : undefined;
const cbStop = process.env.CB_STOP === '1' ? true : undefined;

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
// Fields that differ between plugin versions but say nothing about whether
// the group actually CHANGED. During a staggered rollout an updated and a
// not-yet-updated client publish different shapes of the same state, so
// without this every heartbeat from every member counts as a change and
// gets written - which is quota proportional to headcount and uptime
// rather than to real activity.
//
// COMPARISON ONLY. The stored bytes are never touched: they are covered by
// a signature the clients verify, and editing one would break every client.
const VOLATILE_FIELDS = /"(syncSecret|disbandedAt|disbandedBy)":("[^"]*"|-?\d+|null),?/g;

function normaliseForFingerprint(json) {
	if (typeof json !== 'string') return json;
	// Removing a field leaves the comma that separated it, and whether that
	// comma is leading or trailing depends on where the field sat - so the two
	// client versions would STILL differ without tidying the separators.
	return json.replace(VOLATILE_FIELDS, '')
		.replace(/,+/g, ',')
		.replace(/,}/g, '}')
		.replace(/{,/g, '{');
}

function stateFingerprint(groupJson, dataJson) {
	return `${normaliseForFingerprint(groupJson)}\u0000${dataJson || ''}`;
}

// K_STATE and stateFingerprint both drop a message field into a template
// string. Text and numbers always convert, and so does an ordinary object (it
// becomes "[object Object]"). But an object can be shaped so the conversion
// itself throws - {"toString":1} is enough - and nothing here expects that.
// This asks "would it convert?" up front. The value itself is never changed.
function canBeText(value) {
	try { String(value); return true; } catch { return false; }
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
const kvChains = new Map();
function kvEnqueue(key, task) {
	const prev = kvChains.get(key) || Promise.resolve();
	// Resolves true only when the write actually landed. Callers that cache a
	// "already stored this" marker must key off that, or a swallowed failure
	// would make them skip every retry.
	const next = prev.then(task, task).then(
		() => true,
		(e) => { noteStorageError(`write ${shownKey(key)}`, e); return false; }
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
		noteStorageError(`write ${shownKey(key)}`, new Error(`record too large (${json.length} bytes) — not persisted`));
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
async function kvLoadAll(indexKey, keyFor, later) {
	const out = new Map();
	if (!useUpstash) return out;
	const listed = (await upstash(['SMEMBERS', indexKey])) || [];
	// Challenge Board records are only noted in `later` and read on first ask.
	// They stay indexed, so a later write for one skips the SADD.
	const members = later ? listed.filter((m) => {
		if (!isCbRecord(m)) return true;
		indexed.add(`${indexKey}|${m}`);
		later.add(m);
		return false;
	}) : listed;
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

/**
 * Read one record left in storage at boot (see notLoaded). Asks that arrive
 * while it is in flight share it. Never rejects: a failed read leaves the name
 * not loaded, so it is answered 503 and the next ask tries again.
 */
function readOnFirstAsk(groupId) {
	if (pendingReads.has(groupId)) return pendingReads.get(groupId);
	const read = (async () => {
		let raw;
		// The labels this puts on /health carry no name: a record name is all an
		// outsider needs to find a group's room.
		try {
			raw = await upstash(['GET', K_STATE(groupId)]);
			// Only null means gone. A reply with no result or anything but text says
			// nothing about the record, so it is a failed read, never "gone" (that
			// would answer 404 for a record that exists) and never quarantined.
			if (raw !== null && typeof raw !== 'string') throw new Error('reply was not a stored value');
		} catch (e) {
			readFailedAt.set(groupId, performance.now());
			noteStorageError('read on first ask', e);
			return;
		}
		readFailedAt.delete(groupId);
		// A push that landed while we waited is newer than what we read: keep it.
		if (groupStates.has(groupId)) return;
		if (raw === null) {
			// Value gone but the index still lists it. The index entry is left alone:
			// a tidy here could land after a newer push's SADD and hide that record
			// after a restart. Forgetting it was indexed makes the next write re-add it.
			notLoaded.delete(groupId);
			indexed.delete(`${K_STATE_INDEX}|${groupId}`);
			return;
		}
		let state, fingerprint;
		try {
			state = JSON.parse(raw);
			// Only an object can be a record we stored. Anything else is undecodable
			// too (and 0, false or "" would otherwise be answered as a false 404).
			if (!state || typeof state !== 'object') throw new Error('not a stored record');
			fingerprint = stateFingerprint(state.groupJson, state.dataJson);
		} catch (e) {
			// There but undecodable: quarantined exactly as at boot.
			unreadable.add(groupId);
			noteStorageError('parse on first ask', e);
			return;
		}
		groupStates.set(groupId, state);
		// Seeded as at boot, so re-publishing the same state costs no write.
		lastWritten.set(groupId, fingerprint);
		notLoaded.delete(groupId);
	})().finally(() => pendingReads.delete(groupId));
	pendingReads.set(groupId, read);
	return read;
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
		const stored = await kvLoadAll(K_STATE_INDEX, K_STATE, notLoaded);
		for (const [groupId, state] of stored) {
			groupStates.set(groupId, state);
			// Seed the write-dedupe fingerprint, so a client re-publishing the same
			// state after a restart doesn't cost a redundant write.
			lastWritten.set(groupId, stateFingerprint(state.groupJson, state.dataJson));
		}
		console.log(`Loaded ${groupStates.size} group states from Upstash`);
		return;
	}
	const data = loadFromFile(STATE_FILE);
	if (data) {
		for (const [groupId, state] of Object.entries(data)) {
			groupStates.set(groupId, state);
		}
		console.log(`Loaded ${groupStates.size} group states from disk`);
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
	// Challenge Board records we know of: still in storage, or read into memory.
	let cbRecords = notLoaded.size;
	for (const id of groupStates.keys()) if (isCbRecord(id) && !notLoaded.has(id)) cbRecords++;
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
		cbRecords,
		cbMaxRecords,
		cbStop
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
	// code must be text (toUpperCase below) and groupId must convert to text (the
	// log line below). Anything else is a malformed request, not a server error.
	if (typeof code !== 'string' || !code || !groupId || !groupJson || !canBeText(groupId)) {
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

// A Challenge Board record left in storage at boot is read on its first ask,
// then answered by the handler below as if it had been in memory all along.
// Only a name the index listed is ever read: this endpoint is public, so any
// other name must never cost a storage command.
app.get('/api/state/:groupId', (req, res, next) => {
	const { groupId } = req.params;
	if (!notLoaded.has(groupId) || groupStates.has(groupId) || !storageHealthy || unreadable.has(groupId)) {
		return next();
	}
	// Failed a moment ago: answered 503 below without another storage command.
	if (readFailedAt.has(groupId) && performance.now() - readFailedAt.get(groupId) < READ_RETRY_MS) return next();
	readOnFirstAsk(groupId).then(() => next(), next);
});

app.get('/api/state/:groupId', (req, res) => {
	const { groupId } = req.params;
	const state = groupStates.get(groupId);
	if (!state) {
		// "I couldn't read storage" is NOT the same as "this group has no state".
		// Answering 404 in that case would tell the client the group is empty, and
		// its own partial view would then become the new truth. 503 makes the
		// client treat it as a transient failure and retry instead.
		// The same goes for a record the read above could not load.
		if (useUpstash && (!storageHealthy || unreadable.has(groupId) || notLoaded.has(groupId))) {
			return res.status(503).json({ error: 'Storage unavailable — try again shortly' });
		}
		return res.status(404).json({ error: 'No state found for this group' });
	}
	// Includes publisher/timestamp/signature so the fetching client can verify
	// the snapshot was produced by a member holding the group secret.
	res.json(state);
});

// --- HTTP + WebSocket server ---

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Safety net for socket event handlers. A throw inside a ws listener is not a
// failed promise, so the unhandledRejection hook above never sees it: it is an
// uncaught exception, Node exits, Render restarts the process, and every
// member's connection drops at once. Anyone can open a socket here, so a
// message that trips a bug must cost one log line, never the whole relay.
//
// Deliberately NOT process.on('uncaughtException'): that would also swallow
// errors from places where carrying on is not known to be safe. Here we know
// exactly what was interrupted - one message from one client - and the worst
// outcome is that one message being half-handled.
function safely(what, handler) {
	return (...args) => {
		try {
			handler(...args);
		} catch (e) {
			// Error plus the first two stack lines: enough to find the line to fix.
			const where = String(e && e.stack || e).split('\n').slice(0, 3).map((s) => s.trim()).join(' | ');
			console.warn(`Ignored a ${what} that threw:`, where.slice(0, 300));
		}
	};
}

wss.on('connection', (ws) => {
	ws._rooms = new Set();
	ws._playerName = null;
	ws._world = 0;
	// Liveness flag for the heartbeat sweep below. A client that crashes or loses
	// network never sends a close frame; without ping/pong its readyState stays
	// OPEN and it would sit in presence forever.
	ws.isAlive = true;
	ws.on('pong', () => { ws.isAlive = true; });
	// ws reports a broken frame (bad UTF-8, an unmasked or oversized frame) by
	// emitting 'error' on the socket, and Node turns an 'error' event that has
	// no listener into an uncaught exception - the same whole-relay crash as
	// above. ws is already closing the socket by then, so just say what happened.
	ws.on('error', (e) => console.warn('Socket error:', String(e && e.message || e).slice(0, 200)));

	ws.on('message', safely('message', (raw) => {
		let msg;
		try { msg = JSON.parse(raw); } catch { return; }
		// "null" is valid JSON, so it gets past the parse above, and reading .type
		// off null throws. Everything this relay understands is a JSON object.
		if (msg === null || typeof msg !== 'object') return;

		if (msg.type === 'join' && msg.groupId) {
			// Join room
			if (!rooms.has(msg.groupId)) rooms.set(msg.groupId, new Set());
			rooms.get(msg.groupId).add(ws);
			ws._rooms.add(msg.groupId);
			// Text only: broadcastPresence calls toLowerCase() on it. Anything
			// else counts as "no name" - in the room, just not listed.
			ws._playerName = (typeof msg.playerName === 'string' && msg.playerName) || null;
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
			// Client is pushing updated state — store it for GET /api/state catch-up.
			// Keep publisher/timestamp/signature so a later fetch can be verified.
			// A state whose key or content cannot become text (see canBeText) is
			// refused here, before anything is cached, rather than half-stored.
			if (msg.groupJson && canBeText(msg.groupId) && canBeText(msg.groupJson) && canBeText(msg.dataJson)) {
				const record = {
					groupJson: msg.groupJson,
					dataJson: msg.dataJson || null,
					publisher: msg.publisher || null,
					timestamp: msg.timestamp || null,
					signature: msg.signature || null,
					updatedAt: Date.now()
				};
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
					const fingerprint = stateFingerprint(msg.groupJson, msg.dataJson);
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
	}));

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
		// Text only, checked here as well as at join: leave and close land here too.
		if (typeof name !== 'string' || !name) continue;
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
