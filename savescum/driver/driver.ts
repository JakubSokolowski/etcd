import * as sdk from "./savescum.ts";

const FALLBACK_NODES = (
  process.env.ETCD_FALLBACK_NODES ?? "http://etcd1:2379,http://etcd2:2379,http://etcd3:2379"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const NUM_ACCOUNTS = 6;
const INITIAL_BALANCE = 100;
const TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const KV_KEYS = ["kv/alpha", "kv/beta", "kv/gamma", "kv/delta", "kv/epsilon"];
const DEL_KEYS = ["del/k0", "del/k1", "del/k2", "del/k3"];
const LOCK_KEY = "lock/singleton";
const WORKER_COUNT = 3;

interface EtcdHeader {
  cluster_id?: string;
  member_id?: string;
  revision?: string;
  raft_term?: string;
}

interface EtcdKv {
  key: string;
  create_revision?: string;
  mod_revision?: string;
  version?: string;
  value?: string;
  lease?: string;
}

interface EtcdRangeResp {
  header?: EtcdHeader;
  kvs?: EtcdKv[];
  count?: string;
}

interface EtcdPutResp {
  header?: EtcdHeader;
}

interface EtcdDeleteResp {
  header?: EtcdHeader;
  deleted?: string;
}

interface EtcdTxnResp {
  header?: EtcdHeader;
  succeeded?: boolean;
  responses?: Array<{
    response_range?: EtcdRangeResp;
    response_put?: EtcdPutResp;
  }>;
}

interface EtcdLeaseGrantResp {
  header?: EtcdHeader;
  ID?: string;
  TTL?: string;
}

interface EtcdStatusResp {
  header?: EtcdHeader;
  leader?: string;
  raftTerm?: string;
  dbSize?: string;
}

interface EtcdHashKvResp {
  header?: EtcdHeader;
  hash?: number;
  compact_revision?: string;
}

interface EtcdWatchEvent {
  type?: string; // "PUT" (or omitted = PUT) | "DELETE"
  kv?: EtcdKv;
}

interface EtcdWatchChunk {
  result?: {
    header?: EtcdHeader;
    watch_id?: string;
    created?: boolean;
    canceled?: boolean;
    compact_revision?: string;
    events?: EtcdWatchEvent[];
  };
  error?: { message?: string; code?: number };
}

function b64(s: string): string {
  return Buffer.from(s, "utf8").toString("base64");
}

function unb64(s?: string): string {
  if (!s) return "";
  return Buffer.from(s, "base64").toString("utf8");
}

function prefixEnd(prefix: string): string {
  const buf = Buffer.from(prefix, "utf8");
  for (let i = buf.length - 1; i >= 0; i--) {
    if (buf[i] < 0xff) {
      buf[i] += 1;
      return buf.subarray(0, i + 1).toString("base64");
    }
  }
  return Buffer.from([0]).toString("base64");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseIntSafe(s?: string): number {
  if (!s) return 0;
  const n = Number(s);
  return Number.isFinite(n) ? n : 0;
}

const endpoints: string[] = [...FALLBACK_NODES];
let maxSeenRevision = 0;
let maxSeenTerm = 0;
let lastCompactedRev = 0;
let lastLeader = "";
let leaderSwitches = 0;
let nextSeq = 1;
let nextLockEpoch = 1;

// Model for KV keys written exclusively via opKvPut (serialized per key by inFlightKv).
const kvModel = new Map<string, { minSeq: number; maxSeq: number; minRev: number }>();
const inFlightKv = new Set<string>();
const inFlightDel = new Set<string>();

// Track committed mutations (both PUT and DELETE) for compaction & watch-boundary verification
interface CommittedMutation {
  key: string;
  rev: number;
  kind: "PUT" | "DELETE";
}
const recentMutations: CommittedMutation[] = [];
function recordMutation(m: CommittedMutation): void {
  recentMutations.push(m);
  if (recentMutations.length > 200) {
    recentMutations.shift();
  }
}

const activeLeases = new Map<
  string,
  { leaseId: string; key: string; grantedAtMs: number; ttlMs: number }
>();

function observeHeader(header?: EtcdHeader, minRevAtStart?: number, endpoint?: string): void {
  if (!header) return;
  const rev = parseIntSafe(header.revision);
  const term = parseIntSafe(header.raft_term);
  if (minRevAtStart !== undefined && rev > 0) {
    sdk.always("etcd_monotonic_revision", rev >= minRevAtStart, {
      observed: rev,
      minRevAtStart,
      endpoint,
    });
  }
  if (rev > maxSeenRevision) {
    maxSeenRevision = rev;
  }
  if (term > maxSeenTerm) {
    maxSeenTerm = term;
    sdk.explore("etcd_raft_term", String(Math.min(term, 12)));
  }
}

async function etcdPost<T>(
  endpoint: string,
  path: string,
  body: Record<string, unknown>,
  timeoutMs = 1500
): Promise<
  | { ok: true; data: T; minRevAtStart: number }
  | { ok: false; transient: boolean; error: string }
> {
  const minRevAtStart = maxSeenRevision;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(`${endpoint}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: ctrl.signal,
    });
    const text = await res.text();
    if (!res.ok) {
      const transient =
        res.status >= 500 ||
        res.status === 429 ||
        /timeout|leader|unavailable|canceled|no leader|too many|corrupt|closing|stopped|quorum|compacted/i.test(
          text
        );
      return { ok: false, transient, error: `HTTP ${res.status}: ${text.slice(0, 200)}` };
    }
    const parsed = JSON.parse(text) as T & { error?: string; message?: string; code?: number };
    const errText =
      typeof parsed?.error === "string" && parsed.error.length > 0
        ? parsed.error
        : typeof parsed?.message === "string" &&
            typeof parsed?.code === "number" &&
            parsed.code !== 0
          ? parsed.message
          : "";
    if (errText) {
      const transient =
        /timeout|leader|unavailable|canceled|no leader|too many|closing|stopped|quorum|compacted/i.test(
          errText
        );
      return { ok: false, transient, error: errText };
    }
    return { ok: true, data: parsed, minRevAtStart };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { ok: false, transient: true, error: msg };
  } finally {
    clearTimeout(timer);
  }
}

function pickEndpoint(): string {
  return sdk.randomChoice(endpoints);
}

async function waitForClusterReady(): Promise<void> {
  for (let attempt = 0; attempt < 200; attempt++) {
    let healthyCount = 0;
    for (const ep of endpoints) {
      const r = await etcdPost<EtcdStatusResp>(ep, "/v3/maintenance/status", {}, 800);
      if (r.ok && r.data.leader && r.data.leader !== "0") {
        healthyCount += 1;
        lastLeader = r.data.leader;
        observeHeader(r.data.header, undefined, ep);
      }
    }
    if (healthyCount === endpoints.length) {
      return;
    }
    await sleep(150);
  }
  throw new Error("etcd cluster did not become ready with all 3 members");
}

async function seedAccounts(): Promise<void> {
  const ops = Array.from({ length: NUM_ACCOUNTS }, (_, i) => ({
    request_put: {
      key: b64(`acct/${i}`),
      value: b64(String(INITIAL_BALANCE)),
    },
  }));
  for (let attempt = 0; attempt < 30; attempt++) {
    const ep = pickEndpoint();
    const r = await etcdPost<EtcdTxnResp>(ep, "/v3/kv/txn", {
      compare: [],
      success: ops,
      failure: [],
    });
    if (r.ok && r.data.succeeded) {
      observeHeader(r.data.header, r.minRevAtStart, ep);
      return;
    }
    await sleep(100);
  }
  throw new Error("failed to seed initial etcd accounts");
}

async function opKvPut(): Promise<void> {
  const key = sdk.randomChoice(KV_KEYS);
  if (inFlightKv.has(key)) return;
  inFlightKv.add(key);
  try {
    const seq = nextSeq++;
    const value = `v${seq}`;
    const prev = kvModel.get(key) ?? { minSeq: 0, maxSeq: 0, minRev: 0 };
    kvModel.set(key, { minSeq: prev.minSeq, maxSeq: seq, minRev: prev.minRev });
    sdk.op("kv_put", { key, seq });
    const ep = pickEndpoint();
    const r = await etcdPost<EtcdPutResp>(ep, "/v3/kv/put", {
      key: b64(key),
      value: b64(value),
    });
    if (!r.ok) {
      sdk.sometimes("etcd_kv_put_transient_err", r.transient);
      return;
    }
    observeHeader(r.data.header, r.minRevAtStart, ep);
    const rev = parseIntSafe(r.data.header?.revision);
    kvModel.set(key, { minSeq: seq, maxSeq: seq, minRev: Math.max(prev.minRev, rev) });
    if (rev > 0) recordMutation({ key, rev, kind: "PUT" });
    sdk.sometimes("etcd_kv_put_ok", true);
  } finally {
    inFlightKv.delete(key);
  }
}

async function opKvReadCheck(): Promise<void> {
  if (kvModel.size === 0) return;
  const key = sdk.randomChoice([...kvModel.keys()]);
  if (inFlightKv.has(key)) return;
  const expected = kvModel.get(key);
  if (!expected || expected.minSeq === 0) return;

  const ep = pickEndpoint();
  const r = await etcdPost<EtcdRangeResp>(ep, "/v3/kv/range", {
    key: b64(key),
  });
  if (!r.ok) {
    sdk.sometimes("etcd_kv_read_transient_err", r.transient);
    return;
  }
  observeHeader(r.data.header, r.minRevAtStart, ep);
  if (inFlightKv.has(key)) return;
  const latest = kvModel.get(key);
  if (!latest || latest.minSeq !== expected.minSeq || latest.maxSeq !== expected.maxSeq) return;

  const kv = r.data.kvs?.[0];
  const actualVal = unb64(kv?.value);
  const actualSeq = actualVal.startsWith("v") ? Number(actualVal.slice(1)) : -1;
  const actualModRev = parseIntSafe(kv?.mod_revision);
  const inBounds =
    kv !== undefined &&
    Number.isInteger(actualSeq) &&
    actualSeq >= expected.minSeq &&
    actualSeq <= expected.maxSeq;
  sdk.always("etcd_no_lost_writes", inBounds, {
    key,
    endpoint: ep,
    minSeq: expected.minSeq,
    maxSeq: expected.maxSeq,
    actual: kv ? actualVal : null,
    expectedMinRev: expected.minRev,
    actualModRev,
    respRev: r.data.header?.revision,
  });
  sdk.always("etcd_mod_revision_preserved", actualModRev >= expected.minRev, {
    key,
    endpoint: ep,
    actualModRev,
    expectedMinRev: expected.minRev,
  });
  if (inBounds && actualSeq > expected.minSeq) {
    kvModel.set(key, {
      minSeq: actualSeq,
      maxSeq: expected.maxSeq,
      minRev: Math.max(expected.minRev, actualModRev),
    });
  }
  sdk.sometimes("etcd_kv_read_ok", true);
}

async function opKvDeleteCycle(): Promise<void> {
  const key = sdk.randomChoice(DEL_KEYS);
  if (inFlightDel.has(key)) return;
  inFlightDel.add(key);
  try {
    const seq = nextSeq++;
    const ep1 = pickEndpoint();
    const put = await etcdPost<EtcdPutResp>(ep1, "/v3/kv/put", {
      key: b64(key),
      value: b64(`d${seq}`),
    });
    if (!put.ok) return;
    observeHeader(put.data.header, put.minRevAtStart, ep1);
    const putRev = parseIntSafe(put.data.header?.revision);
    if (putRev > 0) recordMutation({ key, rev: putRev, kind: "PUT" });

    const ep2 = pickEndpoint();
    const del = await etcdPost<EtcdDeleteResp>(ep2, "/v3/kv/deleterange", {
      key: b64(key),
    });
    if (!del.ok) return;
    observeHeader(del.data.header, del.minRevAtStart, ep2);
    const delRev = parseIntSafe(del.data.header?.revision);
    if (delRev > 0 && parseIntSafe(del.data.deleted) > 0) {
      recordMutation({ key, rev: delRev, kind: "DELETE" });
      sdk.reachable("etcd_kv_deleted");
    }

    // Immediate linearizable read on another endpoint must see key absent
    const ep3 = pickEndpoint();
    const check = await etcdPost<EtcdRangeResp>(ep3, "/v3/kv/range", {
      key: b64(key),
    });
    if (check.ok) {
      observeHeader(check.data.header, check.minRevAtStart, ep3);
      const present = (check.data.kvs?.length ?? 0) > 0;
      sdk.always("etcd_deleted_key_stays_deleted", !present, {
        key,
        delRev,
        endpoint: ep3,
        respRev: check.data.header?.revision,
      });
    }
  } finally {
    inFlightDel.delete(key);
  }
}

async function opCompact(): Promise<void> {
  if (maxSeenRevision < 8) return;
  // Sometimes compact directly on a recent DELETE revision (standard boundary), otherwise a few revs behind head
  const deletes = recentMutations.filter((m) => m.kind === "DELETE" && m.rev > lastCompactedRev);
  let targetRev = maxSeenRevision - sdk.drawInt(2, 8);
  if (deletes.length > 0 && sdk.drawBool(0.5)) {
    targetRev = sdk.randomChoice(deletes).rev;
  }
  if (targetRev <= lastCompactedRev || targetRev >= maxSeenRevision) return;

  const ep = pickEndpoint();
  const physical = sdk.drawBool(0.5);
  sdk.op("compact", { targetRev, physical });
  const r = await etcdPost<{ header?: EtcdHeader }>(
    ep,
    "/v3/kv/compaction",
    { revision: String(targetRev), physical },
    2000
  );
  if (!r.ok) return;
  observeHeader(r.data.header, r.minRevAtStart, ep);
  if (targetRev > lastCompactedRev) {
    lastCompactedRev = targetRev;
  }
  sdk.reachable("etcd_compaction_ok");
}

async function opDefrag(): Promise<void> {
  const ep = pickEndpoint();
  sdk.op("defrag", { endpoint: ep });
  const r = await etcdPost<{ header?: EtcdHeader }>(ep, "/v3/maintenance/defragment", {}, 3000);
  if (!r.ok) return;
  observeHeader(r.data.header, undefined, ep);
  sdk.reachable("etcd_defrag_ok");
}

async function opCrossMemberHashCheck(): Promise<void> {
  if (maxSeenRevision < 5) return;
  const minRev = Math.max(2, lastCompactedRev + 1);
  if (minRev >= maxSeenRevision) return;
  const rev = sdk.drawInt(minRev, maxSeenRevision);

  const results = await Promise.all(
    endpoints.map(async (ep) => {
      const r = await etcdPost<EtcdHashKvResp>(
        ep,
        "/v3/maintenance/hash_kv",
        { revision: String(rev) },
        1500
      );
      return { ep, r };
    })
  );

  const hashes = new Map<string, number>();
  for (const { ep, r } of results) {
    if (r.ok && typeof r.data.hash === "number" && r.data.hash !== 0) {
      const compactRev = parseIntSafe(r.data.compact_revision);
      if (compactRev <= rev) {
        hashes.set(ep, r.data.hash);
      }
    }
  }
  if (hashes.size >= 2) {
    const vals = [...hashes.values()];
    const allEqual = vals.every((h) => h === vals[0]);
    sdk.always("etcd_cross_member_hash_consistent", allEqual, {
      rev,
      hashes: Object.fromEntries(hashes),
    });
    if (allEqual) {
      sdk.reachable("etcd_cross_member_hash_verified");
    }
  }
}

async function opCompactedTxnRead(): Promise<void> {
  if (lastCompactedRev < 4) return;
  const oldRev = lastCompactedRev - 1;
  const key = sdk.randomChoice(KV_KEYS);
  const results = await Promise.all(
    endpoints.map(async (ep) => {
      const r = await etcdPost<EtcdTxnResp>(
        ep,
        "/v3/kv/txn",
        {
          compare: [],
          success: [{ request_range: { key: b64(key), revision: String(oldRev) } }],
          failure: [],
        },
        1500
      );
      return { ep, r };
    })
  );
  // A compacted revision must NEVER succeed with KV data on a linearizable TXN!
  for (const { ep, r } of results) {
    if (r.ok && r.data.succeeded) {
      const respRev = parseIntSafe(r.data.header?.revision);
      sdk.always("etcd_compacted_txn_rejected", false, {
        endpoint: ep,
        oldRev,
        lastCompactedRev,
        respRev,
        key,
      });
    }
  }
  sdk.reachable("etcd_compacted_txn_probed");
}

async function streamWatch(
  endpoint: string,
  createReq: Record<string, unknown>,
  durationMs: number,
  onChunk: (chunk: NonNullable<EtcdWatchChunk["result"]>) => void
): Promise<void> {
  const ctrl = new AbortController();
  const timer = durationMs > 0 ? setTimeout(() => ctrl.abort(), durationMs) : null;
  try {
    const res = await fetch(`${endpoint}/v3/watch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ create_request: createReq }),
      signal: ctrl.signal,
    });
    if (!res.ok || !res.body) return;
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buf = "";
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
      let nl = buf.indexOf("\n");
      while (nl !== -1) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (line.length > 0) {
          try {
            const parsed = JSON.parse(line) as EtcdWatchChunk;
            if (parsed.result) {
              onChunk(parsed.result);
            }
          } catch {
            // ignore partial/malformed frame on disconnect
          }
        }
        nl = buf.indexOf("\n");
      }
    }
  } catch {
    // normal abort or transient disconnect
  } finally {
    if (timer) clearTimeout(timer);
  }
}

async function backgroundWatcher(endpoint: string, idx: number): Promise<void> {
  let startRev = 1;
  while (true) {
    let lastEventRev = 0;
    let lastProgressRev = 0;
    const seenKeys = new Set<string>();
    const watchStart = startRev;

    await streamWatch(
      endpoint,
      {
        key: b64("kv/"),
        range_end: prefixEnd("kv/"),
        start_revision: String(watchStart),
        progress_notify: true,
      },
      0,
      (res) => {
        if (res.canceled) {
          const compactRev = parseIntSafe(res.compact_revision);
          if (compactRev > 0) {
            startRev = compactRev + 1;
          }
          return;
        }
        if (res.created) {
          sdk.reachable("etcd_watch_created");
          return;
        }
        const headerRev = parseIntSafe(res.header?.revision);
        const events = res.events ?? [];
        if (events.length === 0) {
          // Progress notification
          if (headerRev > 0) {
            sdk.reachable("etcd_watch_progress_received");
            if (lastProgressRev > 0) {
              sdk.always("etcd_watch_progress_monotonic", headerRev >= lastProgressRev, {
                endpoint,
                watcher: idx,
                prev: lastProgressRev,
                got: headerRev,
              });
            }
            if (headerRev > lastProgressRev) lastProgressRev = headerRev;
            if (headerRev + 1 > startRev) startRev = headerRev + 1;
          }
          return;
        }

        sdk.reachable("etcd_watch_event_received");
        let maxBatchModRev = 0;
        for (const ev of events) {
          const modRev = parseIntSafe(ev.kv?.mod_revision);
          const key = unb64(ev.kv?.key);
          const kind = ev.type ?? "PUT";
          if (modRev <= 0) continue;

          // 1. Events must never travel backwards in revision (#15271)
          sdk.always("etcd_watch_revision_monotonic", modRev >= lastEventRev, {
            endpoint,
            watcher: idx,
            key,
            modRev,
            lastEventRev,
          });

          // 2. Progress notify at P must never be followed by event at modRev <= P (#15220)
          if (lastProgressRev > 0) {
            sdk.always("etcd_watch_progress_synced", modRev > lastProgressRev, {
              endpoint,
              watcher: idx,
              key,
              modRev,
              lastProgressRev,
            });
          }

          // 3. No duplicate (key, modRev, kind) on the same watch stream (#17247)
          const tupleKey = `${key}@${modRev}:${kind}`;
          const isDup = seenKeys.has(tupleKey);
          sdk.always("etcd_watch_no_duplicate_event", !isDup, {
            endpoint,
            watcher: idx,
            key,
            modRev,
            kind,
          });
          seenKeys.add(tupleKey);
          if (seenKeys.size > 4000) seenKeys.clear();

          if (modRev > maxBatchModRev) maxBatchModRev = modRev;
        }
        if (maxBatchModRev > lastEventRev) lastEventRev = maxBatchModRev;
        if (maxBatchModRev + 1 > startRev) startRev = maxBatchModRev + 1;
      }
    );

    await sleep(150);
  }
}

// Generic Watch API probe: watching from a future revision must never deliver events < startRev (#20221)
async function opWatchFutureProbe(): Promise<void> {
  if (maxSeenRevision < 3) return;
  const ep = pickEndpoint();
  const offset = sdk.drawInt(5, 80);
  const startRev = maxSeenRevision + offset;
  let lastProgRev = 0;

  await streamWatch(
    ep,
    {
      key: b64("kv/"),
      range_end: prefixEnd("kv/"),
      start_revision: String(startRev),
      progress_notify: true,
    },
    350,
    (res) => {
      if (res.created || res.canceled) return;
      const events = res.events ?? [];
      for (const ev of events) {
        const modRev = parseIntSafe(ev.kv?.mod_revision);
        if (modRev > 0) {
          sdk.always("etcd_watch_future_no_old_events", modRev >= startRev, {
            endpoint: ep,
            startRev,
            modRev,
            key: unb64(ev.kv?.key),
          });
        }
      }
      if (events.length === 0) {
        const hRev = parseIntSafe(res.header?.revision);
        if (hRev > 0) {
          // Per #20221: a watch on a future revision should not emit progress notifications
          // that regress or contradict prior progress notifications
          if (lastProgRev > 0) {
            sdk.always("etcd_watch_future_progress_monotonic", hRev >= lastProgRev, {
              endpoint: ep,
              startRev,
              prev: lastProgRev,
              got: hRev,
            });
          }
          if (hRev > lastProgRev) lastProgRev = hRev;
        }
      }
    }
  );
  sdk.reachable("etcd_watch_future_probed");
}

// Generic Watch API probe: opening a watch at a known committed revision R (including delete/compaction
// boundaries) must either cancel as compacted OR deliver the event at R before advancing past R (#18089/#19179).
async function opWatchBoundaryProbe(): Promise<void> {
  if (recentMutations.length === 0) return;
  const candidate = sdk.randomChoice(recentMutations);
  if (candidate.rev < lastCompactedRev) return;

  const ep = pickEndpoint();
  let sawTarget = false;
  let canceled = false;

  await streamWatch(
    ep,
    {
      key: b64(candidate.key),
      start_revision: String(candidate.rev),
      progress_notify: true,
    },
    350,
    (res) => {
      if (res.canceled) {
        canceled = true;
        return;
      }
      if (res.created) return;
      const events = res.events ?? [];
      for (const ev of events) {
        const modRev = parseIntSafe(ev.kv?.mod_revision);
        if (modRev === candidate.rev) {
          sawTarget = true;
          sdk.reachable("etcd_watch_boundary_hit");
        } else if (modRev > candidate.rev && !sawTarget && !canceled) {
          sdk.always("etcd_watch_no_dropped_event", false, {
            endpoint: ep,
            key: candidate.key,
            expectedRev: candidate.rev,
            expectedKind: candidate.kind,
            advancedToModRev: modRev,
            lastCompactedRev,
          });
        }
      }
      if (events.length === 0 && !sawTarget && !canceled) {
        const hRev = parseIntSafe(res.header?.revision);
        if (hRev > candidate.rev) {
          sdk.always("etcd_watch_no_dropped_event", false, {
            endpoint: ep,
            key: candidate.key,
            expectedRev: candidate.rev,
            expectedKind: candidate.kind,
            progressRev: hRev,
            lastCompactedRev,
          });
        }
      }
    }
  );
}

async function opBankTransfer(): Promise<void> {
  const fromIdx = sdk.randomInt(NUM_ACCOUNTS);
  let toIdx = sdk.randomInt(NUM_ACCOUNTS - 1);
  if (toIdx >= fromIdx) toIdx += 1;
  const fromKey = `acct/${fromIdx}`;
  const toKey = `acct/${toIdx}`;

  const ep = pickEndpoint();
  const readRes = await etcdPost<EtcdRangeResp>(ep, "/v3/kv/range", {
    key: b64("acct/"),
    range_end: prefixEnd("acct/"),
  });
  if (!readRes.ok) return;
  observeHeader(readRes.data.header, readRes.minRevAtStart, ep);

  const map = new Map<string, { val: number; modRev: string }>();
  for (const kv of readRes.data.kvs ?? []) {
    map.set(unb64(kv.key), {
      val: Number(unb64(kv.value)),
      modRev: kv.mod_revision ?? "0",
    });
  }
  const fromAcct = map.get(fromKey);
  const toAcct = map.get(toKey);
  if (!fromAcct || !toAcct || fromAcct.val <= 0) return;

  const amount = Math.min(fromAcct.val, sdk.drawInt(1, 25));
  sdk.op("bank_transfer", { fromKey, toKey, amount });

  const ep2 = pickEndpoint();
  const txnRes = await etcdPost<EtcdTxnResp>(ep2, "/v3/kv/txn", {
    compare: [
      { result: "EQUAL", target: "MOD", key: b64(fromKey), mod_revision: fromAcct.modRev },
      { result: "EQUAL", target: "MOD", key: b64(toKey), mod_revision: toAcct.modRev },
    ],
    success: [
      { request_put: { key: b64(fromKey), value: b64(String(fromAcct.val - amount)) } },
      { request_put: { key: b64(toKey), value: b64(String(toAcct.val + amount)) } },
    ],
    failure: [],
  });
  if (!txnRes.ok) {
    sdk.sometimes("etcd_txn_transient_err", txnRes.transient);
    return;
  }
  observeHeader(txnRes.data.header, txnRes.minRevAtStart, ep2);
  if (txnRes.data.succeeded) {
    sdk.sometimes("etcd_bank_transfer_committed", true);
  } else {
    sdk.sometimes("etcd_bank_transfer_cas_conflict", true);
  }
}

async function opCasLockRace(): Promise<void> {
  const epoch = nextLockEpoch++;
  const lockKey = `${LOCK_KEY}/${epoch}`;
  sdk.op("cas_lock_race", { epoch });

  const contenders = [0, 1, 2].map(async (idx) => {
    const owner = `worker-${idx}-e${epoch}`;
    const ep = endpoints[idx % endpoints.length];
    const res = await etcdPost<EtcdTxnResp>(ep, "/v3/kv/txn", {
      compare: [{ result: "EQUAL", target: "CREATE", key: b64(lockKey), create_revision: "0" }],
      success: [{ request_put: { key: b64(lockKey), value: b64(owner) } }],
      failure: [{ request_range: { key: b64(lockKey) } }],
    });
    return { idx, owner, ep, res };
  });

  const results = await Promise.all(contenders);
  const winners: string[] = [];
  for (const r of results) {
    if (r.res.ok) {
      observeHeader(r.res.data.header, r.res.minRevAtStart, r.ep);
      if (r.res.data.succeeded) winners.push(r.owner);
    }
  }

  sdk.always("etcd_cas_lock_exclusivity", winners.length <= 1, { epoch, winners });
  if (winners.length === 1) {
    const ep = pickEndpoint();
    const check = await etcdPost<EtcdRangeResp>(ep, "/v3/kv/range", { key: b64(lockKey) });
    if (check.ok) {
      observeHeader(check.data.header, check.minRevAtStart, ep);
      const stored = unb64(check.data.kvs?.[0]?.value);
      sdk.always("etcd_cas_lock_winner_persisted", stored === winners[0], {
        epoch,
        winner: winners[0],
        stored,
      });
    }
  }
}

async function opLeaseCycle(): Promise<void> {
  const ttlSec = sdk.drawInt(3, 6);
  const ep = pickEndpoint();
  const grant = await etcdPost<EtcdLeaseGrantResp>(ep, "/v3/lease/grant", {
    TTL: String(ttlSec),
  });
  if (!grant.ok || !grant.data.ID) return;
  observeHeader(grant.data.header, grant.minRevAtStart, ep);

  const leaseId = grant.data.ID;
  const key = `lease/${leaseId}`;
  const put = await etcdPost<EtcdPutResp>(pickEndpoint(), "/v3/kv/put", {
    key: b64(key),
    value: b64(`leased-${leaseId}`),
    lease: leaseId,
  });
  if (!put.ok) return;
  observeHeader(put.data.header, put.minRevAtStart);
  activeLeases.set(key, { leaseId, key, grantedAtMs: Date.now(), ttlMs: ttlSec * 1000 });

  if (sdk.drawBool(0.5)) {
    const rev = await etcdPost<{ header?: EtcdHeader }>(pickEndpoint(), "/v3/lease/revoke", {
      ID: leaseId,
    });
    if (rev.ok) {
      observeHeader(rev.data.header, rev.minRevAtStart);
      activeLeases.delete(key);
      const check = await etcdPost<EtcdRangeResp>(pickEndpoint(), "/v3/kv/range", {
        key: b64(key),
      });
      if (check.ok) {
        observeHeader(check.data.header, check.minRevAtStart);
        const present = (check.data.kvs?.length ?? 0) > 0;
        sdk.always("etcd_lease_revoke_deletes_key", !present, { key, leaseId });
      }
    }
  }
}

async function opVerifyAll(): Promise<void> {
  for (const ep of endpoints) {
    const status = await etcdPost<EtcdStatusResp>(ep, "/v3/maintenance/status", {}, 1000);
    if (status.ok && status.data.leader && status.data.leader !== "0") {
      observeHeader(status.data.header, undefined, ep);
      if (lastLeader && status.data.leader !== lastLeader) {
        leaderSwitches += 1;
        sdk.sometimes("etcd_leader_changed", true);
        sdk.explore("etcd_leader_switches", String(Math.min(leaderSwitches, 8)));
      }
      lastLeader = status.data.leader;
    }

    const res = await etcdPost<EtcdRangeResp>(ep, "/v3/kv/range", {
      key: b64("acct/"),
      range_end: prefixEnd("acct/"),
    });
    if (!res.ok) continue;
    observeHeader(res.data.header, res.minRevAtStart, ep);

    const kvs = res.data.kvs ?? [];
    let sum = 0;
    let minBal = Number.POSITIVE_INFINITY;
    const balances: Record<string, number> = {};
    for (const kv of kvs) {
      const k = unb64(kv.key);
      const v = Number(unb64(kv.value));
      balances[k] = v;
      sum += v;
      if (v < minBal) minBal = v;
    }
    sdk.always("etcd_all_accounts_present", kvs.length === NUM_ACCOUNTS, {
      endpoint: ep,
      count: kvs.length,
      expected: NUM_ACCOUNTS,
    });
    sdk.always("etcd_txn_balance_conserved", sum === TOTAL_BALANCE, {
      endpoint: ep,
      sum,
      expected: TOTAL_BALANCE,
      balances,
    });
    sdk.always("etcd_no_negative_balance", minBal >= 0, {
      endpoint: ep,
      minBal,
      balances,
    });
    break;
  }

  for (const [key] of [...activeLeases.entries()]) {
    const check = await etcdPost<EtcdRangeResp>(pickEndpoint(), "/v3/kv/range", {
      key: b64(key),
    });
    if (check.ok) {
      observeHeader(check.data.header, check.minRevAtStart);
      if ((check.data.kvs?.length ?? 0) === 0) {
        activeLeases.delete(key);
        sdk.sometimes("etcd_lease_expired", true);
      }
    }
  }
}

const WORKLOAD_FEATURES = [
  "kv_put",
  "kv_read",
  "kv_delete",
  "bank_transfer",
  "cas_lock_race",
  "lease_cycle",
  "compact",
  "defrag",
  "hash_check",
  "watch_probes",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(enabled: Record<WorkloadFeature, boolean>): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.kv_put) weighted.push([22, opKvPut]);
    if (enabled.kv_read) weighted.push([18, opKvReadCheck]);
    if (enabled.kv_delete) weighted.push([12, opKvDeleteCycle]);
    if (enabled.bank_transfer) weighted.push([16, opBankTransfer]);
    if (enabled.cas_lock_race) weighted.push([10, opCasLockRace]);
    if (enabled.lease_cycle) weighted.push([8, opLeaseCycle]);
    if (enabled.compact) weighted.push([10, opCompact]);
    if (enabled.defrag) weighted.push([6, opDefrag]);
    if (enabled.hash_check) {
      weighted.push([10, opCrossMemberHashCheck]);
      weighted.push([6, opCompactedTxnRead]);
    }
    if (enabled.watch_probes) {
      weighted.push([10, opWatchFutureProbe]);
      weighted.push([10, opWatchBoundaryProbe]);
    }
    weighted.push([12, opVerifyAll]);

    const action = sdk.drawWeighted(weighted);
    await action();
    await sleep(sdk.randomInt(15) + 5);
  }
}

async function main(): Promise<void> {
  await waitForClusterReady();
  await seedAccounts();
  await opVerifyAll();
  sdk.reachable("etcd_setup_done");
  sdk.setupComplete();

  // Start background streaming watchers on all 3 members
  for (let i = 0; i < endpoints.length; i++) {
    void backgroundWatcher(endpoints[i], i);
  }

  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
  const features =
    prepared.engine === "swarm"
      ? sdk.swarmFeatures(WORKLOAD_FEATURES, {
          minActive: 4,
          allOnProbability: 0.25,
          probabilities: {
            kv_put: 0.9,
            kv_read: 0.85,
            kv_delete: 0.75,
            compact: 0.75,
            defrag: 0.65,
            hash_check: 0.8,
            watch_probes: 0.8,
          },
        })
      : (Object.fromEntries(WORKLOAD_FEATURES.map((f) => [f, true])) as Record<
          WorkloadFeature,
          boolean
        >);
  await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(features)));
}

main().catch((err) => {
  console.error("etcd v3.5.0 driver fatal:", err);
  process.exit(1);
});
