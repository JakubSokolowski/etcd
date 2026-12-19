import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as sdk from "@jakubsokolowski/savescum";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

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
const BURST_KEYS = [
  "burst/k0",
  "burst/k1",
  "burst/k2",
  "burst/k3",
  "burst/k4",
  "burst/k5",
  "burst/k6",
  "burst/k7",
];
const STARVE_KEY = "starve/seq";
const LOCK_KEY = "lock/singleton";
const WORKER_COUNT = 6;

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

interface GrpcHashKvResp {
  header?: EtcdHeader;
  hash?: number;
  compact_revision?: string;
}

interface GrpcKv {
  key?: Buffer;
  create_revision?: string;
  mod_revision?: string;
  version?: string;
  value?: Buffer;
  lease?: string;
}

interface GrpcWatchEvent {
  type?: string | number;
  kv?: GrpcKv;
}

interface GrpcWatchResp {
  header?: EtcdHeader;
  watch_id?: string;
  created?: boolean;
  canceled?: boolean;
  compact_revision?: string;
  cancel_reason?: string;
  fragment?: boolean;
  events?: GrpcWatchEvent[];
}

interface GrpcWatchClient {
  Watch(): grpc.ClientDuplexStream<Record<string, unknown>, GrpcWatchResp>;
}

interface GrpcMaintenanceClient {
  HashKV(
    req: { revision: string },
    options: grpc.CallOptions,
    cb: (err: grpc.ServiceError | null, resp?: GrpcHashKvResp) => void
  ): void;
}

const packageDef = protoLoader.loadSync(path.join(__dirname, "etcd.proto"), {
  includeDirs: [__dirname],
  keepCase: true,
  longs: String,
  enums: String,
  defaults: false,
  oneofs: true,
});
const grpcObj = grpc.loadPackageDefinition(packageDef) as unknown as {
  etcdserverpb: {
    Watch: new (addr: string, creds: grpc.ChannelCredentials, opts?: Record<string, unknown>) => GrpcWatchClient;
    Maintenance: new (
      addr: string,
      creds: grpc.ChannelCredentials,
      opts?: Record<string, unknown>
    ) => GrpcMaintenanceClient;
  };
};

function b64(s: string): string {
  return Buffer.from(s, "utf8").toString("base64");
}

function unb64(s?: string): string {
  if (!s) return "";
  return Buffer.from(s, "base64").toString("utf8");
}

function prefixEndBuf(prefix: string): Buffer {
  const buf = Buffer.from(prefix, "utf8");
  for (let i = buf.length - 1; i >= 0; i--) {
    if (buf[i] < 0xff) {
      buf[i] += 1;
      return buf.subarray(0, i + 1);
    }
  }
  return Buffer.from([0]);
}

function prefixEnd(prefix: string): string {
  return prefixEndBuf(prefix).toString("base64");
}

function grpcTarget(endpoint: string): string {
  return endpoint.replace(/^https?:\/\//, "");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseIntSafe(s?: string | number): number {
  if (s === undefined || s === null || s === "") return 0;
  const n = Number(s);
  return Number.isFinite(n) ? n : 0;
}

function bufToStr(b?: Buffer | Uint8Array | string): string {
  if (!b) return "";
  if (typeof b === "string") return b;
  return Buffer.from(b).toString("utf8");
}

const endpoints: string[] = [...FALLBACK_NODES];
const grpcOpts = {
  "grpc.keepalive_time_ms": 5000,
  "grpc.keepalive_timeout_ms": 2000,
  "grpc.enable_retries": 0,
};
const watchClients = new Map<string, GrpcWatchClient>();
const maintClients = new Map<string, GrpcMaintenanceClient>();
for (const ep of endpoints) {
  const target = grpcTarget(ep);
  watchClients.set(ep, new grpcObj.etcdserverpb.Watch(target, grpc.credentials.createInsecure(), grpcOpts));
  maintClients.set(
    ep,
    new grpcObj.etcdserverpb.Maintenance(target, grpc.credentials.createInsecure(), grpcOpts)
  );
}

let maxSeenRevision = 0;
let maxSeenTerm = 0;
let lastCompactedRev = 0;
let lastLeader = "";
let leaderSwitches = 0;
let nextSeq = 1;
let nextLockEpoch = 1;
let nextStarveSeq = 1;

// CAS-backed exact model for KV keys written exclusively via opKvPut (serialized per key by inFlightKv).
// Because every write is a CAS Txn comparing CREATE==0 or MOD==confirmedModRev, at most one
// uncertain/timed-out CAS in pendingSeqs can ever commit, and once mod_revision moves past
// confirmedModRev, all older in-flight CASes are permanently invalidated (zero false positives).
interface KvModelEntry {
  confirmedSeq: number;
  confirmedModRev: number;
  pendingSeqs: Set<number>;
  epoch: number;
}
const kvModel = new Map<string, KvModelEntry>();
const inFlightKv = new Set<string>();
const inFlightDel = new Set<string>();
let inFlightStarve = false;

// Strictly ascending list of confirmed PUT revisions on STARVE_KEY for starved-watcher reliability checks.
const starveCommittedRevs: number[] = [];
let maxStarveCommittedRev = 0;
function recordStarveRev(rev: number): void {
  if (rev > maxStarveCommittedRev) {
    maxStarveCommittedRev = rev;
    starveCommittedRevs.push(rev);
    if (starveCommittedRevs.length > 400) {
      starveCommittedRevs.shift();
    }
  }
}

// Track committed mutations (both PUT and DELETE) for compaction & watch-boundary verification
interface CommittedMutation {
  key: string;
  rev: number;
  kind: "PUT" | "DELETE";
}
const recentMutations: CommittedMutation[] = [];
function recordMutation(m: CommittedMutation): void {
  recentMutations.push(m);
  if (recentMutations.length > 250) {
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
  pathStr: string,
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
    const res = await fetch(`${endpoint}${pathStr}`, {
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

function grpcHashKv(
  endpoint: string,
  rev: number,
  timeoutMs = 1500
): Promise<{ ok: true; data: GrpcHashKvResp } | { ok: false; error: string }> {
  const client = maintClients.get(endpoint);
  if (!client) return Promise.resolve({ ok: false, error: "no maint client" });
  return new Promise((resolve) => {
    client.HashKV(
      { revision: String(rev) },
      { deadline: new Date(Date.now() + timeoutMs) },
      (err, resp) => {
        if (err || !resp) {
          resolve({ ok: false, error: err?.message ?? "empty HashKV response" });
          return;
        }
        resolve({ ok: true, data: resp });
      }
    );
  });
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
    let state = kvModel.get(key);
    if (!state) {
      state = { confirmedSeq: 0, confirmedModRev: 0, pendingSeqs: new Set(), epoch: 0 };
      kvModel.set(key, state);
    }
    state.epoch += 1;

    const seq = nextSeq++;
    const value = `v${seq}`;
    const compare =
      state.confirmedModRev === 0
        ? [{ result: "EQUAL", target: "CREATE", key: b64(key), create_revision: "0" }]
        : [
            {
              result: "EQUAL",
              target: "MOD",
              key: b64(key),
              mod_revision: String(state.confirmedModRev),
            },
          ];

    sdk.op("kv_put", { key, seq, expectedModRev: state.confirmedModRev });
    const ep = pickEndpoint();
    const r = await etcdPost<EtcdTxnResp>(ep, "/v3/kv/txn", {
      compare,
      success: [{ request_put: { key: b64(key), value: b64(value) } }],
      failure: [{ request_range: { key: b64(key) } }],
    });
    if (!r.ok) {
      // Outcome uncertain: this CAS may still commit if mod_revision has not moved yet.
      state.pendingSeqs.add(seq);
      state.epoch += 1;
      sdk.sometimes("etcd_kv_put_transient_err", r.transient);
      return;
    }
    observeHeader(r.data.header, r.minRevAtStart, ep);
    const rev = parseIntSafe(r.data.header?.revision);

    if (r.data.succeeded) {
      sdk.always("etcd_cas_put_advances_mod_rev", rev > state.confirmedModRev, {
        key,
        endpoint: ep,
        prevModRev: state.confirmedModRev,
        newRev: rev,
      });
      state.confirmedSeq = seq;
      state.confirmedModRev = rev;
      state.pendingSeqs.clear();
      state.epoch += 1;
      if (rev > 0) recordMutation({ key, rev, kind: "PUT" });
      sdk.sometimes("etcd_kv_put_ok", true);
    } else {
      // Compare failed: only valid if one of our uncertain pendingSeqs won the compare!
      const kv = r.data.responses?.[0]?.response_range?.kvs?.[0];
      const actualVal = unb64(kv?.value);
      const actualSeq = actualVal.startsWith("v") ? Number(actualVal.slice(1)) : -1;
      const actualModRev = parseIntSafe(kv?.mod_revision);
      const validFailure =
        kv !== undefined &&
        Number.isInteger(actualSeq) &&
        state.pendingSeqs.has(actualSeq) &&
        actualModRev > state.confirmedModRev;
      sdk.always("etcd_no_lost_writes", validFailure, {
        phase: "cas_put_failure",
        key,
        endpoint: ep,
        confirmedSeq: state.confirmedSeq,
        confirmedModRev: state.confirmedModRev,
        pendingSeqs: [...state.pendingSeqs],
        actual: kv ? actualVal : null,
        actualModRev,
        respRev: r.data.header?.revision,
      });
      if (validFailure) {
        state.confirmedSeq = actualSeq;
        state.confirmedModRev = actualModRev;
        state.pendingSeqs.clear();
        state.epoch += 1;
        recordMutation({ key, rev: actualModRev, kind: "PUT" });
        sdk.sometimes("etcd_kv_put_cas_resolved", true);
      }
    }
  } finally {
    inFlightKv.delete(key);
  }
}

async function opKvReadCheck(): Promise<void> {
  if (kvModel.size === 0) return;
  const key = sdk.randomChoice([...kvModel.keys()]);
  if (inFlightKv.has(key)) return;
  const state = kvModel.get(key);
  if (!state || (state.confirmedSeq === 0 && state.pendingSeqs.size === 0)) return;

  const snapEpoch = state.epoch;
  const snapSeq = state.confirmedSeq;
  const snapModRev = state.confirmedModRev;
  const snapPending = new Set(state.pendingSeqs);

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
  const current = kvModel.get(key);
  if (!current || current.epoch !== snapEpoch) return;

  const kv = r.data.kvs?.[0];
  const actualVal = unb64(kv?.value);
  const actualSeq = actualVal.startsWith("v") ? Number(actualVal.slice(1)) : -1;
  const actualModRev = parseIntSafe(kv?.mod_revision);

  const matchesConfirmed =
    snapSeq === 0
      ? kv === undefined
      : kv !== undefined && actualSeq === snapSeq && actualModRev === snapModRev;
  const matchesPending =
    kv !== undefined &&
    Number.isInteger(actualSeq) &&
    snapPending.has(actualSeq) &&
    actualModRev > snapModRev;

  sdk.always("etcd_no_lost_writes", matchesConfirmed || matchesPending, {
    phase: "read_check",
    key,
    endpoint: ep,
    confirmedSeq: snapSeq,
    confirmedModRev: snapModRev,
    pendingSeqs: [...snapPending],
    actual: kv ? actualVal : null,
    actualModRev,
    respRev: r.data.header?.revision,
  });
  if (snapSeq > 0) {
    sdk.always("etcd_mod_revision_preserved", actualModRev >= snapModRev, {
      key,
      endpoint: ep,
      actualModRev,
      expectedMinRev: snapModRev,
    });
  }
  if (matchesPending) {
    current.confirmedSeq = actualSeq;
    current.confirmedModRev = actualModRev;
    current.pendingSeqs.clear();
    current.epoch += 1;
    recordMutation({ key, rev: actualModRev, kind: "PUT" });
  }
  sdk.sometimes("etcd_kv_read_ok", true);
}

async function opWriteBurst(): Promise<void> {
  // Fire 8 concurrent writes across members to accelerate Raft snapshots (--snapshot-count=40),
  // compaction churn, and watch event bursts.
  const tag = nextSeq++;
  const writes = BURST_KEYS.map(async (key, idx) => {
    const ep = endpoints[(tag + idx) % endpoints.length];
    const r = await etcdPost<EtcdPutResp>(
      ep,
      "/v3/kv/put",
      { key: b64(key), value: b64(`b${tag}-${idx}`) },
      1200
    );
    if (r.ok) {
      observeHeader(r.data.header, r.minRevAtStart, ep);
      return true;
    }
    return false;
  });

  // Also append one serialized write to STARVE_KEY so the backpressured gRPC watcher can verify
  // that zero committed events are silently dropped under burst + backpressure (#17529).
  let starvePromise: Promise<void> = Promise.resolve();
  if (!inFlightStarve) {
    inFlightStarve = true;
    starvePromise = (async () => {
      try {
        const sSeq = nextStarveSeq++;
        const ep = pickEndpoint();
        const r = await etcdPost<EtcdPutResp>(
          ep,
          "/v3/kv/put",
          { key: b64(STARVE_KEY), value: b64(`s${sSeq}`) },
          1200
        );
        if (r.ok) {
          observeHeader(r.data.header, r.minRevAtStart, ep);
          const rev = parseIntSafe(r.data.header?.revision);
          if (rev > 0) {
            recordStarveRev(rev);
          }
        }
      } finally {
        inFlightStarve = false;
      }
    })();
  }

  const [results] = await Promise.all([Promise.all(writes), starvePromise]);
  if (results.some(Boolean)) {
    sdk.reachable("etcd_write_burst_ok");
  }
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
  const deletes = recentMutations.filter((m) => m.kind === "DELETE" && m.rev > lastCompactedRev);
  let targetRev = maxSeenRevision - sdk.drawInt(2, 10);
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

  // Use native gRPC Maintenance/HashKV directly (avoids v3.5.0 grpc-gateway /v3/maintenance/hash collision).
  const results = await Promise.all(
    endpoints.map(async (ep) => {
      const r = await grpcHashKv(ep, rev, 1500);
      return { ep, r };
    })
  );

  const hashes = new Map<string, number>();
  for (const { ep, r } of results) {
    if (r.ok && typeof r.data.hash === "number" && r.data.hash !== 0) {
      const compactRev = parseIntSafe(r.data.compact_revision);
      const headerRev = parseIntSafe(r.data.header?.revision);
      if (compactRev <= rev && headerRev >= rev) {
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

interface GrpcWatchOpts {
  endpoint: string;
  key: string;
  prefix?: boolean;
  startRevision: number;
  progressNotify?: boolean;
  durationMs: number;
  progressRequestIntervalMs?: number;
  immediateProgressRequest?: boolean;
  pauseProbability?: number;
  onResponse: (res: GrpcWatchResp, cancelStream: () => void) => void;
}

async function runGrpcWatch(opts: GrpcWatchOpts): Promise<void> {
  const client = watchClients.get(opts.endpoint);
  if (!client) return;

  return new Promise((resolve) => {
    const stream = client.Watch();
    let closed = false;
    let paused = false;
    let progressTimer: ReturnType<typeof setInterval> | null = null;
    let durationTimer: ReturnType<typeof setTimeout> | null = null;

    const cleanup = () => {
      if (closed) return;
      closed = true;
      if (progressTimer) clearInterval(progressTimer);
      if (durationTimer) clearTimeout(durationTimer);
      try {
        stream.cancel();
      } catch {
        // ignore cancel error on already-closed stream
      }
      resolve();
    };

    if (opts.durationMs > 0) {
      durationTimer = setTimeout(cleanup, opts.durationMs);
    }

    stream.on("data", (res: GrpcWatchResp) => {
      if (closed) return;
      opts.onResponse(res, cleanup);

      if (!closed && !paused && opts.pauseProbability && sdk.drawBool(opts.pauseProbability)) {
        paused = true;
        stream.pause();
        const pauseMs = sdk.drawInt(100, 220);
        setTimeout(() => {
          paused = false;
          if (!closed) {
            stream.resume();
            sdk.reachable("etcd_watch_starved_resumed");
          }
        }, pauseMs);
      }
    });

    stream.on("error", () => cleanup());
    stream.on("end", () => cleanup());

    const createReq: Record<string, unknown> = {
      key: Buffer.from(opts.key, "utf8"),
      start_revision: String(opts.startRevision),
      progress_notify: opts.progressNotify ?? true,
    };
    if (opts.prefix) {
      createReq.range_end = prefixEndBuf(opts.key);
    }

    try {
      stream.write({ create_request: createReq });
      if (opts.immediateProgressRequest) {
        stream.write({ progress_request: {} });
        sdk.reachable("etcd_grpc_watch_progress_sent");
      }
      if (opts.progressRequestIntervalMs && opts.progressRequestIntervalMs > 0) {
        progressTimer = setInterval(() => {
          if (closed) return;
          try {
            stream.write({ progress_request: {} });
            sdk.reachable("etcd_grpc_watch_progress_sent");
          } catch {
            cleanup();
          }
        }, opts.progressRequestIntervalMs);
      }
    } catch {
      cleanup();
    }
  });
}

// Active bidirectional gRPC watcher per member: tests Ordered (#15271), Bookmarkable + explicit
// WatchProgressRequest (#15220), Unique (#17247), and Atomic across historical catch-up & live traffic.
async function grpcBackgroundWatcher(
  endpoint: string,
  idx: number,
  sendProgressRequests: boolean
): Promise<void> {
  let startRev = 1;
  while (true) {
    let lastEventRev = 0;
    let lastProgressRev = 0;
    let prevBatchLastModRev = 0;
    const seenKeys = new Set<string>();
    // Periodically reopen from a recent historical revision to exercise unsynced -> synced transition
    const historicalFloor = Math.max(1, lastCompactedRev + 1, maxSeenRevision - 35);
    const watchStart = sdk.drawBool(0.4) ? historicalFloor : Math.max(startRev, lastCompactedRev + 1);

    await runGrpcWatch({
      endpoint,
      key: idx === 2 ? "acct/" : "kv/",
      prefix: true,
      startRevision: watchStart,
      progressNotify: true,
      durationMs: 2500,
      immediateProgressRequest: sendProgressRequests,
      progressRequestIntervalMs: sendProgressRequests ? 80 : 0,
      onResponse: (res, cancelStream) => {
        if (res.canceled) {
          const compactRev = parseIntSafe(res.compact_revision);
          if (compactRev > 0) {
            startRev = compactRev + 1;
          }
          cancelStream();
          return;
        }
        if (res.created) {
          sdk.reachable("etcd_grpc_watch_created");
          return;
        }
        const headerRev = parseIntSafe(res.header?.revision);
        const events = res.events ?? [];
        if (events.length === 0) {
          if (headerRev > 0) {
            sdk.reachable("etcd_grpc_watch_progress_received");
            if (lastProgressRev > 0) {
              sdk.always("etcd_grpc_watch_progress_monotonic", headerRev >= lastProgressRev, {
                endpoint,
                watcher: idx,
                prev: lastProgressRev,
                got: headerRev,
              });
            }
            if (lastEventRev > 0) {
              sdk.always("etcd_grpc_watch_progress_gte_event", headerRev >= lastEventRev, {
                endpoint,
                watcher: idx,
                lastEventRev,
                got: headerRev,
              });
            }
            if (headerRev > lastProgressRev) lastProgressRev = headerRev;
            if (headerRev + 1 > startRev) startRev = headerRev + 1;
          }
          return;
        }

        sdk.reachable("etcd_grpc_watch_event_received");
        const firstModRev = parseIntSafe(events[0]?.kv?.mod_revision);
        if (!res.fragment && prevBatchLastModRev > 0 && firstModRev > 0) {
          sdk.always("etcd_grpc_watch_atomic_revision", firstModRev !== prevBatchLastModRev, {
            endpoint,
            watcher: idx,
            splitRevision: firstModRev,
          });
        }

        let maxBatchModRev = 0;
        for (const ev of events) {
          const modRev = parseIntSafe(ev.kv?.mod_revision);
          const key = bufToStr(ev.kv?.key);
          const kind = ev.type === "DELETE" || ev.type === 1 ? "DELETE" : "PUT";
          if (modRev <= 0) continue;

          // 1. Ordered: events must never travel backwards in revision (#15271)
          sdk.always("etcd_grpc_watch_revision_monotonic", modRev >= lastEventRev, {
            endpoint,
            watcher: idx,
            key,
            modRev,
            lastEventRev,
          });

          // 2. Bookmarkable: progress notify at P must never be followed by event at modRev <= P (#15220)
          if (lastProgressRev > 0) {
            sdk.always("etcd_grpc_watch_progress_synced", modRev > lastProgressRev, {
              endpoint,
              watcher: idx,
              key,
              modRev,
              lastProgressRev,
            });
          }

          // 3. Unique: no duplicate (key, modRev, kind) on the same watch stream (#17247)
          const tupleKey = `${key}@${modRev}:${kind}`;
          const isDup = seenKeys.has(tupleKey);
          sdk.always("etcd_grpc_watch_no_duplicate_event", !isDup, {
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
        if (maxBatchModRev > 0) {
          prevBatchLastModRev = maxBatchModRev;
          if (maxBatchModRev > lastEventRev) lastEventRev = maxBatchModRev;
          if (maxBatchModRev + 1 > startRev) startRev = maxBatchModRev + 1;
        }
      },
    });

    await sleep(100);
  }
}

// Slow / backpressured gRPC watcher on STARVE_KEY: pauses/resumes stream reading while write bursts
// push revisions forward, verifying etcd's Reliable watch guarantee (#17529).
async function grpcSlowStarvedWatcher(): Promise<void> {
  while (true) {
    const ep = pickEndpoint();
    const watchStart = Math.max(1, lastCompactedRev + 1);
    let firstSeenRev = 0;
    let canceled = false;
    const seenRevs = new Set<number>();

    await runGrpcWatch({
      endpoint: ep,
      key: STARVE_KEY,
      prefix: false,
      startRevision: watchStart,
      progressNotify: true,
      durationMs: 3000,
      progressRequestIntervalMs: 0,
      pauseProbability: 0.4,
      onResponse: (res, cancelStream) => {
        if (res.canceled) {
          canceled = true;
          cancelStream();
          return;
        }
        if (res.created) return;

        const events = res.events ?? [];
        for (const ev of events) {
          const modRev = parseIntSafe(ev.kv?.mod_revision);
          if (modRev <= 0) continue;
          seenRevs.add(modRev);
          if (firstSeenRev === 0) {
            firstSeenRev = modRev;
          } else if (!canceled) {
            // Every confirmed PUT to STARVE_KEY strictly between firstSeenRev and modRev must have arrived!
            for (const committed of starveCommittedRevs) {
              if (committed > firstSeenRev && committed < modRev && !seenRevs.has(committed)) {
                sdk.always("etcd_watch_starved_no_lost_events", false, {
                  endpoint: ep,
                  key: STARVE_KEY,
                  firstSeenRev,
                  missingRev: committed,
                  observedModRev: modRev,
                  lastCompactedRev,
                });
                break;
              }
            }
          }
        }

        if (events.length === 0 && firstSeenRev > 0 && !canceled) {
          const progressRev = parseIntSafe(res.header?.revision);
          if (progressRev > firstSeenRev) {
            for (const committed of starveCommittedRevs) {
              if (committed > firstSeenRev && committed <= progressRev && !seenRevs.has(committed)) {
                sdk.always("etcd_watch_starved_no_lost_events", false, {
                  endpoint: ep,
                  key: STARVE_KEY,
                  firstSeenRev,
                  missingRev: committed,
                  progressRev,
                  lastCompactedRev,
                });
                break;
              }
            }
          }
        }
      },
    });

    await sleep(120);
  }
}

// Multi-member future-revision gRPC Watch probe (#20221, Antithesis):
// Opens gRPC watches on ALL 3 members simultaneously at start_revision = maxSeenRevision + offset
// with progress_notify + explicit progress_request, asserting no old events (< startRev) or
// bookmarkability violations.
async function opWatchFutureProbe(sendProgressRequests: boolean): Promise<void> {
  if (maxSeenRevision < 3) return;
  const offsets = [0, 1, 2, 5, 25];
  const offset = sdk.randomChoice(offsets);
  const startRev = maxSeenRevision + offset;

  await Promise.all(
    endpoints.map(async (ep) => {
      let lastProgRev = 0;
      let lastEventRev = 0;

      await runGrpcWatch({
        endpoint: ep,
        key: "kv/",
        prefix: true,
        startRevision: startRev,
        progressNotify: true,
        durationMs: 350,
        immediateProgressRequest: sendProgressRequests,
        progressRequestIntervalMs: sendProgressRequests ? 120 : 0,
        onResponse: (res, cancelStream) => {
          if (res.canceled) {
            cancelStream();
            return;
          }
          if (res.created) return;

          const events = res.events ?? [];
          for (const ev of events) {
            const modRev = parseIntSafe(ev.kv?.mod_revision);
            if (modRev > 0) {
              sdk.always("etcd_watch_future_no_old_events", modRev >= startRev, {
                endpoint: ep,
                startRev,
                offset,
                modRev,
                key: bufToStr(ev.kv?.key),
              });
              if (lastProgRev > 0) {
                sdk.always("etcd_watch_future_progress_synced", modRev > lastProgRev, {
                  endpoint: ep,
                  startRev,
                  modRev,
                  lastProgRev,
                });
              }
              if (modRev > lastEventRev) lastEventRev = modRev;
            }
          }

          if (events.length === 0) {
            const hRev = parseIntSafe(res.header?.revision);
            if (hRev > 0) {
              if (lastProgRev > 0) {
                sdk.always("etcd_watch_future_progress_monotonic", hRev >= lastProgRev, {
                  endpoint: ep,
                  startRev,
                  prev: lastProgRev,
                  got: hRev,
                });
              }
              if (lastEventRev > 0) {
                sdk.always("etcd_watch_future_progress_gte_event", hRev >= lastEventRev, {
                  endpoint: ep,
                  startRev,
                  lastEventRev,
                  got: hRev,
                });
              }
              if (hRev > lastProgRev) lastProgRev = hRev;
            }
          }
        },
      });
    })
  );
  sdk.reachable("etcd_watch_future_probed");
}

// Generic Watch API probe: opening a gRPC watch at a known committed revision R (including delete/compaction
// boundaries) must either cancel as compacted OR deliver the event at R before advancing past R (#18089/#19179).
async function opWatchBoundaryProbe(): Promise<void> {
  if (recentMutations.length === 0) return;
  const candidate = sdk.randomChoice(recentMutations);
  if (candidate.rev < lastCompactedRev) return;

  const ep = pickEndpoint();
  let sawTarget = false;
  let canceled = false;

  await runGrpcWatch({
    endpoint: ep,
    key: candidate.key,
    prefix: false,
    startRevision: candidate.rev,
    progressNotify: true,
    durationMs: 350,
    immediateProgressRequest: false,
    progressRequestIntervalMs: 0,
    onResponse: (res, cancelStream) => {
      if (res.canceled) {
        canceled = true;
        cancelStream();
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
    },
  });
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
  "write_burst",
  "kv_delete",
  "bank_transfer",
  "cas_lock_race",
  "lease_cycle",
  "compact",
  "defrag",
  "hash_check",
  "watch_probes",
  "watch_progress_req",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(enabled: Record<WorkloadFeature, boolean>): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.kv_put) weighted.push([20, opKvPut]);
    if (enabled.kv_read) weighted.push([16, opKvReadCheck]);
    if (enabled.write_burst) weighted.push([16, opWriteBurst]);
    if (enabled.kv_delete) weighted.push([10, opKvDeleteCycle]);
    if (enabled.bank_transfer) weighted.push([14, opBankTransfer]);
    if (enabled.cas_lock_race) weighted.push([8, opCasLockRace]);
    if (enabled.lease_cycle) weighted.push([8, opLeaseCycle]);
    if (enabled.compact) weighted.push([10, opCompact]);
    if (enabled.defrag) weighted.push([6, opDefrag]);
    if (enabled.hash_check) {
      weighted.push([10, opCrossMemberHashCheck]);
      weighted.push([6, opCompactedTxnRead]);
    }
    if (enabled.watch_probes) {
      weighted.push([10, () => opWatchFutureProbe(enabled.watch_progress_req)]);
      weighted.push([10, opWatchBoundaryProbe]);
    }
    weighted.push([10, opVerifyAll]);

    const action = sdk.drawWeighted(weighted);
    await action();
    await sleep(sdk.randomInt(12) + 3);
  }
}

async function main(): Promise<void> {
  await waitForClusterReady();
  await seedAccounts();
  await opVerifyAll();
  sdk.reachable("etcd_setup_done");
  sdk.setupComplete();

  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
  const features =
    prepared.engine === "swarm"
      ? sdk.swarmFeatures(WORKLOAD_FEATURES, {
          minActive: 5,
          allOnProbability: 0.1,
          probabilities: {
            kv_put: 0.9,
            kv_read: 0.85,
            write_burst: 0.85,
            kv_delete: 0.75,
            compact: 0.8,
            defrag: 0.7,
            hash_check: 0.85,
            watch_probes: 0.85,
            watch_progress_req: 0.12,
          },
        })
      : (Object.fromEntries(WORKLOAD_FEATURES.map((f) => [f, true])) as Record<
          WorkloadFeature,
          boolean
        >);

  // Start bidirectional gRPC watchers on all 3 members + slow/backpressured watcher
  for (let i = 0; i < endpoints.length; i++) {
    void grpcBackgroundWatcher(endpoints[i], i, features.watch_progress_req);
  }
  void grpcSlowStarvedWatcher();

  await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(features)));
}

main().catch((err) => {
  console.error("etcd v3.5.0 driver fatal:", err);
  process.exit(1);
});
