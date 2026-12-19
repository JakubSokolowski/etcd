import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import * as sdk from "@jakubsokolowski/savescum";

const ETCD_SRV_NAME = process.env.ETCD_SRV_NAME ?? "_etcd-client._tcp.etcd.default";
const ETCD_PORT_SRV_NAME = process.env.ETCD_PORT_SRV_NAME ?? "_2379._tcp.etcd.default";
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

let endpoints: string[] = [...FALLBACK_NODES];
let maxSeenRevision = 0;
let maxSeenTerm = 0;
let lastLeader = "";
let leaderSwitches = 0;
let nextSeq = 1;
let nextLockEpoch = 1;

// Model for KV keys written exclusively via opKvPut (serialized per key by inFlightKv).
// minSeq = highest acknowledged sequence (MUST never regress below this).
// maxSeq = highest attempted sequence (may have committed even if HTTP timed out).
const kvModel = new Map<string, { minSeq: number; maxSeq: number; minRev: number }>();
const inFlightKv = new Set<string>();
const activeLeases = new Map<string, { leaseId: string; key: string; grantedAtMs: number; ttlMs: number }>();

function observeHeader(header?: EtcdHeader, minRevAtStart?: number): void {
  if (!header) return;
  const rev = parseIntSafe(header.revision);
  const term = parseIntSafe(header.raft_term);
  if (minRevAtStart !== undefined && rev > 0) {
    sdk.always(
      "etcd_monotonic_revision",
      rev >= minRevAtStart,
      { observed: rev, minRevAtStart }
    );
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
): Promise<{ ok: true; data: T; minRevAtStart: number } | { ok: false; transient: boolean; error: string }> {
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
        /timeout|leader|unavailable|canceled|no leader|too many|corrupt|closing|stopped|quorum/i.test(
          text
        );
      return { ok: false, transient, error: `HTTP ${res.status}: ${text.slice(0, 200)}` };
    }
    const parsed = JSON.parse(text) as T & { error?: string; code?: number };
    if (parsed && typeof parsed.error === "string" && parsed.error.length > 0) {
      const transient =
        /timeout|leader|unavailable|canceled|no leader|too many|closing|stopped|quorum/i.test(
          parsed.error
        );
      return { ok: false, transient, error: parsed.error };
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

async function discoverViaDnsSrv(): Promise<void> {
  const [clientSrvs, portSrvs] = await Promise.all([
    dns.resolveSrv(ETCD_SRV_NAME),
    dns.resolveSrv(ETCD_PORT_SRV_NAME),
  ]);

  const discovered = clientSrvs
    .map((r) => `http://${r.name.replace(/\.$/, "")}:${r.port}`)
    .sort();
  const portDiscovered = portSrvs
    .map((r) => `http://${r.name.replace(/\.$/, "")}:${r.port}`)
    .sort();

  sdk.always("etcd_dns_srv_client_discovered", discovered.length === 3, {
    query: ETCD_SRV_NAME,
    records: discovered,
  });
  sdk.always("etcd_dns_srv_port_discovered", portDiscovered.length === 3, {
    query: ETCD_PORT_SRV_NAME,
    records: portDiscovered,
  });
  sdk.always(
    "etcd_dns_srv_consistent",
    JSON.stringify(discovered) === JSON.stringify(portDiscovered),
    { discovered, portDiscovered }
  );
  if (discovered.length > 0) {
    endpoints = discovered;
    sdk.reachable("etcd_srv_endpoints_active");
  }
}

function verifyRuntimeEnvironment(): void {
  let cgroupMem = "";
  let cgroupCpu = "";
  let cpuOnline = "";
  try {
    cgroupMem = fs.readFileSync("/sys/fs/cgroup/memory.max", "utf8").trim();
  } catch {
    // ignore
  }
  try {
    cgroupCpu = fs.readFileSync("/sys/fs/cgroup/cpu.max", "utf8").trim();
  } catch {
    // ignore
  }
  try {
    cpuOnline = fs.readFileSync("/sys/devices/system/cpu/online", "utf8").trim();
  } catch {
    // ignore
  }
  sdk.always("etcd_cgroup_v2_memory_limit_visible", /^\d+$/.test(cgroupMem) && Number(cgroupMem) > 0, {
    cgroupMem,
  });
  sdk.always("etcd_cgroup_v2_cpu_limit_visible", /^\d+\s+\d+$/.test(cgroupCpu), {
    cgroupCpu,
  });
  sdk.always("etcd_sysfs_cpu_visible", cpuOnline.length > 0, { cpuOnline });
}

async function waitForClusterReady(): Promise<void> {
  for (let attempt = 0; attempt < 200; attempt++) {
    let healthyCount = 0;
    for (const ep of endpoints) {
      const r = await etcdPost<EtcdStatusResp>(ep, "/v3/maintenance/status", {}, 800);
      if (r.ok && r.data.leader && r.data.leader !== "0") {
        healthyCount += 1;
        lastLeader = r.data.leader;
        observeHeader(r.data.header);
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
    const r = await etcdPost<EtcdTxnResp>(pickEndpoint(), "/v3/kv/txn", {
      compare: [],
      success: ops,
      failure: [],
    });
    if (r.ok && r.data.succeeded) {
      observeHeader(r.data.header, r.minRevAtStart);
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
    const r = await etcdPost<EtcdPutResp>(pickEndpoint(), "/v3/kv/put", {
      key: b64(key),
      value: b64(value),
    });
    if (!r.ok) {
      sdk.sometimes("etcd_kv_put_transient_err", r.transient);
      return;
    }
    observeHeader(r.data.header, r.minRevAtStart);
    const rev = parseIntSafe(r.data.header?.revision);
    kvModel.set(key, { minSeq: seq, maxSeq: seq, minRev: Math.max(prev.minRev, rev) });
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
  observeHeader(r.data.header, r.minRevAtStart);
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
  sdk.always(
    "etcd_mod_revision_preserved",
    actualModRev >= expected.minRev,
    { key, endpoint: ep, actualModRev, expectedMinRev: expected.minRev }
  );
  // If an ambiguous write did commit, advance minSeq so future reads can never revert!
  if (inBounds && actualSeq > expected.minSeq) {
    kvModel.set(key, {
      minSeq: actualSeq,
      maxSeq: expected.maxSeq,
      minRev: Math.max(expected.minRev, actualModRev),
    });
  }
  sdk.sometimes("etcd_kv_read_ok", true);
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
  observeHeader(readRes.data.header, readRes.minRevAtStart);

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

  const txnRes = await etcdPost<EtcdTxnResp>(pickEndpoint(), "/v3/kv/txn", {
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
  observeHeader(txnRes.data.header, txnRes.minRevAtStart);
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
    const res = await etcdPost<EtcdTxnResp>(endpoints[idx % endpoints.length], "/v3/kv/txn", {
      compare: [{ result: "EQUAL", target: "CREATE", key: b64(lockKey), create_revision: "0" }],
      success: [{ request_put: { key: b64(lockKey), value: b64(owner) } }],
      failure: [{ request_range: { key: b64(lockKey) } }],
    });
    return { idx, owner, res };
  });

  const results = await Promise.all(contenders);
  const winners: string[] = [];
  let sawLoser = false;
  for (const r of results) {
    if (r.res.ok) {
      observeHeader(r.res.data.header, r.res.minRevAtStart);
      if (r.res.data.succeeded) {
        winners.push(r.owner);
      } else {
        sawLoser = true;
      }
    }
  }

  sdk.always("etcd_cas_lock_exclusivity", winners.length <= 1, {
    epoch,
    winners,
  });
  if (winners.length === 1) {
    sdk.sometimes("etcd_cas_lock_won", true);
    if (sawLoser) {
      sdk.sometimes("etcd_cas_lock_contention", true);
    }
    const check = await etcdPost<EtcdRangeResp>(pickEndpoint(), "/v3/kv/range", {
      key: b64(lockKey),
    });
    if (check.ok) {
      observeHeader(check.data.header, check.minRevAtStart);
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
  const grant = await etcdPost<EtcdLeaseGrantResp>(pickEndpoint(), "/v3/lease/grant", {
    TTL: String(ttlSec),
  });
  if (!grant.ok || !grant.data.ID) return;
  observeHeader(grant.data.header, grant.minRevAtStart);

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
  sdk.sometimes("etcd_lease_key_attached", true);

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
        sdk.sometimes("etcd_lease_revoked", !present);
      }
    }
  }
}

async function opVerifyAll(): Promise<void> {
  // Check account balance conservation across any reachable node.
  for (const ep of endpoints) {
    const status = await etcdPost<EtcdStatusResp>(ep, "/v3/maintenance/status", {}, 1000);
    if (status.ok && status.data.leader && status.data.leader !== "0") {
      observeHeader(status.data.header);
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
    observeHeader(res.data.header, res.minRevAtStart);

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

  // Verify any expired leases eventually clear (observation only for exploration).
  for (const [key, info] of [...activeLeases.entries()]) {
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
  "bank_transfer",
  "cas_lock_race",
  "lease_cycle",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(enabled: Record<WorkloadFeature, boolean>): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.kv_put) weighted.push([24, opKvPut]);
    if (enabled.kv_read) weighted.push([20, opKvReadCheck]);
    if (enabled.bank_transfer) weighted.push([24, opBankTransfer]);
    if (enabled.cas_lock_race) weighted.push([14, opCasLockRace]);
    if (enabled.lease_cycle) weighted.push([10, opLeaseCycle]);
    weighted.push([14, opVerifyAll]);

    const action = sdk.drawWeighted(weighted);
    await action();
    await sleep(sdk.randomInt(15) + 5);
  }
}

async function main(): Promise<void> {
  verifyRuntimeEnvironment();
  await discoverViaDnsSrv();
  await waitForClusterReady();
  await seedAccounts();
  await opVerifyAll();
  sdk.reachable("etcd_setup_done");
  sdk.setupComplete();

  const prepared = await sdk.prepareWorkload();
  if (prepared.engine === "legacy") {
    sdk.explore("workload_engine", "legacy");
    const allOn = Object.fromEntries(
      WORKLOAD_FEATURES.map((f) => [f, true])
    ) as Record<WorkloadFeature, boolean>;
    await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(allOn)));
  } else if (prepared.engine === "swarm") {
    sdk.explore("workload_engine", "swarm");
    const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
      minActive: 2,
      allOnProbability: 0.2,
      probabilities: { kv_put: 0.85, bank_transfer: 0.85 },
    });
    await Promise.all(Array.from({ length: WORKER_COUNT }, () => workerLoop(features)));
  } else {
    await sdk.runWorkload({
      prepared,
      stepCount: 800,
      initialState: () => ({ step: 0 }),
      rules: {
        kv_put: { weight: 3, apply: async (_ctx, s) => { await opKvPut(); s.step += 1; } },
        kv_read: { weight: 2, apply: async (_ctx, s) => { await opKvReadCheck(); s.step += 1; } },
        bank_transfer: { weight: 3, apply: async (_ctx, s) => { await opBankTransfer(); s.step += 1; } },
        cas_lock_race: { weight: 2, apply: async (_ctx, s) => { await opCasLockRace(); s.step += 1; } },
        lease_cycle: { weight: 1, apply: async (_ctx, s) => { await opLeaseCycle(); s.step += 1; } },
      },
      invariants: {
        verify: {
          pauseFaults: true,
          check: async () => {
            await opVerifyAll();
          },
        },
      },
    });
  }
}

main().catch((err) => {
  console.error("etcd driver fatal:", err);
  process.exit(1);
});
