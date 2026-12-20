import * as sdk from "@jakubsokolowski/savescum";
import { type OracleCheckResult, verifyAccountConservation } from "./oracle";
import {
  AllReplicasDurableOracle,
  type PrimaryReplSnapshot,
  type QuorumPrimary,
  type ReplicaReplSnapshot,
  SentinelEpochOracle,
  type SentinelMasterView,
  checkReplicaConvergence,
} from "./repl_oracle";
import {
  RespClient,
  asHashRecord,
  asInt,
  asString,
  asStringArray,
  isOk,
  parseInfoSection,
  parseStreamEntries,
} from "./resp";

interface HostPort {
  host: string;
  port: number;
}

const NODE_SPECS: HostPort[] = (
  process.env.VALKEY_NODES ?? "valkey1:6379,valkey2:6379,valkey3:6379"
)
  .split(",")
  .map((s: string): HostPort => {
    const [host, port] = s.trim().split(":");
    return { host, port: Number(port ?? "6379") };
  });

const SENTINEL_SPECS: HostPort[] = (
  process.env.SENTINEL_NODES ?? "sentinel1:26379,sentinel2:26379,sentinel3:26379"
)
  .split(",")
  .map((s: string): HostPort => {
    const [host, port] = s.trim().split(":");
    return { host, port: Number(port ?? "26379") };
  });

const ACCOUNT_COUNT = 10;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL = ACCOUNT_COUNT * INITIAL_BALANCE;
const WORKER_COUNT = 3;

const HASH_KEYS = ["rh:1", "rh:2", "rh:3"] as const;
const LIST_KEYS = ["rl:1", "rl:2", "rl:3"] as const;
const SET_KEYS = ["rs:1", "rs:2", "rs:3"] as const;
const ZSET_KEYS = ["rz:1", "rz:2", "rz:3"] as const;
const STREAM_KEYS = ["rx:1", "rx:2"] as const;

const TRANSFER_LUA = `
local f = tonumber(redis.call('GET', KEYS[1]) or '0')
local amt = tonumber(ARGV[1])
if f >= amt then
  redis.call('DECRBY', KEYS[1], amt)
  redis.call('INCRBY', KEYS[2], amt)
  return 1
end
return 0
`;

class KeyLocker {
  private readonly chains = new Map<string, Promise<void>>();

  async run<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.chains.get(key) ?? Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>((resolve) => {
      release = resolve;
    });
    this.chains.set(key, prev.then(() => next));
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  }
}

const locker = new KeyLocker();

// Per-worker connection pools keyed by node host
const nodePools: Array<Map<string, RespClient>> = Array.from({ length: WORKER_COUNT + 1 }, () => {
  const m = new Map<string, RespClient>();
  for (const n of NODE_SPECS) m.set(n.host, new RespClient(n.host, n.port));
  return m;
});

const sentinelPools: Array<Map<string, RespClient>> = Array.from(
  { length: WORKER_COUNT + 1 },
  () => {
    const m = new Map<string, RespClient>();
    for (const s of SENTINEL_SPECS) m.set(s.host, new RespClient(s.host, s.port));
    return m;
  }
);

const sentinelOracle = new SentinelEpochOracle();
const durableOracle = new AllReplicasDurableOracle();

let cachedPrimaryHost = NODE_SPECS[0].host;
let lastObservedEpoch = 0;
let nextDurableId = 1;
const streamSeq = new Map<string, number>(STREAM_KEYS.map((k) => [k, 1]));
const setStage = new Map<string, number>(SET_KEYS.map((k) => [k, 0]));
const syncedAccountsSeen = new Set<string>();
const observedPrimaries = new Set<string>([NODE_SPECS[0].host]);

async function reportOracle(res: OracleCheckResult, fallbackAlwaysId?: string): Promise<boolean> {
  if (res.ok) {
    if (fallbackAlwaysId) sdk.always(fallbackAlwaysId, true);
    return true;
  }
  for (const v of res.violations) {
    sdk.always(v.assertionId, false, v.detail);
    console.error(`DEFECT ${v.assertionId} ${v.detail}`);
  }
  await sdk.flush();
  return false;
}

async function querySentinelMaster(
  workerId: number,
  sentinelHost: string
): Promise<SentinelMasterView | null> {
  const c = sentinelPools[workerId].get(sentinelHost);
  if (!c) return null;
  const r = await c.cmd(["SENTINEL", "master", "mymaster"], 600);
  const rec = asHashRecord(r);
  if (!rec || !rec.ip || !rec.port) return null;
  const epoch = Number(rec["config-epoch"] ?? "0");
  const port = Number(rec.port);
  if (!Number.isFinite(epoch) || !Number.isFinite(port)) return null;
  const flags = rec.flags ?? "";
  return {
    sentinel: sentinelHost,
    masterHost: rec.ip,
    masterPort: port,
    configEpoch: epoch,
    failoverInProgress: flags.includes("failover_in_progress"),
  };
}

async function pollSentinels(workerId: number): Promise<QuorumPrimary | null> {
  const views = await Promise.all(
    SENTINEL_SPECS.map((s) => querySentinelMaster(workerId, s.host))
  );
  const { result, quorumPrimary } = sentinelOracle.observe(views, 2);
  await reportOracle(result, "valkey_sentinel_epoch_unique");

  if (quorumPrimary) {
    cachedPrimaryHost = quorumPrimary.host;
    if (!observedPrimaries.has(quorumPrimary.host)) {
      observedPrimaries.add(quorumPrimary.host);
      sdk.reachable("repl_failover_new_primary");
      sdk.explore("repl_primary_host", quorumPrimary.host);
    }
    if (quorumPrimary.configEpoch > lastObservedEpoch) {
      lastObservedEpoch = quorumPrimary.configEpoch;
      sdk.reachable("repl_epoch_advanced");
      sdk.explore("repl_epoch", String(Math.min(10, quorumPrimary.configEpoch)));
    }
  }
  return quorumPrimary;
}

async function readReplInfo(c: RespClient): Promise<{
  role: string;
  primarySnap: PrimaryReplSnapshot | null;
  replicaSnap: ReplicaReplSnapshot | null;
} | null> {
  const raw = asString(await c.cmd(["INFO", "replication"], 700));
  if (!raw) return null;
  const info = parseInfoSection(raw);
  const role = info.role ?? "";
  if (role === "master") {
    const offset = Number(info.master_repl_offset ?? "0");
    const replid = info.master_replid ?? "";
    return {
      role,
      primarySnap: Number.isFinite(offset) ? { role, replid, offset } : null,
      replicaSnap: null,
    };
  }
  if (role === "slave") {
    const offset = Number(info.slave_repl_offset ?? "0");
    const masterReplid = info.master_replid ?? "";
    const masterLinkUp = info.master_link_status === "up";
    return {
      role,
      primarySnap: null,
      replicaSnap: Number.isFinite(offset)
        ? { role, masterLinkUp, masterReplid, offset }
        : null,
    };
  }
  return null;
}

async function getPrimaryClient(workerId: number): Promise<RespClient> {
  return nodePools[workerId].get(cachedPrimaryHost) ?? nodePools[workerId].get(NODE_SPECS[0].host)!;
}

async function waitForClusterReady(): Promise<void> {
  console.log("repl-driver: waiting for Valkey primary + 2 replicas + 3 Sentinels");
  for (let attempt = 1; attempt <= 400; attempt++) {
    let nodesUp = 0;
    let replicasSynced = 0;
    for (const n of NODE_SPECS) {
      const c = nodePools[0].get(n.host)!;
      const info = await readReplInfo(c);
      if (info) {
        nodesUp += 1;
        if (info.replicaSnap?.masterLinkUp) replicasSynced += 1;
      }
    }
    const views = await Promise.all(
      SENTINEL_SPECS.map((s) => querySentinelMaster(0, s.host))
    );
    const validSentinels = views.filter((v) => v !== null).length;
    if (nodesUp === NODE_SPECS.length && replicasSynced >= 2 && validSentinels === SENTINEL_SPECS.length) {
      console.log(
        `repl-driver: cluster healthy attempt=${attempt} nodes=${nodesUp} synced=${replicasSynced} sentinels=${validSentinels}`
      );
      return;
    }
    await Bun.sleep(150);
  }
  throw new Error("timed out waiting for Valkey replication + Sentinel cluster");
}

async function initAccounts(): Promise<void> {
  const c = nodePools[0].get(NODE_SPECS[0].host)!;
  for (let i = 1; i <= ACCOUNT_COUNT; i++) {
    const r = await c.cmd(["SET", `acct:${i}`, String(INITIAL_BALANCE)], 1000);
    if (!isOk(r)) throw new Error(`failed to init acct:${i}`);
  }
  // Ensure both replicas have received and fsynced initial accounts before setupComplete
  const wa = await c.cmd(["WAITAOF", "1", "2", "3000"], 3500);
  console.log("repl-driver: initialized 10 accounts, initial WAITAOF=", JSON.stringify(wa));
}

// ---------------------------------------------------------------------------
// Workload operations
// ---------------------------------------------------------------------------

async function opDurableWaitAof(workerId: number): Promise<void> {
  const quorum = await pollSentinels(workerId);
  if (!quorum) return;
  const c = nodePools[workerId].get(quorum.host)!;
  const key = `wk:${nextDurableId++}`;
  const val = `wv_${quorum.configEpoch}_${sdk.randomU32().toString(16)}_${"R".repeat(128 + sdk.randomInt(512))}`;

  await locker.run(key, async () => {
    const setR = await c.cmd(["SET", key, val], 900);
    if (!isOk(setR)) {
      if (setR?.kind === "error" && setR.val.includes("NOREPLICAS")) {
        sdk.reachable("repl_noreplicas_rejected");
      }
      return;
    }
    // Wait until BOTH local AOF AND both replicas' AOFs fsync this write!
    const wa = await c.cmd(["WAITAOF", "1", "2", "1200"], 1500);
    if (
      wa?.kind === "array" &&
      wa.val &&
      wa.val.length === 2 &&
      wa.val[0].kind === "int" &&
      wa.val[1].kind === "int" &&
      wa.val[0].val >= 1 &&
      wa.val[1].val >= 2
    ) {
      durableOracle.confirmAllReplicasAof(key, val, quorum.configEpoch);
      sdk.reachable("repl_waitaof_all_acked");
      sdk.explore("repl_waitaof_keys", String(Math.min(30, durableOracle.size())));
    } else {
      sdk.reachable("repl_waitaof_partial");
    }
  });
}

async function opHashes(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const key = HASH_KEYS[sdk.randomInt(HASH_KEYS.length)];
  await locker.run(key, async () => {
    const roll = sdk.randomInt(10);
    if (roll < 5) {
      const args = ["HSET", key];
      const n = 1 + sdk.randomInt(3);
      for (let i = 0; i < n; i++) {
        const idx = sdk.randomInt(12);
        const val = idx >= 7 ? `HL_${sdk.randomU32().toString(16)}_${"H".repeat(44)}` : `hs_${sdk.randomU32().toString(16)}`;
        args.push(`f:${idx}`, val);
      }
      const r = await c.cmd(args, 800);
      if (r?.kind === "int") sdk.reachable("repl_hash_hset");
    } else if (roll < 7) {
      const r = await c.cmd(["HINCRBY", key, `cnt:${sdk.randomInt(3)}`, String(1 + sdk.randomInt(5))], 800);
      if (r?.kind === "int") sdk.reachable("repl_hash_hincrby");
    } else if (roll < 9) {
      // Note: HEXPIRE fields use `ttl:` prefix; convergence check strips `ttl:` fields so
      // replica lazy-expiry timing never creates false mismatches while replication of
      // hash-field TTLs is still actively exercised!
      const tf = `ttl:${sdk.randomInt(4)}`;
      const r1 = await c.cmd(["HSET", key, tf, `ev_${sdk.randomU32().toString(16)}`], 800);
      if (r1?.kind === "int") {
        const r2 = await c.cmd(["HEXPIRE", key, String(2 + sdk.randomInt(6)), "FIELDS", "1", tf], 800);
        if (r2?.kind === "array") sdk.reachable("repl_hash_hexpire");
      }
    } else {
      const r = await c.cmd(["HDEL", key, `f:${sdk.randomInt(12)}`], 800);
      if (r?.kind === "int") sdk.reachable("repl_hash_hdel");
    }
  });
}

async function opLists(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const key = LIST_KEYS[sdk.randomInt(LIST_KEYS.length)];
  await locker.run(key, async () => {
    const roll = sdk.randomInt(10);
    if (roll < 5) {
      const cmd = sdk.randomInt(2) === 0 ? "LPUSH" : "RPUSH";
      const val = `rl_${sdk.randomU32().toString(16)}_${"L".repeat(24 + sdk.randomInt(140))}`;
      const r = await c.cmd([cmd, key, val], 800);
      if (r?.kind === "int") sdk.reachable("repl_list_push");
    } else if (roll < 7) {
      const cmd = sdk.randomInt(2) === 0 ? "LPOP" : "RPOP";
      const r = await c.cmd([cmd, key], 800);
      if (r?.kind === "bulk") sdk.reachable("repl_list_pop");
    } else if (roll < 9) {
      const r = await c.cmd(["LSET", key, "0", `ls_${sdk.randomU32().toString(16)}`], 800);
      if (isOk(r)) sdk.reachable("repl_list_lset");
    } else {
      const r = await c.cmd(["LTRIM", key, "0", "8"], 800);
      if (isOk(r)) sdk.reachable("repl_list_ltrim");
    }
  });
}

async function opSets(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const key = SET_KEYS[sdk.randomInt(SET_KEYS.length)];
  await locker.run(key, async () => {
    const stage = setStage.get(key) ?? 0;
    const roll = sdk.randomInt(10);
    if (roll < 6) {
      const member =
        stage < 3
          ? String(sdk.randomInt(100) - 50)
          : stage < 6
            ? String(9000000000 + sdk.randomInt(100))
            : `sm_${sdk.randomInt(14)}`;
      const r = await c.cmd(["SADD", key, member], 800);
      if (r?.kind === "int") {
        setStage.set(key, stage + 1);
        sdk.reachable("repl_set_sadd");
      }
    } else {
      const r = await c.cmd(["SREM", key, `sm_${sdk.randomInt(14)}`], 800);
      if (r?.kind === "int") sdk.reachable("repl_set_srem");
    }
  });
}

async function opZSets(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const key = ZSET_KEYS[sdk.randomInt(ZSET_KEYS.length)];
  await locker.run(key, async () => {
    const roll = sdk.randomInt(10);
    if (roll < 5) {
      const idx = sdk.randomInt(10);
      const member = idx >= 6 ? `rzl_${idx}_${"Z".repeat(28)}` : `rzm:${idx}`;
      const score = String(sdk.randomInt(200) - 50);
      const r = await c.cmd(["ZADD", key, score, member], 800);
      if (r?.kind === "int") sdk.reachable("repl_zset_zadd");
    } else if (roll < 8) {
      const r = await c.cmd(["ZINCRBY", key, String(sdk.randomInt(11) - 5), `rzm:${sdk.randomInt(6)}`], 800);
      if (r?.kind === "bulk") sdk.reachable("repl_zset_zincrby");
    } else {
      const r = await c.cmd(["ZREM", key, `rzm:${sdk.randomInt(6)}`], 800);
      if (r?.kind === "int") sdk.reachable("repl_zset_zrem");
    }
  });
}

async function opStreams(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const key = STREAM_KEYS[sdk.randomInt(STREAM_KEYS.length)];
  await locker.run(key, async () => {
    const roll = sdk.randomInt(10);
    if (roll < 7) {
      const seq = streamSeq.get(key) ?? 1;
      streamSeq.set(key, seq + 1);
      const id = `${seq}-0`;
      const r = await c.cmd(
        ["XADD", key, id, "w", String(workerId), "d", `sd_${seq}_${"X".repeat(32)}`],
        800
      );
      if (r?.kind === "bulk") sdk.reachable("repl_stream_xadd");
    } else {
      const r = await c.cmd(["XTRIM", key, "MAXLEN", String(4 + sdk.randomInt(5))], 800);
      if (r?.kind === "int") sdk.reachable("repl_stream_xtrim");
    }
  });
}

async function opTransfer(workerId: number): Promise<void> {
  const c = await getPrimaryClient(workerId);
  const from = sdk.randomInt(ACCOUNT_COUNT) + 1;
  let to = sdk.randomInt(ACCOUNT_COUNT) + 1;
  if (to === from) to = (to % ACCOUNT_COUNT) + 1;
  const amt = sdk.randomInt(50) + 1;
  const r = await c.cmd(
    ["EVAL", TRANSFER_LUA, "2", `acct:${from}`, `acct:${to}`, String(amt)],
    800
  );
  if (r?.kind === "int") sdk.reachable("repl_transfer_done");
}

async function opAdminAndFailover(workerId: number): Promise<void> {
  const roll = sdk.randomInt(10);
  if (roll < 4) {
    // Trigger BGREWRITEAOF on a random data node
    const host = NODE_SPECS[sdk.randomInt(NODE_SPECS.length)].host;
    const r = await nodePools[workerId].get(host)!.cmd(["BGREWRITEAOF"], 800);
    if (r?.kind === "simple") sdk.reachable("repl_bgrewriteaof");
  } else if (roll < 7) {
    // Trigger BGSAVE on primary
    const c = await getPrimaryClient(workerId);
    const r = await c.cmd(["BGSAVE"], 800);
    if (r?.kind === "simple") sdk.reachable("repl_bgsave");
  } else if (roll < 9) {
    // Probe WAIT 1 to exercise replication ACK machinery
    const c = await getPrimaryClient(workerId);
    const r = await c.cmd(["WAIT", "1", "500"], 800);
    if (r?.kind === "int" && r.val >= 1) sdk.reachable("repl_wait1_ok");
  } else {
    // Occasional voluntary Sentinel failover to complement fault-induced failovers
    const sHost = SENTINEL_SPECS[sdk.randomInt(SENTINEL_SPECS.length)].host;
    const r = await sentinelPools[workerId].get(sHost)!.cmd(["SENTINEL", "failover", "mymaster"], 800);
    if (isOk(r)) sdk.reachable("repl_voluntary_failover_triggered");
  }
}

// ---------------------------------------------------------------------------
// Distributed Verification (Sentinel safety, WAITAOF durability, replica convergence)
// ---------------------------------------------------------------------------

async function readTypedValue(
  c: RespClient,
  key: string,
  dataType: "string" | "hash" | "list" | "set" | "zset" | "stream"
): Promise<unknown> {
  switch (dataType) {
    case "string": {
      const r = await c.cmd(["GET", key], 700);
      return r?.kind === "bulk" ? r.val : undefined;
    }
    case "hash": {
      const rec = asHashRecord(await c.cmd(["HGETALL", key], 700));
      if (!rec) return undefined;
      // Strip `ttl:` fields because replicas expire hash fields asynchronously via primary DEL/HGET
      const persistent: Record<string, string> = {};
      for (const [f, v] of Object.entries(rec)) {
        if (!f.startsWith("ttl:")) persistent[f] = v;
      }
      return persistent;
    }
    case "list": {
      const arr = asStringArray(await c.cmd(["LRANGE", key, "0", "-1"], 700));
      return arr ?? undefined;
    }
    case "set": {
      const arr = asStringArray(await c.cmd(["SMEMBERS", key], 700));
      return arr ? [...arr].sort() : undefined;
    }
    case "zset": {
      const arr = asStringArray(await c.cmd(["ZRANGE", key, "0", "-1", "WITHSCORES"], 700));
      return arr ?? undefined;
    }
    case "stream": {
      const entries = parseStreamEntries(await c.cmd(["XRANGE", key, "-", "+"], 700));
      return entries ?? undefined;
    }
  }
}

async function opVerify(workerId: number): Promise<void> {
  // 1. Poll Sentinels for epoch safety & quorum primary
  const quorum = await pollSentinels(workerId);

  // 2. Conservation of money across ALL reachable data nodes (primary AND replicas!)
  const acctKeys = Array.from({ length: ACCOUNT_COUNT }, (_, i) => `acct:${i + 1}`);
  for (const n of NODE_SPECS) {
    const c = nodePools[workerId].get(n.host)!;
    const mget = await c.cmd(["MGET", ...acctKeys], 700);
    if (mget?.kind === "array" && mget.val && mget.val.length === ACCOUNT_COUNT) {
      const vals = mget.val.map((item) => (item.kind === "bulk" ? item.val : null));
      const allNull = vals.every((v) => v === null);
      if (allNull && !syncedAccountsSeen.has(n.host)) {
        continue; // Node has not finished initial sync yet
      }
      syncedAccountsSeen.add(n.host);
      const ok = await reportOracle(
        verifyAccountConservation(vals, ACCOUNT_COUNT, EXPECTED_TOTAL),
        "valkey_repl_conservation_of_money"
      );
      if (ok) sdk.reachable("repl_verify_money_ok");
    }
  }

  // 3. Verify WAITAOF(1, 2)-confirmed keys on the quorum primary
  const durableKeys = durableOracle.trackedKeys();
  if (quorum && durableKeys.length > 0) {
    const primaryClient = nodePools[workerId].get(quorum.host)!;
    const sample = Math.min(4, durableKeys.length);
    for (let i = 0; i < sample; i++) {
      const k = durableKeys[sdk.randomInt(durableKeys.length)];
      await locker.run(k, async () => {
        const r = await primaryClient.cmd(["GET", k], 700);
        const observed = r?.kind === "bulk" ? r.val : undefined;
        // Post-read confirmation (Rule 3): verify node is still master after GET
        const roleAfter = await readReplInfo(primaryClient);
        const primaryRoleConfirmed = roleAfter?.role === "master";
        const verdict = durableOracle.verifyOnPrimary({
          key: k,
          quorumPrimary: quorum,
          primaryRoleConfirmed,
          observed,
        });
        if (!verdict.postponed) {
          const ok = await reportOracle(verdict.result, "valkey_repl_waitaof_durable");
          if (ok) sdk.reachable("repl_verify_waitaof_ok");
        }
      });
    }
  }

  // 4. Offset-bracketed replica convergence across ALL data structures!
  const primaryHost = quorum?.host ?? cachedPrimaryHost;
  const primaryClient = nodePools[workerId].get(primaryHost)!;
  const replicas = NODE_SPECS.filter((n) => n.host !== primaryHost);
  if (replicas.length === 0) return;

  const candidates: Array<{ key: string; type: "string" | "hash" | "list" | "set" | "zset" | "stream" }> = [
    ...HASH_KEYS.map((key) => ({ key, type: "hash" as const })),
    ...LIST_KEYS.map((key) => ({ key, type: "list" as const })),
    ...SET_KEYS.map((key) => ({ key, type: "set" as const })),
    ...ZSET_KEYS.map((key) => ({ key, type: "zset" as const })),
    ...STREAM_KEYS.map((key) => ({ key, type: "stream" as const })),
  ];
  if (durableKeys.length > 0) {
    candidates.push({
      key: durableKeys[sdk.randomInt(durableKeys.length)],
      type: "string",
    });
  }

  const pick = candidates[sdk.randomInt(candidates.length)];
  const replica = replicas[sdk.randomInt(replicas.length)];
  const replicaClient = nodePools[workerId].get(replica.host)!;

  await locker.run(pick.key, async () => {
    // Strictly ordered bracket:
    // 1. Read primary value, then primary offset (value existed at <= pBefore.offset)
    // 2. Read replica offset, then replica value (replicaVal reflects >= rSnap.offset)
    // 3. Read primary value & replid again to confirm no mutation or lineage change
    const primaryValBefore = await readTypedValue(primaryClient, pick.key, pick.type);
    const pBefore = (await readReplInfo(primaryClient))?.primarySnap ?? null;
    const rSnap = (await readReplInfo(replicaClient))?.replicaSnap ?? null;
    const replicaVal = await readTypedValue(replicaClient, pick.key, pick.type);
    const primaryValAfter = await readTypedValue(primaryClient, pick.key, pick.type);
    const pAfter = (await readReplInfo(primaryClient))?.primarySnap ?? null;

    const verdict = checkReplicaConvergence({
      key: pick.key,
      dataType: pick.type,
      replicaName: replica.host,
      primaryBefore: pBefore,
      primaryAfter: pAfter,
      replicaSnap: rSnap,
      primaryValBefore,
      primaryValAfter,
      replicaVal,
    });
    if (!verdict.postponed) {
      const ok = await reportOracle(verdict.result, `valkey_repl_converged_${pick.type}`);
      if (ok) sdk.reachable(`repl_converged_${pick.type}_ok`);
    }
  });
}

// ---------------------------------------------------------------------------
// Main startup & workload loop
// ---------------------------------------------------------------------------

await waitForClusterReady();
await initAccounts();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
const opGuide = sdk.createOpGuide();
sdk.setupComplete();
await sdk.flush();
console.log(`repl-driver: setup_complete sent, starting Valkey HA ${prepared.engine} workload`);

const WORKLOAD_FEATURES = [
  "waitaof",
  "hashes",
  "lists",
  "sets",
  "zsets",
  "streams",
  "transfers",
  "admin_failover",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];
type OpName = WorkloadFeature | "verify";

function opHandler(name: OpName, workerId: number): () => Promise<void> {
  switch (name) {
    case "waitaof":
      return () => opDurableWaitAof(workerId);
    case "hashes":
      return () => opHashes(workerId);
    case "lists":
      return () => opLists(workerId);
    case "sets":
      return () => opSets(workerId);
    case "zsets":
      return () => opZSets(workerId);
    case "streams":
      return () => opStreams(workerId);
    case "transfers":
      return () => opTransfer(workerId);
    case "admin_failover":
      return () => opAdminAndFailover(workerId);
    case "verify":
      return () => opVerify(workerId);
  }
}

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  const baseWeights: Array<readonly [OpName, number]> = [];
  if (enabled.waitaof) baseWeights.push(["waitaof", 18]);
  if (enabled.hashes) baseWeights.push(["hashes", 14]);
  if (enabled.lists) baseWeights.push(["lists", 12]);
  if (enabled.sets) baseWeights.push(["sets", 10]);
  if (enabled.zsets) baseWeights.push(["zsets", 10]);
  if (enabled.streams) baseWeights.push(["streams", 10]);
  if (enabled.transfers) baseWeights.push(["transfers", 10]);
  if (enabled.admin_failover) baseWeights.push(["admin_failover", 6]);
  baseWeights.push(["verify", 20]);

  const availableOps = baseWeights.map(([name]) => name);
  const weightedOps = sdk.applyOpWeights(
    baseWeights.map(([name, weight]) => [weight, name] as const)
  );

  while (true) {
    const guided = opGuide.nextOp(availableOps) as OpName | undefined;
    const op: OpName = guided ?? sdk.drawWeighted(weightedOps);
    await opHandler(op, workerId)();
    await Bun.sleep(sdk.randomInt(8) + 3);
  }
}

if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 3,
    allOnProbability: 0.25,
  });
  await Promise.all(Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features)));
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      waitaof: {
        weight: 3,
        apply: async (ctx, s) => {
          await opDurableWaitAof(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      hashes: {
        weight: 2,
        apply: async (ctx, s) => {
          await opHashes(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      lists: {
        weight: 2,
        apply: async (ctx, s) => {
          await opLists(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      sets: {
        weight: 2,
        apply: async (ctx, s) => {
          await opSets(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      zsets: {
        weight: 2,
        apply: async (ctx, s) => {
          await opZSets(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      streams: {
        weight: 2,
        apply: async (ctx, s) => {
          await opStreams(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      transfers: {
        weight: 2,
        apply: async (ctx, s) => {
          await opTransfer(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      admin_failover: {
        weight: 1,
        apply: async (ctx, s) => {
          await opAdminAndFailover(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async (ctx) => {
          await opVerify(ctx.drawInt(1, WORKER_COUNT));
        },
      },
    },
  });
}
