import * as sdk from "@jakubsokolowski/savescum";
import {
  HashOracle,
  ListOracle,
  MonoOracle,
  type OracleCheckResult,
  SetOracle,
  StreamOracle,
  StringOracle,
  type ZSetEntry,
  ZSetOracle,
  verifyAccountConservation,
} from "./oracle";
import {
  RespClient,
  asHashRecord,
  asInt,
  asString,
  asStringArray,
  isOk,
  parseStreamEntries,
} from "./resp";

const HOST = process.env.VALKEY_HOST ?? "valkey";
const PORT = Number(process.env.VALKEY_PORT ?? "6379");
const WORKER_COUNT = 3;
const ACCOUNT_COUNT = 10;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL = ACCOUNT_COUNT * INITIAL_BALANCE;

const HASH_KEYS = ["h:1", "h:2", "h:3", "h:4"] as const;
const LIST_KEYS = ["l:1", "l:2", "l:3", "l:4"] as const;
const SET_KEYS = ["s:1", "s:2", "s:3", "s:4"] as const;
const ZSET_KEYS = ["z:1", "z:2", "z:3", "z:4"] as const;
const STREAM_KEYS = ["x:1", "x:2", "x:3"] as const;

const clients = Array.from({ length: WORKER_COUNT + 1 }, () => new RespClient(HOST, PORT));

/** Per-key async mutex so mutations and verifies on the same key never race. */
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

const stringOracle = new StringOracle();
const monoOracle = new MonoOracle();
const hashOracle = new HashOracle();
const listOracle = new ListOracle();
const setOracle = new SetOracle();
const zsetOracle = new ZSetOracle();
const streamOracle = new StreamOracle();

let nextStringId = 1;
let nextSlotId = 1;
const liveSlots: string[] = [];
const workerMonoKeys = Array.from({ length: WORKER_COUNT + 1 }, (_, i) => `mono:w${i}`);
const streamNextSeq = new Map<string, number>(STREAM_KEYS.map((k) => [k, 1]));
const streamGroupReady = new Set<string>();
const hashNextFieldSeq = new Map<string, number>(HASH_KEYS.map((k) => [k, 1]));
const setStage = new Map<string, number>(SET_KEYS.map((k) => [k, 0]));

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

async function reportOracle(res: OracleCheckResult, fallbackAlwaysId?: string): Promise<boolean> {
  if (res.ok) {
    if (fallbackAlwaysId) {
      sdk.always(fallbackAlwaysId, true);
    }
    return true;
  }
  for (const v of res.violations) {
    sdk.always(v.assertionId, false, v.detail);
    console.error(`DEFECT ${v.assertionId} ${v.detail}`);
  }
  await sdk.flush();
  return false;
}

async function waitForReady(): Promise<void> {
  console.log(`driver: waiting for Valkey at ${HOST}:${PORT}`);
  for (let attempt = 1; attempt <= 400; attempt++) {
    const r = await clients[0].cmd(["PING"], 500);
    if (r?.kind === "simple" && r.val === "PONG") {
      console.log(`driver: Valkey healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for Valkey");
}

async function initAccounts(): Promise<void> {
  for (let i = 1; i <= ACCOUNT_COUNT; i++) {
    const r = await clients[0].cmd(["SET", `acct:${i}`, String(INITIAL_BALANCE)], 1000);
    if (!isOk(r)) {
      throw new Error(`failed to init acct:${i}`);
    }
  }
  console.log("driver: initialized 10 Valkey accounts");
}

async function probeEncoding(c: RespClient, key: string, kind: string): Promise<void> {
  const enc = asString(await c.cmd(["OBJECT", "ENCODING", key], 600));
  if (enc) {
    sdk.explore(`enc_${kind}`, enc);
    sdk.reachable(`encoding_${kind}_${enc}`);
  }
}

// ---------------------------------------------------------------------------
// Workload operations
// ---------------------------------------------------------------------------

async function opStrings(workerId: number): Promise<void> {
  const c = clients[workerId];
  const roll = sdk.randomInt(10);

  if (roll < 5) {
    // Write a new durable key or overwrite an existing one
    const tracked = stringOracle.trackedKeys().filter((k) => k.startsWith("k:"));
    const reuse = tracked.length >= 24 && sdk.randomInt(2) === 0;
    const key = reuse ? tracked[sdk.randomInt(tracked.length)] : `k:${nextStringId++}`;
    await locker.run(key, async () => {
      const unit = `v_${workerId}_${sdk.randomU32().toString(16)}_`;
      const val = unit.repeat(6 + sdk.randomInt(48)); // ~180B - 1.5KB to drive AOF rewrites
      const r = await c.cmd(["SET", key, val], 900);
      if (isOk(r)) {
        stringOracle.setAck(key, val);
        sdk.reachable("set_acked");
        sdk.explore("tracked_strings", String(Math.min(40, stringOracle.size())));
      } else if (r === null) {
        stringOracle.setAmbiguous(key, val);
        sdk.reachable("set_ambiguous");
      }
    });
  } else if (roll < 7) {
    // APPEND to an existing durable string
    const tracked = stringOracle.trackedKeys().filter((k) => k.startsWith("k:"));
    if (tracked.length === 0) return;
    const key = tracked[sdk.randomInt(tracked.length)];
    await locker.run(key, async () => {
      const suffix = `_app_${sdk.randomU32().toString(16)}`;
      const r = await c.cmd(["APPEND", key, suffix], 900);
      if (r?.kind === "int") {
        stringOracle.appendAck(key, suffix);
        sdk.reachable("append_acked");
      } else if (r === null) {
        stringOracle.appendAmbiguous(key, suffix);
      }
    });
  } else {
    // Create-once / delete-once slot lifecycle
    const shouldDelete = liveSlots.length > 0 && sdk.randomInt(2) === 0;
    if (!shouldDelete) {
      const key = `slot:${nextSlotId++}`;
      await locker.run(key, async () => {
        const val = "S".repeat(256 + sdk.randomInt(512));
        const r = await c.cmd(["SET", key, val], 900);
        if (isOk(r)) {
          stringOracle.setAck(key, val);
          liveSlots.push(key);
          sdk.reachable("slot_created");
        } else if (r === null) {
          stringOracle.setAmbiguous(key, val);
          liveSlots.push(key);
        }
      });
    } else {
      const idx = sdk.randomInt(liveSlots.length);
      const key = liveSlots[idx];
      liveSlots.splice(idx, 1);
      await locker.run(key, async () => {
        const r = await c.cmd(["DEL", key], 900);
        if (r?.kind === "int") {
          stringOracle.delAck(key);
          sdk.reachable("slot_deleted");
        } else if (r === null) {
          stringOracle.delAmbiguous(key);
        }
      });
    }
  }
}

async function opMonoIncr(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = workerMonoKeys[workerId];
  await locker.run(key, async () => {
    const r = await c.cmd(["INCR", key], 900);
    if (r?.kind === "int") {
      await reportOracle(monoOracle.incrAck(key, r.val), "valkey_mono_incr_exact");
      sdk.reachable("mono_incr_acked");
    } else if (r === null) {
      monoOracle.incrAmbiguous(key);
      sdk.reachable("mono_incr_ambiguous");
    }
  });
}

async function opHashes(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = HASH_KEYS[sdk.randomInt(HASH_KEYS.length)];

  await locker.run(key, async () => {
    const action = sdk.randomInt(10);
    if (action < 4) {
      // HSET 1..4 fields; occasionally >40B values to trigger listpack -> hashtable conversion
      const count = 1 + sdk.randomInt(4);
      const args = ["HSET", key];
      const pairs: Array<readonly [string, string]> = [];
      for (let i = 0; i < count; i++) {
        const idx = sdk.randomInt(14); // > hash-max-listpack-entries (8)
        const field = `f:${idx}`;
        const longVal = sdk.randomInt(3) === 0;
        const val = longVal
          ? `L_${sdk.randomU32().toString(16)}_${"X".repeat(48)}`
          : `s_${sdk.randomU32().toString(16)}`;
        args.push(field, val);
        pairs.push([field, val]);
      }
      const r = await c.cmd(args, 900);
      if (r?.kind === "int") {
        hashOracle.hsetAck(key, pairs);
        sdk.reachable("hash_hset_acked");
      } else if (r === null) {
        hashOracle.hsetAmbiguous(key, pairs);
      }
      await probeEncoding(c, key, "hash");
    } else if (action < 6) {
      // HINCRBY on numeric field
      const field = `cnt:${sdk.randomInt(3)}`;
      const delta = 1 + sdk.randomInt(10);
      const r = await c.cmd(["HINCRBY", key, field, String(delta)], 900);
      if (r?.kind === "int") {
        hashOracle.hincrbyAck(key, field, r.val);
        sdk.reachable("hash_hincrby_acked");
      } else if (r === null) {
        hashOracle.hincrbyAmbiguous(key, field, delta);
      }
    } else if (action < 8) {
      // Valkey 9 HEXPIRE / HPERSIST on dedicated ttl fields alongside persistent sibling fields
      const seq = hashNextFieldSeq.get(key) ?? 1;
      const ttlField = `ttl:${seq % 6}`;
      if (sdk.randomInt(3) === 0) {
        // Attempt HPERSIST to promote a live expiring field back to durable
        const r = await c.cmd(["HPERSIST", key, "FIELDS", "1", ttlField], 900);
        if (r?.kind === "array" && r.val && r.val.length === 1 && r.val[0].kind === "int") {
          hashOracle.hpersistAck(key, ttlField, r.val[0].val);
          if (r.val[0].val === 1) sdk.reachable("hash_hpersist_promoted");
        }
      } else {
        hashNextFieldSeq.set(key, seq + 1);
        const val = `ephem_${seq}_${sdk.randomU32().toString(16)}`;
        const setR = await c.cmd(["HSET", key, ttlField, val], 900);
        if (setR?.kind === "int") {
          hashOracle.hsetAck(key, [[ttlField, val]]);
        } else if (setR === null) {
          hashOracle.hsetAmbiguous(key, [[ttlField, val]]);
        }
        const ttlSec = String(1 + sdk.randomInt(6));
        const expR = await c.cmd(["HEXPIRE", key, ttlSec, "FIELDS", "1", ttlField], 900);
        if (expR === null || (expR.kind === "array" && expR.val?.[0]?.kind === "int")) {
          // On ack (1) or ambiguous (null), field may expire under clock jumps
          if (expR === null || expR.val![0].val === 1) {
            hashOracle.hexpireApplied(key, ttlField);
            sdk.reachable("hash_hexpire_applied");
          }
        }
      }
    } else {
      // HDEL some fields to exercise shrinking / tombstones
      const field = `f:${sdk.randomInt(14)}`;
      const r = await c.cmd(["HDEL", key, field], 900);
      if (r?.kind === "int") {
        hashOracle.hdelAck(key, [field]);
        sdk.reachable("hash_hdel_acked");
      } else if (r === null) {
        hashOracle.hdelAmbiguous(key, [field]);
      }
    }
  });
}

async function verifyListKeyLocked(c: RespClient, key: string): Promise<void> {
  const arr = asStringArray(await c.cmd(["LRANGE", key, "0", "-1"], 900));
  if (arr !== null) {
    const ok = await reportOracle(listOracle.verify(key, arr), "valkey_list_state_intact");
    if (ok) sdk.reachable("verify_list_ok");
  }
}

async function opLists(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = LIST_KEYS[sdk.randomInt(LIST_KEYS.length)];

  await locker.run(key, async () => {
    // Collapse indeterminate branches before mutating further so branch cap is never exceeded.
    if (listOracle.isAmbiguousCapNear(key)) {
      await verifyListKeyLocked(c, key);
      if (listOracle.isAmbiguousCapNear(key)) return;
    }

    const action = sdk.randomInt(10);
    if (action < 5) {
      const cmd = sdk.randomInt(2) === 0 ? "LPUSH" : "RPUSH";
      const val = `item_${sdk.randomU32().toString(16)}_${"Q".repeat(24 + sdk.randomInt(180))}`;
      const r = await c.cmd([cmd, key, val], 900);
      if (r?.kind === "int") {
        if (cmd === "LPUSH") listOracle.lpush(key, val, false);
        else listOracle.rpush(key, val, false);
        sdk.reachable("list_push_acked");
      } else if (r === null) {
        if (cmd === "LPUSH") listOracle.lpush(key, val, true);
        else listOracle.rpush(key, val, true);
      }
      await probeEncoding(c, key, "list");
    } else if (action < 7) {
      const cmd = sdk.randomInt(2) === 0 ? "LPOP" : "RPOP";
      const r = await c.cmd([cmd, key], 900);
      if (r?.kind === "bulk") {
        if (cmd === "LPOP") listOracle.lpop(key, false);
        else listOracle.rpop(key, false);
        sdk.reachable("list_pop_acked");
      } else if (r === null) {
        if (cmd === "LPOP") listOracle.lpop(key, true);
        else listOracle.rpop(key, true);
      }
    } else if (action < 9) {
      const idx = sdk.randomInt(3) - 1; // -1, 0, 1
      const val = `lset_${sdk.randomU32().toString(16)}_${"Z".repeat(40)}`;
      const r = await c.cmd(["LSET", key, String(idx), val], 900);
      if (isOk(r)) {
        listOracle.lset(key, idx, val, false);
        sdk.reachable("list_lset_acked");
      } else if (r === null) {
        listOracle.lset(key, idx, val, true);
      }
    } else {
      const r = await c.cmd(["LTRIM", key, "0", "9"], 900);
      if (isOk(r)) {
        listOracle.ltrim(key, 0, 9, false);
        sdk.reachable("list_ltrim_acked");
      } else if (r === null) {
        listOracle.ltrim(key, 0, 9, true);
      }
    }
  });
}

async function opSets(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = SET_KEYS[sdk.randomInt(SET_KEYS.length)];

  await locker.run(key, async () => {
    const stage = setStage.get(key) ?? 0;
    const action = sdk.randomInt(10);

    if (action < 6) {
      // Progressively exercise int16 -> int32 -> int64 intset -> listpack -> hashtable!
      let members: string[];
      if (stage < 2) {
        members = [String(sdk.randomInt(200) - 100)];
      } else if (stage < 4) {
        members = [String(100000 + sdk.randomInt(100000)), String(9000000000 + sdk.randomInt(1000))];
      } else if (stage < 7) {
        members = [`str_${sdk.randomInt(12)}`];
      } else {
        members = [`str_${sdk.randomInt(16)}`, `big_${sdk.randomInt(10)}_${"M".repeat(32)}`];
      }
      const r = await c.cmd(["SADD", key, ...members], 900);
      if (r?.kind === "int") {
        setOracle.saddAck(key, members);
        setStage.set(key, stage + 1);
        sdk.reachable("set_sadd_acked");
      } else if (r === null) {
        setOracle.saddAmbiguous(key, members);
      }
      await probeEncoding(c, key, "set");
    } else if (action < 8) {
      const target =
        sdk.randomInt(2) === 0 ? `str_${sdk.randomInt(16)}` : String(sdk.randomInt(200) - 100);
      const r = await c.cmd(["SREM", key, target], 900);
      if (r?.kind === "int") {
        setOracle.sremAck(key, [target]);
        sdk.reachable("set_srem_acked");
      } else if (r === null) {
        setOracle.sremAmbiguous(key, [target]);
      }
    } else {
      const r = await c.cmd(["SPOP", key], 900);
      if (r?.kind === "bulk") {
        setOracle.spopAck(key, r.val);
        sdk.reachable("set_spop_acked");
      } else if (r === null) {
        setOracle.spopAmbiguous(key);
      }
    }
  });
}

async function opZSets(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = ZSET_KEYS[sdk.randomInt(ZSET_KEYS.length)];

  await locker.run(key, async () => {
    const action = sdk.randomInt(10);
    if (action < 5) {
      const count = 1 + sdk.randomInt(3);
      const args = ["ZADD", key];
      const entries: ZSetEntry[] = [];
      for (let i = 0; i < count; i++) {
        const idx = sdk.randomInt(12); // > zset-max-listpack-entries (6)
        const member = idx >= 8 ? `zlong_${idx}_${"W".repeat(28)}` : `zm:${idx}`;
        const score = sdk.randomInt(200) - 50;
        args.push(String(score), member);
        entries.push({ member, score });
      }
      const r = await c.cmd(args, 900);
      if (r?.kind === "int") {
        zsetOracle.zaddAck(key, entries);
        sdk.reachable("zset_zadd_acked");
      } else if (r === null) {
        zsetOracle.zaddAmbiguous(key, entries);
      }
      await probeEncoding(c, key, "zset");
    } else if (action < 7) {
      const member = `zm:${sdk.randomInt(8)}`;
      const delta = sdk.randomInt(21) - 10;
      const r = await c.cmd(["ZINCRBY", key, String(delta), member], 900);
      if (r?.kind === "bulk" && r.val !== null) {
        const newScore = Number(r.val);
        if (Number.isFinite(newScore)) {
          zsetOracle.zincrbyAck(key, member, newScore);
          sdk.reachable("zset_zincrby_acked");
        }
      } else if (r === null) {
        zsetOracle.zincrbyAmbiguous(key, member, delta);
      }
    } else if (action < 9) {
      const member = `zm:${sdk.randomInt(8)}`;
      const r = await c.cmd(["ZREM", key, member], 900);
      if (r?.kind === "int") {
        zsetOracle.zremAck(key, [member]);
        sdk.reachable("zset_zrem_acked");
      } else if (r === null) {
        zsetOracle.zremAmbiguous(key, [member]);
      }
    } else {
      const cmd = sdk.randomInt(2) === 0 ? "ZPOPMIN" : "ZPOPMAX";
      const r = await c.cmd([cmd, key], 900);
      const arr = asStringArray(r);
      if (arr !== null) {
        zsetOracle.zpopAck(key, arr.length >= 2 ? arr[0] : null);
        sdk.reachable("zset_zpop_acked");
      } else if (r === null) {
        zsetOracle.zpopAmbiguous(key);
      }
    }
  });
}

async function opStreams(workerId: number): Promise<void> {
  const c = clients[workerId];
  const key = STREAM_KEYS[sdk.randomInt(STREAM_KEYS.length)];

  await locker.run(key, async () => {
    const action = sdk.randomInt(10);
    if (action < 5) {
      const seq = streamNextSeq.get(key) ?? 1;
      streamNextSeq.set(key, seq + 1);
      const id = `${seq}-0`;
      const fields: Record<string, string> = {
        w: String(workerId),
        payload: `p_${seq}_${"D".repeat(16 + sdk.randomInt(64))}`,
      };
      const r = await c.cmd(
        ["XADD", key, id, "w", fields.w, "payload", fields.payload],
        900
      );
      if (r?.kind === "bulk" && r.val === id) {
        streamOracle.xaddAck(key, id, fields);
        sdk.reachable("stream_xadd_acked");
      } else if (r === null) {
        streamOracle.xaddAmbiguous(key, id, fields);
      }
      await probeEncoding(c, key, "stream");
    } else if (action < 7) {
      // Consumer group XGROUP CREATE + XREADGROUP + XACK
      if (!streamGroupReady.has(key)) {
        const g = await c.cmd(["XGROUP", "CREATE", key, "g1", "0", "MKSTREAM"], 900);
        if (isOk(g) || (g?.kind === "error" && g.val.includes("BUSYGROUP"))) {
          streamGroupReady.add(key);
        }
      }
      if (streamGroupReady.has(key)) {
        const readR = await c.cmd(
          ["XREADGROUP", "GROUP", "g1", `c${workerId}`, "COUNT", "2", "STREAMS", key, ">"],
          900
        );
        if (readR?.kind === "array" && readR.val && readR.val.length > 0) {
          const streamBlock = readR.val[0];
          if (streamBlock.kind === "array" && streamBlock.val && streamBlock.val.length === 2) {
            const entries = parseStreamEntries(streamBlock.val[1]);
            if (entries && entries.length > 0) {
              const ids = entries.map((e) => e.id);
              const ackR = await c.cmd(["XACK", key, "g1", ...ids], 900);
              if (ackR?.kind === "int" && ackR.val === ids.length) {
                streamOracle.xackConfirmed(key, ids);
                sdk.reachable("stream_xack_acked");
              }
            }
          }
        }
      }
    } else if (action < 9) {
      const maxSeq = (streamNextSeq.get(key) ?? 1) - 1;
      if (maxSeq >= 1) {
        const victim = `${1 + sdk.randomInt(maxSeq)}-0`;
        const r = await c.cmd(["XDEL", key, victim], 900);
        if (r?.kind === "int") {
          streamOracle.xdelAck(key, victim);
          sdk.reachable("stream_xdel_acked");
        } else if (r === null) {
          streamOracle.xdelAmbiguous(key, victim);
        }
      }
    } else {
      const maxLen = 4 + sdk.randomInt(6);
      const r = await c.cmd(["XTRIM", key, "MAXLEN", String(maxLen)], 900);
      if (r?.kind === "int") {
        streamOracle.xtrimApplied(key, maxLen, false);
        sdk.reachable("stream_xtrim_acked");
      } else if (r === null) {
        streamOracle.xtrimApplied(key, maxLen, true);
      }
    }
  });
}

async function opTransfer(workerId: number): Promise<void> {
  const c = clients[workerId];
  const from = sdk.randomInt(ACCOUNT_COUNT) + 1;
  let to = sdk.randomInt(ACCOUNT_COUNT) + 1;
  if (to === from) to = (to % ACCOUNT_COUNT) + 1;
  const amt = sdk.randomInt(50) + 1;

  if (sdk.randomInt(2) === 0) {
    // Lua EVAL atomic transfer
    const r = await c.cmd(
      ["EVAL", TRANSFER_LUA, "2", `acct:${from}`, `acct:${to}`, String(amt)],
      900
    );
    if (r?.kind === "int") {
      sdk.reachable("transfer_lua_done");
    }
  } else {
    // WATCH + MULTI/EXEC optimistic atomic transfer
    const w = await c.cmd(["WATCH", `acct:${from}`], 700);
    if (!isOk(w)) {
      c.close();
      return;
    }
    const bal = asInt(await c.cmd(["GET", `acct:${from}`], 700));
    if (bal === null || bal < amt) {
      const uw = await c.cmd(["UNWATCH"], 500);
      if (!isOk(uw)) c.close();
      return;
    }
    const res = await c.pipeline(
      [
        ["MULTI"],
        ["DECRBY", `acct:${from}`, String(amt)],
        ["INCRBY", `acct:${to}`, String(amt)],
        ["EXEC"],
      ],
      900
    );
    const execReply = res?.[3];
    if (execReply?.kind === "array" && execReply.val !== null) {
      sdk.reachable("transfer_multi_done");
    } else if (execReply?.kind === "array" && execReply.val === null) {
      sdk.reachable("transfer_watch_aborted");
    }
  }
}

async function opPersistence(workerId: number): Promise<void> {
  const c = clients[workerId];
  if (sdk.randomInt(2) === 0) {
    const r = await c.cmd(["BGREWRITEAOF"], 900);
    if (r?.kind === "simple") sdk.reachable("bgrewriteaof_started");
  } else {
    const r = await c.cmd(["BGSAVE"], 900);
    if (r?.kind === "simple") sdk.reachable("bgsave_started");
  }
}

// ---------------------------------------------------------------------------
// Verification across all data structures + conservation of money
// ---------------------------------------------------------------------------

async function opVerify(workerId: number): Promise<void> {
  const c = clients[workerId];

  // 1. Conservation of money via atomic MGET
  const acctKeys = Array.from({ length: ACCOUNT_COUNT }, (_, i) => `acct:${i + 1}`);
  const mget = await c.cmd(["MGET", ...acctKeys], 900);
  if (mget?.kind === "array" && mget.val) {
    const vals = mget.val.map((item) => (item.kind === "bulk" ? item.val : null));
    const ok = await reportOracle(
      verifyAccountConservation(vals, ACCOUNT_COUNT, EXPECTED_TOTAL),
      "valkey_conservation_of_money"
    );
    if (ok) sdk.reachable("verify_money_ok");
  }

  // 2. Strings & deleted slots
  const sKeys = stringOracle.trackedKeys();
  if (sKeys.length > 0) {
    const sample = Math.min(4, sKeys.length);
    for (let i = 0; i < sample; i++) {
      const k = sKeys[sdk.randomInt(sKeys.length)];
      await locker.run(k, async () => {
        const r = await c.cmd(["GET", k], 900);
        if (r?.kind === "bulk") {
          const ok = await reportOracle(stringOracle.verify(k, r.val), "valkey_string_durable");
          if (ok) sdk.reachable("verify_string_ok");
        }
      });
    }
  }

  // 3. Monotonic counters
  const mKeys = monoOracle.trackedKeys();
  if (mKeys.length > 0) {
    const k = mKeys[sdk.randomInt(mKeys.length)];
    await locker.run(k, async () => {
      const r = await c.cmd(["GET", k], 900);
      if (r?.kind === "bulk") {
        await reportOracle(monoOracle.verify(k, r.val), "valkey_mono_no_rollback");
      }
    });
  }

  // 4. Hashes (including HEXPIRE/HPERSIST sibling integrity)
  const hKeys = hashOracle.trackedKeys();
  if (hKeys.length > 0) {
    const k = hKeys[sdk.randomInt(hKeys.length)];
    await locker.run(k, async () => {
      const rec = asHashRecord(await c.cmd(["HGETALL", k], 900));
      if (rec !== null) {
        const ok = await reportOracle(hashOracle.verify(k, rec), "valkey_hash_field_durable");
        if (ok) sdk.reachable("verify_hash_ok");
      }
    });
  }

  // 5. Lists
  const lKeys = listOracle.trackedKeys();
  if (lKeys.length > 0) {
    const k = lKeys[sdk.randomInt(lKeys.length)];
    await locker.run(k, async () => {
      await verifyListKeyLocked(c, k);
    });
  }

  // 6. Sets
  const setKeys = setOracle.trackedKeys();
  if (setKeys.length > 0) {
    const k = setKeys[sdk.randomInt(setKeys.length)];
    await locker.run(k, async () => {
      const members = asStringArray(await c.cmd(["SMEMBERS", k], 900));
      if (members !== null) {
        const ok = await reportOracle(setOracle.verify(k, members), "valkey_set_member_durable");
        if (ok) sdk.reachable("verify_set_ok");
      }
    });
  }

  // 7. Sorted Sets
  const zKeys = zsetOracle.trackedKeys();
  if (zKeys.length > 0) {
    const k = zKeys[sdk.randomInt(zKeys.length)];
    await locker.run(k, async () => {
      const arr = asStringArray(await c.cmd(["ZRANGE", k, "0", "-1", "WITHSCORES"], 900));
      if (arr !== null && arr.length % 2 === 0) {
        const entries: ZSetEntry[] = [];
        let valid = true;
        for (let i = 0; i < arr.length; i += 2) {
          const score = Number(arr[i + 1]);
          if (!Number.isFinite(score)) {
            valid = false;
            break;
          }
          entries.push({ member: arr[i], score });
        }
        if (valid) {
          const ok = await reportOracle(zsetOracle.verify(k, entries), "valkey_zset_member_durable");
          if (ok) sdk.reachable("verify_zset_ok");
        }
      }
    });
  }

  // 8. Streams + XPENDING
  const xKeys = streamOracle.trackedKeys();
  if (xKeys.length > 0) {
    const k = xKeys[sdk.randomInt(xKeys.length)];
    await locker.run(k, async () => {
      const entries = parseStreamEntries(await c.cmd(["XRANGE", k, "-", "+"], 900));
      if (entries !== null) {
        const ok = await reportOracle(
          streamOracle.verifyRange(k, entries),
          "valkey_stream_entry_durable"
        );
        if (ok) sdk.reachable("verify_stream_ok");
      }
      if (streamGroupReady.has(k)) {
        const pend = await c.cmd(["XPENDING", k, "g1", "-", "+", "50"], 900);
        if (pend?.kind === "array" && pend.val) {
          const ids: string[] = [];
          for (const row of pend.val) {
            if (row.kind === "array" && row.val && row.val[0]?.kind === "bulk" && row.val[0].val) {
              ids.push(row.val[0].val);
            }
          }
          await reportOracle(streamOracle.verifyPending(k, ids), "valkey_stream_xack_durable");
        }
      }
    });
  }
}

// ---------------------------------------------------------------------------
// Main startup & workload driver (swarm + libhegel + symbolic op guidance)
// ---------------------------------------------------------------------------

await waitForReady();
await initAccounts();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
const opGuide = sdk.createOpGuide();
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting Valkey full-DS ${prepared.engine} workload`);

const WORKLOAD_FEATURES = [
  "strings",
  "mono_incr",
  "hashes",
  "lists",
  "sets",
  "zsets",
  "streams",
  "transfers",
  "persistence",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

type OpName = WorkloadFeature | "verify";

function opHandler(name: OpName, workerId: number): () => Promise<void> {
  switch (name) {
    case "strings":
      return () => opStrings(workerId);
    case "mono_incr":
      return () => opMonoIncr(workerId);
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
    case "persistence":
      return () => opPersistence(workerId);
    case "verify":
      return () => opVerify(workerId);
  }
}

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  const baseWeights: Array<readonly [OpName, number]> = [];
  if (enabled.strings) baseWeights.push(["strings", 16]);
  if (enabled.mono_incr) baseWeights.push(["mono_incr", 10]);
  if (enabled.hashes) baseWeights.push(["hashes", 16]);
  if (enabled.lists) baseWeights.push(["lists", 14]);
  if (enabled.sets) baseWeights.push(["sets", 12]);
  if (enabled.zsets) baseWeights.push(["zsets", 12]);
  if (enabled.streams) baseWeights.push(["streams", 12]);
  if (enabled.transfers) baseWeights.push(["transfers", 10]);
  if (enabled.persistence) baseWeights.push(["persistence", 6]);
  baseWeights.push(["verify", 18]);

  const availableOps = baseWeights.map(([name]) => name);
  const weightedOps = sdk.applyOpWeights(
    baseWeights.map(([name, weight]) => [weight, name] as const)
  );

  while (true) {
    const guided = opGuide.nextOp(availableOps) as OpName | undefined;
    const op: OpName = guided ?? sdk.drawWeighted(weightedOps);
    await opHandler(op, workerId)();
    await Bun.sleep(sdk.randomInt(6) + 2);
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
    stepCount: 1200,
    initialState: () => ({ step: 0 }),
    rules: {
      strings: {
        weight: 3,
        apply: async (ctx, s) => {
          await opStrings(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      mono_incr: {
        weight: 2,
        apply: async (ctx, s) => {
          await opMonoIncr(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      hashes: {
        weight: 3,
        apply: async (ctx, s) => {
          await opHashes(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      lists: {
        weight: 3,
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
      persistence: {
        weight: 1,
        apply: async (ctx, s) => {
          await opPersistence(ctx.drawInt(1, WORKER_COUNT));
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
