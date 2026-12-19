import * as net from "node:net";
import * as sdk from "@jakubsokolowski/savescum";

const HOST = process.env.VALKEY_HOST ?? "valkey";
const PORT = Number(process.env.VALKEY_PORT ?? "6379");
const WORKER_COUNT = 3;
const ACCOUNT_COUNT = 10;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL = ACCOUNT_COUNT * INITIAL_BALANCE;

type RespValue =
  | { kind: "simple"; val: string }
  | { kind: "error"; val: string }
  | { kind: "int"; val: number }
  | { kind: "bulk"; val: string | null }
  | { kind: "array"; val: RespValue[] | null };

function encodeResp(args: string[]): Buffer {
  const parts: Buffer[] = [Buffer.from(`*${args.length}\r\n`, "utf8")];
  for (const a of args) {
    const b = Buffer.from(a, "utf8");
    parts.push(Buffer.from(`$${b.length}\r\n`, "utf8"), b, Buffer.from("\r\n", "utf8"));
  }
  return Buffer.concat(parts);
}

function parseResp(buf: Buffer, offset = 0): { value: RespValue; next: number } | null {
  if (offset >= buf.length) return null;
  const prefix = String.fromCharCode(buf[offset]);
  const crlf = buf.indexOf("\r\n", offset + 1);
  if (crlf === -1) return null;
  const line = buf.subarray(offset + 1, crlf).toString("utf8");

  if (prefix === "+") return { value: { kind: "simple", val: line }, next: crlf + 2 };
  if (prefix === "-") return { value: { kind: "error", val: line }, next: crlf + 2 };
  if (prefix === ":") return { value: { kind: "int", val: Number(line) }, next: crlf + 2 };
  if (prefix === "$") {
    const len = Number(line);
    if (len === -1) return { value: { kind: "bulk", val: null }, next: crlf + 2 };
    const end = crlf + 2 + len + 2;
    if (buf.length < end) return null;
    const val = buf.subarray(crlf + 2, crlf + 2 + len).toString("utf8");
    return { value: { kind: "bulk", val }, next: end };
  }
  if (prefix === "*") {
    const count = Number(line);
    if (count === -1) return { value: { kind: "array", val: null }, next: crlf + 2 };
    const items: RespValue[] = [];
    let cur = crlf + 2;
    for (let i = 0; i < count; i++) {
      const item = parseResp(buf, cur);
      if (!item) return null;
      items.push(item.value);
      cur = item.next;
    }
    return { value: { kind: "array", val: items }, next: cur };
  }
  return null;
}

class RespClient {
  private sock: net.Socket | null = null;
  private buf: Buffer = Buffer.alloc(0);
  private busy = false;

  private close(): void {
    if (this.sock) {
      try {
        this.sock.destroy();
      } catch {
        // ignore
      }
      this.sock = null;
    }
    this.buf = Buffer.alloc(0);
  }

  private async connect(timeoutMs = 500): Promise<boolean> {
    if (this.sock && !this.sock.destroyed) return true;
    return new Promise<boolean>((resolve) => {
      let done = false;
      const finish = (ok: boolean) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        if (!ok) this.close();
        resolve(ok);
      };
      const timer = setTimeout(() => finish(false), timeoutMs);
      const sock = net.createConnection({ host: HOST, port: PORT });
      this.sock = sock;
      this.buf = Buffer.alloc(0);
      sock.once("connect", () => finish(true));
      sock.once("error", () => finish(false));
    });
  }

  async cmd(args: string[], timeoutMs = 800): Promise<RespValue | null> {
    while (this.busy) {
      await Bun.sleep(2);
    }
    this.busy = true;
    try {
      const ok = await this.connect(Math.min(timeoutMs, 400));
      if (!ok || !this.sock || this.sock.destroyed) return null;

      return await new Promise<RespValue | null>((resolve) => {
        let done = false;
        const sock = this.sock!;
        const finish = (val: RespValue | null, killSock = false) => {
          if (done) return;
          done = true;
          clearTimeout(timer);
          sock.off("data", onData);
          sock.off("error", onErr);
          sock.off("close", onClose);
          if (killSock) this.close();
          resolve(val);
        };
        const onData = (chunk: Buffer) => {
          this.buf = Buffer.concat([this.buf, chunk]);
          const parsed = parseResp(this.buf, 0);
          if (parsed) {
            this.buf = this.buf.subarray(parsed.next);
            finish(parsed.value, false);
          }
        };
        const onErr = () => finish(null, true);
        const onClose = () => finish(null, true);
        const timer = setTimeout(() => finish(null, true), timeoutMs);

        sock.on("data", onData);
        sock.once("error", onErr);
        sock.once("close", onClose);
        try {
          sock.write(encodeResp(args));
        } catch {
          finish(null, true);
        }
      });
    } finally {
      this.busy = false;
    }
  }
}

const clients = Array.from({ length: WORKER_COUNT + 1 }, () => new RespClient());

async function waitForReady(): Promise<void> {
  console.log(`driver: waiting for Valkey at ${HOST}:${PORT}`);
  for (let attempt = 1; attempt <= 300; attempt++) {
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
    if (!r || r.kind !== "simple" || r.val !== "OK") {
      throw new Error(`failed to init acct:${i}`);
    }
  }
  console.log("driver: initialized 10 Valkey accounts");
}

await waitForReady();
await initAccounts();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting Valkey AOF ${prepared.engine} workload`);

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

// Confirmed append-only keys
const ackedKeys = new Map<string, string>();
let nextKeyId = 1;

// Clean per-worker monotonic counters
interface MonoTracker {
  key: string;
  ackedVal: number;
  clean: boolean;
}
let nextMonoId = 1;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  key: `mono:${nextMonoId++}`,
  ackedVal: 0,
  clean: true,
}));
const allAckedMono = new Map<string, { ackedVal: number; clean: boolean }>();

// Clean create-once, delete-once slots
let nextSlotId = 1;
const liveSlots: string[] = [];
const deletedSlots = new Set<string>();

async function opSetDurable(workerId: number): Promise<void> {
  const id = nextKeyId++;
  const key = `k:${id}`;
  const unit = `v_${id}_w${workerId}_${sdk.randomU32().toString(16)}_`;
  const val = unit.repeat(8 + sdk.randomInt(64)); // 256B - 2KB to trigger frequent AOF rewrites
  const r = await clients[workerId].cmd(["SET", key, val], 900);
  if (r?.kind === "simple" && r.val === "OK") {
    ackedKeys.set(key, val);
    sdk.reachable("set_acked");
    sdk.explore("acked_keys", String(Math.min(50, ackedKeys.size)));
  } else {
    sdk.reachable("set_failed");
  }
}

async function opMonoIncr(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  const r = await clients[workerId].cmd(["INCR", tracker.key], 900);
  if (r?.kind === "int") {
    if (tracker.clean) {
      const ok = r.val === tracker.ackedVal + 1;
      sdk.always(
        "valkey_mono_incr_exact",
        ok,
        `key=${tracker.key}_got=${r.val}_exp=${tracker.ackedVal + 1}`
      );
      if (!ok) {
        console.error(
          `DEFECT valkey_mono_incr_exact key=${tracker.key} got=${r.val} exp=${tracker.ackedVal + 1}`
        );
        await sdk.flush();
      }
    }
    tracker.ackedVal = r.val;
    allAckedMono.set(tracker.key, { ackedVal: r.val, clean: tracker.clean });
    sdk.reachable("mono_incr_acked");
  } else {
    const existing = allAckedMono.get(tracker.key);
    if (existing) existing.clean = false;
    workerMono[workerId] = {
      key: `mono:${nextMonoId++}`,
      ackedVal: 0,
      clean: true,
    };
    sdk.reachable("mono_incr_failed");
  }
}

async function opTransfer(workerId: number): Promise<void> {
  const from = sdk.randomInt(ACCOUNT_COUNT) + 1;
  let to = sdk.randomInt(ACCOUNT_COUNT) + 1;
  if (to === from) to = (to % ACCOUNT_COUNT) + 1;
  const amt = sdk.randomInt(50) + 1;
  const r = await clients[workerId].cmd(
    ["EVAL", TRANSFER_LUA, "2", `acct:${from}`, `acct:${to}`, String(amt)],
    900
  );
  if (r?.kind === "int") {
    sdk.reachable("transfer_done");
  }
}

async function opSlotLifecycle(workerId: number): Promise<void> {
  const shouldDelete = liveSlots.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDelete) {
    const key = `slot:${nextSlotId++}`;
    const r = await clients[workerId].cmd(["SET", key, "S".repeat(512)], 900);
    if (r?.kind === "simple" && r.val === "OK") {
      liveSlots.push(key);
      sdk.reachable("slot_created");
    }
  } else {
    const idx = sdk.randomInt(liveSlots.length);
    const key = liveSlots[idx];
    liveSlots.splice(idx, 1);
    const r = await clients[workerId].cmd(["DEL", key], 900);
    if (r?.kind === "int" && r.val === 1) {
      deletedSlots.add(key);
      sdk.reachable("slot_deleted");
    }
  }
}

async function opBgRewriteAof(workerId: number): Promise<void> {
  const r = await clients[workerId].cmd(["BGREWRITEAOF"], 900);
  if (r?.kind === "simple") {
    sdk.reachable("bgrewriteaof_started");
  }
}

async function opVerify(workerId: number): Promise<void> {
  const c = clients[workerId];

  // 1. Conservation of money via atomic MGET
  const acctKeys = Array.from({ length: ACCOUNT_COUNT }, (_, i) => `acct:${i + 1}`);
  const mget = await c.cmd(["MGET", ...acctKeys], 900);
  if (mget?.kind === "array" && mget.val && mget.val.length === ACCOUNT_COUNT) {
    let total = 0;
    let minBal = Infinity;
    let allPresent = true;
    for (const item of mget.val) {
      if (item.kind !== "bulk" || item.val === null) {
        allPresent = false;
        break;
      }
      const v = Number(item.val);
      total += v;
      if (v < minBal) minBal = v;
    }
    const ok = allPresent && total === EXPECTED_TOTAL && minBal >= 0;
    sdk.always(
      "valkey_conservation_of_money",
      ok,
      `all=${allPresent}_total=${total}_min=${minBal}`
    );
    if (!ok) {
      console.error(
        `DEFECT valkey_conservation_of_money all=${allPresent} total=${total} min=${minBal}`
      );
      await sdk.flush();
    } else {
      sdk.reachable("verify_money_ok");
    }
  }

  // 2. Verify acked durable keys exist & match exact value
  if (ackedKeys.size > 0) {
    const keys = Array.from(ackedKeys.keys());
    const sampleCount = Math.min(8, keys.length);
    for (let i = 0; i < sampleCount; i++) {
      const k = keys[sdk.randomInt(keys.length)];
      const exp = ackedKeys.get(k)!;
      const r = await c.cmd(["GET", k], 900);
      if (r?.kind === "bulk") {
        const exists = r.val !== null;
        sdk.always("valkey_acked_key_durable", exists, `key=${k}`);
        if (!exists) {
          console.error(`DEFECT valkey_acked_key_durable key=${k} missing (nil)!`);
          await sdk.flush();
        } else {
          const intact = r.val === exp;
          sdk.always(
            "valkey_key_value_intact",
            intact,
            `key=${k}_gotLen=${r.val.length}_expLen=${exp.length}`
          );
          if (!intact) {
            console.error(
              `DEFECT valkey_key_value_intact key=${k} gotLen=${r.val.length} expLen=${exp.length}`
            );
            await sdk.flush();
          }
        }
      }
    }
  }

  // 3. Verify clean monotonic keys never vanish or roll back
  if (allAckedMono.size > 0) {
    const keys = Array.from(allAckedMono.keys());
    const k = keys[sdk.randomInt(keys.length)];
    const exp = allAckedMono.get(k)!;
    const r = await c.cmd(["GET", k], 900);
    if (r?.kind === "bulk") {
      const exists = r.val !== null;
      sdk.always("valkey_mono_never_vanishes", exists, `key=${k}`);
      if (!exists) {
        console.error(`DEFECT valkey_mono_never_vanishes key=${k} missing!`);
        await sdk.flush();
      } else if (exp.clean) {
        const got = Number(r.val);
        const ok = got >= exp.ackedVal;
        sdk.always("valkey_mono_no_rollback", ok, `key=${k}_got=${got}_exp=${exp.ackedVal}`);
        if (!ok) {
          console.error(`DEFECT valkey_mono_no_rollback key=${k} got=${got} < exp=${exp.ackedVal}`);
          await sdk.flush();
        }
      }
    }
  }

  // 4. Verify deleted clean slots never resurrect
  if (deletedSlots.size > 0) {
    const keys = Array.from(deletedSlots);
    const k = keys[sdk.randomInt(keys.length)];
    const r = await c.cmd(["GET", k], 900);
    if (r?.kind === "bulk") {
      const ok = r.val === null;
      sdk.always("valkey_delete_stays_deleted", ok, `key=${k}`);
      if (!ok) {
        console.error(`DEFECT valkey_delete_stays_deleted key=${k} resurrected!`);
        await sdk.flush();
      }
    }
  }
}

const WORKLOAD_FEATURES = [
  "durable_set",
  "mono_incr",
  "transfers",
  "slot_lifecycle",
  "bgrewriteaof",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.durable_set) weighted.push([32, () => opSetDurable(workerId)]);
    if (enabled.mono_incr) weighted.push([20, () => opMonoIncr(workerId)]);
    if (enabled.transfers) weighted.push([16, () => opTransfer(workerId)]);
    if (enabled.slot_lifecycle) weighted.push([10, () => opSlotLifecycle(workerId)]);
    if (enabled.bgrewriteaof) weighted.push([6, () => opBgRewriteAof(workerId)]);
    weighted.push([16, () => opVerify(workerId)]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(8) + 2);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    durable_set: true,
    mono_incr: true,
    transfers: true,
    slot_lifecycle: true,
    bgrewriteaof: true,
  };
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      durable_set: {
        weight: 3,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opSetDurable(w);
          s.step += 1;
        },
      },
      mono_incr: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opMonoIncr(w);
          s.step += 1;
        },
      },
      transfers: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opTransfer(w);
          s.step += 1;
        },
      },
      slot_lifecycle: {
        weight: 1,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opSlotLifecycle(w);
          s.step += 1;
        },
      },
      bgrewriteaof: {
        weight: 1,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opBgRewriteAof(w);
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async (ctx) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opVerify(w);
        },
      },
    },
  });
}
