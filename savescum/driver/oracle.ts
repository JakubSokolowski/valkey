/**
 * Pure, zero-dependency shadow-state oracle for Valkey data structures.
 *
 * Tracks indeterminate (ambiguous) outcomes per `docs/driver-oracles.md` Rule 1:
 * whenever a mutating command times out or disconnects without a reply, both
 * the pre-operation and post-operation states are recorded as valid until a
 * subsequent read observes the server's actual state and resolves the entry.
 *
 * Callers must serialize mutations and verifications on any given key (for
 * example via per-key ownership or a per-key lock) so an in-flight write does
 * not race with a verification read on the same key.
 */

export interface OracleViolation {
  assertionId: string;
  detail: string;
}

export interface OracleCheckResult {
  ok: boolean;
  violations: OracleViolation[];
}

function okResult(): OracleCheckResult {
  return { ok: true, violations: [] };
}

function failResult(assertionId: string, detail: string): OracleCheckResult {
  return { ok: false, violations: [{ assertionId, detail }] };
}

// ---------------------------------------------------------------------------
// 1. String & Slot shadow state (write, overwrite, append, delete)
// ---------------------------------------------------------------------------

export interface StringEntry {
  possible: Set<string | null>;
}

export class StringOracle {
  private readonly keys = new Map<string, StringEntry>();

  private getOrCreate(key: string): StringEntry {
    let entry = this.keys.get(key);
    if (!entry) {
      entry = { possible: new Set<string | null>([null]) };
      this.keys.set(key, entry);
    }
    return entry;
  }

  public trackedKeys(): string[] {
    return Array.from(this.keys.keys());
  }

  public size(): number {
    return this.keys.size;
  }

  public setAck(key: string, val: string): void {
    this.keys.set(key, { possible: new Set<string | null>([val]) });
  }

  public setAmbiguous(key: string, val: string): void {
    const entry = this.getOrCreate(key);
    entry.possible.add(val);
  }

  public appendAck(key: string, suffix: string): void {
    const entry = this.getOrCreate(key);
    const next = new Set<string | null>();
    for (const prev of entry.possible) {
      next.add((prev ?? "") + suffix);
    }
    entry.possible = next;
  }

  public appendAmbiguous(key: string, suffix: string): void {
    const entry = this.getOrCreate(key);
    const additions: string[] = [];
    for (const prev of entry.possible) {
      additions.push((prev ?? "") + suffix);
    }
    for (const v of additions) entry.possible.add(v);
  }

  public delAck(key: string): void {
    this.keys.set(key, { possible: new Set<string | null>([null]) });
  }

  public delAmbiguous(key: string): void {
    const entry = this.getOrCreate(key);
    entry.possible.add(null);
  }

  public verify(key: string, observed: string | null): OracleCheckResult {
    const entry = this.keys.get(key);
    if (!entry) return okResult();

    if (entry.possible.has(observed)) {
      entry.possible = new Set<string | null>([observed]);
      return okResult();
    }

    if (observed === null && !entry.possible.has(null)) {
      return failResult("valkey_string_durable", `key=${key}_missing_nil`);
    }
    if (observed !== null && entry.possible.size === 1 && entry.possible.has(null)) {
      return failResult("valkey_delete_stays_deleted", `key=${key}_resurrected`);
    }
    const sampleExp = Array.from(entry.possible)[0];
    return failResult(
      "valkey_string_value_intact",
      `key=${key}_gotLen=${observed?.length ?? -1}_expLen=${sampleExp?.length ?? -1}`
    );
  }
}

// ---------------------------------------------------------------------------
// 2. Monotonic Counter shadow state
// ---------------------------------------------------------------------------

export interface MonoState {
  minVal: number;
  maxVal: number;
}

export class MonoOracle {
  private readonly keys = new Map<string, MonoState>();

  public trackedKeys(): string[] {
    return Array.from(this.keys.keys());
  }

  private getOrCreate(key: string): MonoState {
    let s = this.keys.get(key);
    if (!s) {
      s = { minVal: 0, maxVal: 0 };
      this.keys.set(key, s);
    }
    return s;
  }

  public incrAck(key: string, returnedVal: number, delta = 1): OracleCheckResult {
    const s = this.getOrCreate(key);
    const minExp = s.minVal + delta;
    const maxExp = s.maxVal + delta;
    const ok = returnedVal >= minExp && returnedVal <= maxExp;
    s.minVal = returnedVal;
    s.maxVal = returnedVal;
    if (!ok) {
      return failResult(
        "valkey_mono_incr_exact",
        `key=${key}_got=${returnedVal}_expRange=${minExp}..${maxExp}`
      );
    }
    return okResult();
  }

  public incrAmbiguous(key: string, delta = 1): void {
    const s = this.getOrCreate(key);
    s.maxVal += delta;
  }

  public verify(key: string, observed: string | null): OracleCheckResult {
    const s = this.keys.get(key);
    if (!s) return okResult();

    if (observed === null) {
      if (s.minVal > 0) {
        return failResult("valkey_mono_never_vanishes", `key=${key}_min=${s.minVal}`);
      }
      s.maxVal = 0;
      return okResult();
    }

    const got = Number(observed);
    if (!Number.isFinite(got) || got < s.minVal || got > s.maxVal) {
      return failResult(
        "valkey_mono_no_rollback",
        `key=${key}_got=${observed}_expRange=${s.minVal}..${s.maxVal}`
      );
    }
    s.minVal = got;
    s.maxVal = got;
    return okResult();
  }
}

// ---------------------------------------------------------------------------
// 3. Hash shadow state (listpack <-> hashtable + Valkey 9 HEXPIRE/HPERSIST)
// ---------------------------------------------------------------------------

export interface HashFieldEntry {
  possible: Set<string | null>;
  /** True while field has an active or ambiguous HEXPIRE TTL. */
  hasTtl: boolean;
}

export class HashOracle {
  private readonly hashes = new Map<string, Map<string, HashFieldEntry>>();

  public trackedKeys(): string[] {
    return Array.from(this.hashes.keys());
  }

  private getHash(key: string): Map<string, HashFieldEntry> {
    let h = this.hashes.get(key);
    if (!h) {
      h = new Map<string, HashFieldEntry>();
      this.hashes.set(key, h);
    }
    return h;
  }

  private getField(key: string, field: string): HashFieldEntry {
    const h = this.getHash(key);
    let f = h.get(field);
    if (!f) {
      f = { possible: new Set<string | null>([null]), hasTtl: false };
      h.set(field, f);
    }
    return f;
  }

  public hsetAck(key: string, pairs: ReadonlyArray<readonly [string, string]>): void {
    const h = this.getHash(key);
    for (const [field, val] of pairs) {
      const prev = h.get(field);
      // HSET overwrites value; Valkey preserves existing field TTL on HSET overwrite.
      h.set(field, {
        possible: prev?.hasTtl ? new Set<string | null>([val, null]) : new Set<string | null>([val]),
        hasTtl: prev?.hasTtl ?? false,
      });
    }
  }

  public hsetAmbiguous(key: string, pairs: ReadonlyArray<readonly [string, string]>): void {
    for (const [field, val] of pairs) {
      const f = this.getField(key, field);
      f.possible.add(val);
    }
  }

  public hdelAck(key: string, fields: ReadonlyArray<string>): void {
    const h = this.getHash(key);
    for (const field of fields) {
      h.set(field, { possible: new Set<string | null>([null]), hasTtl: false });
    }
  }

  public hdelAmbiguous(key: string, fields: ReadonlyArray<string>): void {
    for (const field of fields) {
      const f = this.getField(key, field);
      f.possible.add(null);
    }
  }

  public hincrbyAck(key: string, field: string, returnedVal: number): void {
    const prev = this.getHash(key).get(field);
    const valStr = String(returnedVal);
    this.getHash(key).set(field, {
      possible: prev?.hasTtl
        ? new Set<string | null>([valStr, null])
        : new Set<string | null>([valStr]),
      hasTtl: prev?.hasTtl ?? false,
    });
  }

  public hincrbyAmbiguous(key: string, field: string, delta: number): void {
    const f = this.getField(key, field);
    const additions: string[] = [];
    for (const prev of f.possible) {
      const base = prev === null ? 0 : Number(prev);
      if (Number.isFinite(base)) {
        additions.push(String(base + delta));
      }
    }
    for (const v of additions) f.possible.add(v);
  }

  /**
   * Mark field as having an active TTL (HEXPIRE / HSETEX). Under clock jumps,
   * the field may legitimately expire at any point, so null becomes possible,
   * while any non-null value must still match what was written.
   */
  public hexpireApplied(key: string, field: string): void {
    const f = this.getField(key, field);
    f.hasTtl = true;
    f.possible.add(null);
  }

  /**
   * HPERSIST returned 1 (TTL was removed while field existed) -> field is now
   * durable again and cannot vanish!
   */
  public hpersistAck(key: string, field: string, code: number): void {
    const f = this.getHash(key).get(field);
    if (!f) return;
    if (code === 1) {
      f.hasTtl = false;
      f.possible.delete(null);
    } else if (code === -2) {
      f.hasTtl = false;
      f.possible = new Set<string | null>([null]);
    }
  }

  public verify(key: string, observed: Record<string, string>): OracleCheckResult {
    const h = this.hashes.get(key);
    if (!h) return okResult();

    const violations: OracleViolation[] = [];

    // Check every observed field is tracked and has a valid value.
    for (const [field, val] of Object.entries(observed)) {
      const f = h.get(field);
      if (!f) {
        violations.push({
          assertionId: "valkey_hash_no_phantom_field",
          detail: `key=${key}_field=${field}`,
        });
        continue;
      }
      if (!f.possible.has(val)) {
        violations.push({
          assertionId: "valkey_hash_field_intact",
          detail: `key=${key}_field=${field}_gotLen=${val.length}`,
        });
      } else {
        f.possible = f.hasTtl
          ? new Set<string | null>([val, null])
          : new Set<string | null>([val]);
      }
    }

    // Check every tracked field not in observed was allowed to be absent.
    for (const [field, f] of h.entries()) {
      if (Object.prototype.hasOwnProperty.call(observed, field)) continue;
      if (!f.possible.has(null)) {
        violations.push({
          assertionId: "valkey_hash_field_durable",
          detail: `key=${key}_field=${field}_missing`,
        });
      } else if (!f.hasTtl) {
        // Only resolve non-TTL fields to permanently absent: Valkey's HGETALL skips
        // expired volatile fields without deleting them, so a backward clock jump
        // can make an un-purged HEXPIRE field visible again with its written value.
        f.possible = new Set<string | null>([null]);
      }
    }

    return { ok: violations.length === 0, violations };
  }
}

// ---------------------------------------------------------------------------
// 4. List shadow state (listpack <-> quicklist + LZF compression)
// ---------------------------------------------------------------------------

const MAX_LIST_BRANCHES = 16;

function listEqual(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function dedupeLists(lists: string[][]): string[][] {
  const out: string[][] = [];
  for (const cand of lists) {
    if (!out.some((existing) => listEqual(existing, cand))) {
      out.push(cand);
    }
  }
  return out;
}

export class ListOracle {
  private readonly lists = new Map<string, string[][]>();

  public trackedKeys(): string[] {
    return Array.from(this.lists.keys());
  }

  public isAmbiguousCapNear(key: string): boolean {
    const states = this.lists.get(key);
    return states !== undefined && states.length >= MAX_LIST_BRANCHES / 2;
  }

  private getStates(key: string): string[][] {
    let states = this.lists.get(key);
    if (!states) {
      states = [[]];
      this.lists.set(key, states);
    }
    return states;
  }

  private applyOp(
    key: string,
    ambiguous: boolean,
    transform: (s: string[]) => string[]
  ): void {
    const states = this.getStates(key);
    const next: string[][] = [];
    for (const s of states) {
      if (ambiguous) next.push([...s]);
      next.push(transform(s));
    }
    const deduped = dedupeLists(next);
    this.lists.set(key, deduped.slice(0, MAX_LIST_BRANCHES));
  }

  public lpush(key: string, val: string, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => [val, ...s]);
  }

  public rpush(key: string, val: string, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => [...s, val]);
  }

  public lpop(key: string, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => (s.length > 0 ? s.slice(1) : []));
  }

  public rpop(key: string, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => (s.length > 0 ? s.slice(0, -1) : []));
  }

  public lset(key: string, index: number, val: string, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => {
      const idx = index < 0 ? s.length + index : index;
      if (idx < 0 || idx >= s.length) return [...s];
      const copy = [...s];
      copy[idx] = val;
      return copy;
    });
  }

  public ltrim(key: string, start: number, stop: number, ambiguous: boolean): void {
    this.applyOp(key, ambiguous, (s) => {
      const len = s.length;
      if (len === 0) return [];
      let a = start < 0 ? len + start : start;
      let b = stop < 0 ? len + stop : stop;
      if (a < 0) a = 0;
      if (b >= len) b = len - 1;
      if (a > b || a >= len) return [];
      return s.slice(a, b + 1);
    });
  }

  public verify(key: string, observed: string[]): OracleCheckResult {
    const states = this.lists.get(key);
    if (!states) return okResult();

    const matched = states.some((cand) => listEqual(cand, observed));
    if (matched) {
      this.lists.set(key, [[...observed]]);
      return okResult();
    }
    const sample = states[0] ?? [];
    return failResult(
      "valkey_list_state_intact",
      `key=${key}_gotLen=${observed.length}_expLen=${sample.length}_branches=${states.length}`
    );
  }
}

// ---------------------------------------------------------------------------
// 5. Set shadow state (intset <-> listpack <-> hashtable)
// ---------------------------------------------------------------------------

export class SetOracle {
  private readonly sets = new Map<string, Map<string, Set<boolean>>>();

  public trackedKeys(): string[] {
    return Array.from(this.sets.keys());
  }

  private getSet(key: string): Map<string, Set<boolean>> {
    let s = this.sets.get(key);
    if (!s) {
      s = new Map<string, Set<boolean>>();
      this.sets.set(key, s);
    }
    return s;
  }

  private getMember(key: string, member: string): Set<boolean> {
    const s = this.getSet(key);
    let p = s.get(member);
    if (!p) {
      p = new Set<boolean>([false]);
      s.set(member, p);
    }
    return p;
  }

  public saddAck(key: string, members: ReadonlyArray<string>): void {
    const s = this.getSet(key);
    for (const m of members) s.set(m, new Set<boolean>([true]));
  }

  public saddAmbiguous(key: string, members: ReadonlyArray<string>): void {
    for (const m of members) this.getMember(key, m).add(true);
  }

  public sremAck(key: string, members: ReadonlyArray<string>): void {
    const s = this.getSet(key);
    for (const m of members) s.set(m, new Set<boolean>([false]));
  }

  public sremAmbiguous(key: string, members: ReadonlyArray<string>): void {
    for (const m of members) this.getMember(key, m).add(false);
  }

  public spopAck(key: string, popped: string | null): void {
    if (popped !== null) {
      this.getSet(key).set(popped, new Set<boolean>([false]));
    }
  }

  public spopAmbiguous(key: string): void {
    // Any currently-present member could have been popped.
    const s = this.getSet(key);
    for (const p of s.values()) {
      if (p.has(true)) p.add(false);
    }
  }

  public verify(key: string, observed: ReadonlyArray<string>): OracleCheckResult {
    const s = this.sets.get(key);
    if (!s) return okResult();

    const obsSet = new Set<string>(observed);
    const violations: OracleViolation[] = [];

    if (obsSet.size !== observed.length) {
      violations.push({
        assertionId: "valkey_set_no_duplicates",
        detail: `key=${key}_raw=${observed.length}_uniq=${obsSet.size}`,
      });
    }

    for (const m of obsSet) {
      const p = s.get(m);
      if (!p || !p.has(true)) {
        violations.push({
          assertionId: "valkey_set_no_phantom_member",
          detail: `key=${key}_member=${m.slice(0, 24)}`,
        });
      }
    }

    for (const [m, p] of s.entries()) {
      const present = obsSet.has(m);
      if (!present && !p.has(false)) {
        violations.push({
          assertionId: "valkey_set_member_durable",
          detail: `key=${key}_member=${m.slice(0, 24)}_missing`,
        });
      } else if (p.has(present)) {
        s.set(m, new Set<boolean>([present]));
      }
    }

    return { ok: violations.length === 0, violations };
  }
}

// ---------------------------------------------------------------------------
// 6. Sorted Set shadow state (listpack <-> skiplist+dict)
// ---------------------------------------------------------------------------

export interface ZSetEntry {
  member: string;
  score: number;
}

export class ZSetOracle {
  private readonly zsets = new Map<string, Map<string, Set<number | null>>>();

  public trackedKeys(): string[] {
    return Array.from(this.zsets.keys());
  }

  private getZSet(key: string): Map<string, Set<number | null>> {
    let z = this.zsets.get(key);
    if (!z) {
      z = new Map<string, Set<number | null>>();
      this.zsets.set(key, z);
    }
    return z;
  }

  private getMember(key: string, member: string): Set<number | null> {
    const z = this.getZSet(key);
    let p = z.get(member);
    if (!p) {
      p = new Set<number | null>([null]);
      z.set(member, p);
    }
    return p;
  }

  public zaddAck(key: string, entries: ReadonlyArray<ZSetEntry>): void {
    const z = this.getZSet(key);
    for (const { member, score } of entries) {
      z.set(member, new Set<number | null>([score]));
    }
  }

  public zaddAmbiguous(key: string, entries: ReadonlyArray<ZSetEntry>): void {
    for (const { member, score } of entries) {
      this.getMember(key, member).add(score);
    }
  }

  public zincrbyAck(key: string, member: string, newScore: number): void {
    this.getZSet(key).set(member, new Set<number | null>([newScore]));
  }

  public zincrbyAmbiguous(key: string, member: string, delta: number): void {
    const p = this.getMember(key, member);
    const additions: number[] = [];
    for (const prev of p) {
      additions.push((prev ?? 0) + delta);
    }
    for (const s of additions) p.add(s);
  }

  public zremAck(key: string, members: ReadonlyArray<string>): void {
    const z = this.getZSet(key);
    for (const m of members) z.set(m, new Set<number | null>([null]));
  }

  public zremAmbiguous(key: string, members: ReadonlyArray<string>): void {
    for (const m of members) this.getMember(key, m).add(null);
  }

  public zpopAck(key: string, poppedMember: string | null): void {
    if (poppedMember !== null) {
      this.getZSet(key).set(poppedMember, new Set<number | null>([null]));
    }
  }

  public zpopAmbiguous(key: string): void {
    // Conservatively allow any currently-present member to have been popped.
    const z = this.getZSet(key);
    for (const p of z.values()) {
      for (const s of p) {
        if (s !== null) {
          p.add(null);
          break;
        }
      }
    }
  }

  public verify(key: string, observed: ReadonlyArray<ZSetEntry>): OracleCheckResult {
    const z = this.zsets.get(key);
    if (!z) return okResult();

    const violations: OracleViolation[] = [];

    // 1. Verify strict sorted-set ordering invariant (score asc, then member byte-lex asc)
    for (let i = 1; i < observed.length; i++) {
      const prev = observed[i - 1];
      const cur = observed[i];
      const outOfOrder =
        cur.score < prev.score ||
        (cur.score === prev.score &&
          Buffer.compare(Buffer.from(cur.member), Buffer.from(prev.member)) <= 0);
      if (outOfOrder) {
        violations.push({
          assertionId: "valkey_zset_order_valid",
          detail: `key=${key}_idx=${i}_prev=${prev.score}_cur=${cur.score}`,
        });
        break;
      }
    }

    const obsMap = new Map<string, number>();
    for (const e of observed) {
      obsMap.set(e.member, e.score);
      const p = z.get(e.member);
      if (!p || !p.has(e.score)) {
        violations.push({
          assertionId: "valkey_zset_score_intact",
          detail: `key=${key}_member=${e.member.slice(0, 24)}_got=${e.score}`,
        });
      } else {
        z.set(e.member, new Set<number | null>([e.score]));
      }
    }

    for (const [member, p] of z.entries()) {
      if (obsMap.has(member)) continue;
      if (!p.has(null)) {
        violations.push({
          assertionId: "valkey_zset_member_durable",
          detail: `key=${key}_member=${member.slice(0, 24)}_missing`,
        });
      } else {
        z.set(member, new Set<number | null>([null]));
      }
    }

    return { ok: violations.length === 0, violations };
  }
}

// ---------------------------------------------------------------------------
// 7. Stream shadow state (radix tree / listpack macro-nodes + consumer groups)
// ---------------------------------------------------------------------------

export interface TrackedStreamEntry {
  fields: Record<string, string>;
  possible: Set<boolean>;
}

export function compareStreamIds(a: string, b: string): number {
  const [aMs, aSeq] = a.split("-").map(Number);
  const [bMs, bSeq] = b.split("-").map(Number);
  if (aMs !== bMs) return aMs < bMs ? -1 : 1;
  if (aSeq !== bSeq) return aSeq < bSeq ? -1 : 1;
  return 0;
}

function recordsEqual(a: Record<string, string>, b: Record<string, string>): boolean {
  const ak = Object.keys(a);
  const bk = Object.keys(b);
  if (ak.length !== bk.length) return false;
  for (const k of ak) {
    if (a[k] !== b[k]) return false;
  }
  return true;
}

export class StreamOracle {
  private readonly streams = new Map<string, Map<string, TrackedStreamEntry>>();
  private readonly ackedPending = new Map<string, Set<string>>();

  public trackedKeys(): string[] {
    return Array.from(this.streams.keys());
  }

  private getStream(key: string): Map<string, TrackedStreamEntry> {
    let s = this.streams.get(key);
    if (!s) {
      s = new Map<string, TrackedStreamEntry>();
      this.streams.set(key, s);
    }
    return s;
  }

  public xaddAck(key: string, id: string, fields: Record<string, string>): void {
    this.getStream(key).set(id, { fields: { ...fields }, possible: new Set<boolean>([true]) });
  }

  public xaddAmbiguous(key: string, id: string, fields: Record<string, string>): void {
    this.getStream(key).set(id, {
      fields: { ...fields },
      possible: new Set<boolean>([false, true]),
    });
  }

  public xdelAck(key: string, id: string): void {
    const e = this.getStream(key).get(id);
    if (e) e.possible = new Set<boolean>([false]);
  }

  public xdelAmbiguous(key: string, id: string): void {
    const e = this.getStream(key).get(id);
    if (e) e.possible.add(false);
  }

  /**
   * XTRIM MAXLEN <maxLen>: keeps at most the newest `maxLen` live entries.
   * For exactness under ambiguous entries, any entry that *could* fall outside
   * the newest `maxLen` becomes allowed to be absent (`false`).
   */
  public xtrimApplied(key: string, maxLen: number, ambiguous: boolean): void {
    const s = this.getStream(key);
    const liveIds = Array.from(s.entries())
      .filter(([, e]) => e.possible.has(true))
      .map(([id]) => id)
      .sort(compareStreamIds);
    const definiteIds = Array.from(s.entries())
      .filter(([, e]) => e.possible.has(true) && !e.possible.has(false))
      .map(([id]) => id)
      .sort(compareStreamIds);

    // Entries strictly older than the newest `maxLen` definite entries are definitely trimmed
    // if the XTRIM was acknowledged.
    const cutoffDefinite =
      !ambiguous && definiteIds.length > maxLen
        ? definiteIds[definiteIds.length - maxLen]
        : null;
    // Entries older than the newest `maxLen` possibly-live entries might have been trimmed.
    const cutoffMaybe =
      liveIds.length > maxLen ? liveIds[liveIds.length - maxLen] : null;

    for (const [id, entry] of s.entries()) {
      if (cutoffDefinite !== null && compareStreamIds(id, cutoffDefinite) < 0) {
        entry.possible = new Set<boolean>([false]);
      } else if (cutoffMaybe !== null && compareStreamIds(id, cutoffMaybe) < 0) {
        entry.possible.add(false);
      }
    }
  }

  public xackConfirmed(key: string, ids: ReadonlyArray<string>): void {
    let set = this.ackedPending.get(key);
    if (!set) {
      set = new Set<string>();
      this.ackedPending.set(key, set);
    }
    for (const id of ids) set.add(id);
  }

  public verifyRange(
    key: string,
    observed: ReadonlyArray<{ id: string; fields: Record<string, string> }>
  ): OracleCheckResult {
    const s = this.streams.get(key);
    if (!s) return okResult();

    const violations: OracleViolation[] = [];

    for (let i = 1; i < observed.length; i++) {
      if (compareStreamIds(observed[i - 1].id, observed[i].id) >= 0) {
        violations.push({
          assertionId: "valkey_stream_order_valid",
          detail: `key=${key}_prev=${observed[i - 1].id}_cur=${observed[i].id}`,
        });
        break;
      }
    }

    const obsMap = new Map<string, Record<string, string>>();
    for (const item of observed) {
      obsMap.set(item.id, item.fields);
      const tracked = s.get(item.id);
      if (!tracked || !tracked.possible.has(true)) {
        violations.push({
          assertionId: "valkey_stream_no_phantom_entry",
          detail: `key=${key}_id=${item.id}`,
        });
      } else if (!recordsEqual(tracked.fields, item.fields)) {
        violations.push({
          assertionId: "valkey_stream_entry_intact",
          detail: `key=${key}_id=${item.id}_fields_mismatch`,
        });
      } else {
        tracked.possible = new Set<boolean>([true]);
      }
    }

    for (const [id, tracked] of s.entries()) {
      if (obsMap.has(id)) continue;
      if (!tracked.possible.has(false)) {
        violations.push({
          assertionId: "valkey_stream_entry_durable",
          detail: `key=${key}_id=${id}_missing`,
        });
      } else {
        tracked.possible = new Set<boolean>([false]);
      }
    }

    return { ok: violations.length === 0, violations };
  }

  public verifyPending(key: string, pendingIds: ReadonlyArray<string>): OracleCheckResult {
    const acked = this.ackedPending.get(key);
    if (!acked) return okResult();
    for (const id of pendingIds) {
      if (acked.has(id)) {
        return failResult("valkey_stream_xack_durable", `key=${key}_id=${id}_still_pending`);
      }
    }
    return okResult();
  }
}

// ---------------------------------------------------------------------------
// 8. Account conservation check (shared by Lua EVAL and MULTI/EXEC transfers)
// ---------------------------------------------------------------------------

export function verifyAccountConservation(
  balances: ReadonlyArray<string | null>,
  expectedCount: number,
  expectedTotal: number
): OracleCheckResult {
  if (balances.length !== expectedCount) {
    return failResult(
      "valkey_conservation_of_money",
      `count=${balances.length}_exp=${expectedCount}`
    );
  }
  let total = 0;
  let minBal = Infinity;
  for (const raw of balances) {
    if (raw === null) {
      return failResult("valkey_conservation_of_money", "all=false_missing_account");
    }
    const v = Number(raw);
    if (!Number.isFinite(v)) {
      return failResult("valkey_conservation_of_money", `nan=${raw}`);
    }
    total += v;
    if (v < minBal) minBal = v;
  }
  if (total !== expectedTotal || minBal < 0) {
    return failResult(
      "valkey_conservation_of_money",
      `all=true_total=${total}_exp=${expectedTotal}_min=${minBal}`
    );
  }
  return okResult();
}
