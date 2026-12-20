/**
 * Pure, zero-dependency distributed replication & Sentinel HA oracle.
 *
 * Follows `docs/driver-oracles.md`:
 * - Rule 2: Postpones verdicts when Sentinel quorum or peer telemetry is missing.
 * - Rule 3: Brackets replica convergence reads with primary replid + offset checks
 *   under caller-held per-key locks so concurrent writers cannot produce false mismatches.
 * - Rule 6: Matches Valkey's actual durability contract (`WAITAOF 1 2` = fsynced on
 *   primary AND both replicas) rather than assuming un-replicated async writes survive failover.
 */

import type { OracleCheckResult, OracleViolation } from "./oracle";

export interface SentinelMasterView {
  sentinel: string;
  masterHost: string;
  masterPort: number;
  configEpoch: number;
  /** True when Sentinel `flags` contains `failover_in_progress` (before +switch-master swaps addr). */
  failoverInProgress?: boolean;
}

export interface QuorumPrimary {
  host: string;
  port: number;
  configEpoch: number;
  agreeingSentinels: number;
}

export class SentinelEpochOracle {
  private readonly epochToMaster = new Map<number, string>();
  private readonly lastSentinelEpoch = new Map<string, number>();
  private maxEpoch = 0;

  public getMaxEpoch(): number {
    return this.maxEpoch;
  }

  /**
   * Observe reachable Sentinels' views of `mymaster` and return:
   * - any epoch-safety violations (split-brain at same config_epoch > 0)
   * - the quorum primary (when >= quorum Sentinels agree on host+port+epoch and
   *   epoch >= maxEpoch), or null (postponed) otherwise.
   *
   * Note: We do NOT assert strict per-Sentinel epoch monotonicity across power_loss
   * because Sentinel's `rewriteConfig` writes without fsyncing the parent directory,
   * so an individual restarted Sentinel may briefly report epoch 0 until gossip catches up.
   * Uniqueness of `(config_epoch > 0) -> masterHost` MUST ALWAYS hold across all Sentinels.
   */
  public observe(
    views: ReadonlyArray<SentinelMasterView | null>,
    quorum = 2
  ): { result: OracleCheckResult; quorumPrimary: QuorumPrimary | null } {
    const violations: OracleViolation[] = [];
    const votes = new Map<string, { host: string; port: number; epoch: number; count: number }>();

    for (const view of views) {
      if (!view) continue;
      // During SRI_FAILOVER_IN_PROGRESS (sentinel.c:2654), the leader Sentinel sets
      // primary->config_epoch = failover_epoch before +switch-master updates primary->addr
      // to the promoted replica. Skip transitional failover_in_progress views.
      if (view.failoverInProgress) continue;

      const addr = `${view.masterHost}:${view.masterPort}`;
      if (view.configEpoch > this.maxEpoch) {
        this.maxEpoch = view.configEpoch;
      }
      this.lastSentinelEpoch.set(view.sentinel, view.configEpoch);

      if (view.configEpoch > 0) {
        const existing = this.epochToMaster.get(view.configEpoch);
        if (existing === undefined) {
          this.epochToMaster.set(view.configEpoch, addr);
        } else if (existing !== addr) {
          violations.push({
            assertionId: "valkey_sentinel_epoch_unique",
            detail: `epoch=${view.configEpoch}_a=${existing}_b=${addr}_by=${view.sentinel}`,
          });
        }
      }

      const voteKey = `${addr}@${view.configEpoch}`;
      const cur = votes.get(voteKey);
      if (cur) {
        cur.count += 1;
      } else {
        votes.set(voteKey, {
          host: view.masterHost,
          port: view.masterPort,
          epoch: view.configEpoch,
          count: 1,
        });
      }
    }

    let quorumPrimary: QuorumPrimary | null = null;
    for (const v of votes.values()) {
      if (v.count >= quorum && v.epoch >= this.maxEpoch) {
        quorumPrimary = {
          host: v.host,
          port: v.port,
          configEpoch: v.epoch,
          agreeingSentinels: v.count,
        };
        break;
      }
    }

    return {
      result: { ok: violations.length === 0, violations },
      quorumPrimary,
    };
  }
}

// ---------------------------------------------------------------------------
// All-replicas WAITAOF durability oracle (survives ANY failover)
// ---------------------------------------------------------------------------

export interface DurableRecord {
  key: string;
  value: string;
  commitEpoch: number;
}

export class AllReplicasDurableOracle {
  private readonly records = new Map<string, DurableRecord>();

  public size(): number {
    return this.records.size;
  }

  public trackedKeys(): string[] {
    return Array.from(this.records.keys());
  }

  /**
   * Record a write only after `WAITAOF 1 <allReplicas>` confirmed that BOTH the
   * primary and every replica fsynced the write to their local AOF.
   */
  public confirmAllReplicasAof(key: string, value: string, commitEpoch: number): void {
    this.records.set(key, { key, value, commitEpoch });
  }

  /**
   * Verify a tracked key against a quorum-confirmed primary whose ROLE is `master`.
   * Returns `postponed: true` when quorum or primary identity is unavailable/stale
   * (Rule 2 & Rule 6), avoiding false failures during mid-failover or partitions.
   */
  public verifyOnPrimary(params: {
    key: string;
    quorumPrimary: QuorumPrimary | null;
    primaryRoleConfirmed: boolean;
    observed: string | null | undefined;
  }): { postponed: boolean; result: OracleCheckResult } {
    const rec = this.records.get(params.key);
    if (!rec) return { postponed: false, result: { ok: true, violations: [] } };

    if (
      !params.quorumPrimary ||
      !params.primaryRoleConfirmed ||
      params.quorumPrimary.configEpoch < rec.commitEpoch ||
      params.observed === undefined
    ) {
      return { postponed: true, result: { ok: true, violations: [] } };
    }

    if (params.observed === null) {
      return {
        postponed: false,
        result: {
          ok: false,
          violations: [
            {
              assertionId: "valkey_repl_waitaof_durable",
              detail: `key=${rec.key}_missing_at_epoch=${params.quorumPrimary.configEpoch}_primary=${params.quorumPrimary.host}`,
            },
          ],
        },
      };
    }

    if (params.observed !== rec.value) {
      return {
        postponed: false,
        result: {
          ok: false,
          violations: [
            {
              assertionId: "valkey_repl_waitaof_value_intact",
              detail: `key=${rec.key}_gotLen=${params.observed.length}_expLen=${rec.value.length}`,
            },
          ],
        },
      };
    }

    return { postponed: false, result: { ok: true, violations: [] } };
  }
}

// ---------------------------------------------------------------------------
// Offset-bracketed replica convergence check (Strings, Hashes, Lists, Sets, ZSets, Streams)
// ---------------------------------------------------------------------------

export interface PrimaryReplSnapshot {
  role: string;
  replid: string;
  offset: number;
}

export interface ReplicaReplSnapshot {
  role: string;
  masterLinkUp: boolean;
  masterReplid: string;
  offset: number;
}

export function canonicalEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== typeof b) return false;
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!canonicalEqual(a[i], b[i])) return false;
    }
    return true;
  }
  if (typeof a === "object" && typeof b === "object") {
    const ao = a as Record<string, unknown>;
    const bo = b as Record<string, unknown>;
    const ak = Object.keys(ao).sort();
    const bk = Object.keys(bo).sort();
    if (ak.length !== bk.length) return false;
    for (let i = 0; i < ak.length; i++) {
      if (ak[i] !== bk[i] || !canonicalEqual(ao[ak[i]], bo[bk[i]])) return false;
    }
    return true;
  }
  return false;
}

/**
 * Race-free replica convergence check (Rule 2 + Rule 3):
 * Caller holds per-key lock on `key` so no client mutates `key` between reading
 * `primaryBefore`, `replicaVal`, and `primaryAfter`.
 *
 * We ONLY assert equality when:
 * 1. All telemetry snapshots succeeded (non-null).
 * 2. Primary remained `master` with the exact same `replid` before and after.
 * 3. `primaryValBefore` equals `primaryValAfter` (no unseen concurrent mutation).
 * 4. Replica is `slave`, `masterLinkUp === true`, `replica.masterReplid === primaryBefore.replid`,
 *    and `replica.offset >= primaryBefore.offset` (replica has applied at least the stream
 *    through the point where `primaryValBefore` was observed).
 *
 * Otherwise, returns `{ postponed: true }`.
 */
export function checkReplicaConvergence(params: {
  key: string;
  dataType: string;
  replicaName: string;
  primaryBefore: PrimaryReplSnapshot | null;
  primaryAfter: PrimaryReplSnapshot | null;
  replicaSnap: ReplicaReplSnapshot | null;
  primaryValBefore: unknown;
  primaryValAfter: unknown;
  replicaVal: unknown;
}): { postponed: boolean; result: OracleCheckResult } {
  const { primaryBefore, primaryAfter, replicaSnap } = params;
  if (
    !primaryBefore ||
    !primaryAfter ||
    !replicaSnap ||
    params.primaryValBefore === undefined ||
    params.primaryValAfter === undefined ||
    params.replicaVal === undefined
  ) {
    return { postponed: true, result: { ok: true, violations: [] } };
  }

  if (
    primaryBefore.role !== "master" ||
    primaryAfter.role !== "master" ||
    primaryBefore.replid === "" ||
    primaryBefore.replid !== primaryAfter.replid
  ) {
    return { postponed: true, result: { ok: true, violations: [] } };
  }

  if (!canonicalEqual(params.primaryValBefore, params.primaryValAfter)) {
    return { postponed: true, result: { ok: true, violations: [] } };
  }

  if (
    replicaSnap.role !== "slave" ||
    !replicaSnap.masterLinkUp ||
    replicaSnap.masterReplid !== primaryBefore.replid ||
    replicaSnap.offset < primaryBefore.offset
  ) {
    return { postponed: true, result: { ok: true, violations: [] } };
  }

  if (!canonicalEqual(params.primaryValBefore, params.replicaVal)) {
    return {
      postponed: false,
      result: {
        ok: false,
        violations: [
          {
            assertionId: `valkey_repl_converged_${params.dataType}`,
            detail: `key=${params.key}_replica=${params.replicaName}_pOff=${primaryBefore.offset}_rOff=${replicaSnap.offset}`,
          },
        ],
      },
    };
  }

  return { postponed: false, result: { ok: true, violations: [] } };
}
