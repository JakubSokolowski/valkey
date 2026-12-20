import { describe, expect, test } from "bun:test";
import {
  AllReplicasDurableOracle,
  SentinelEpochOracle,
  checkReplicaConvergence,
} from "./repl_oracle";

describe("SentinelEpochOracle", () => {
  test("computes quorum primary and postpones when Sentinels are unreachable or split", () => {
    const o = new SentinelEpochOracle();
    // Only 1 reachable -> no quorum
    const one = o.observe([
      { sentinel: "s1", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
      null,
      null,
    ]);
    expect(one.result.ok).toBe(true);
    expect(one.quorumPrimary).toBeNull();

    // 2 agree -> quorum reached
    const two = o.observe([
      { sentinel: "s1", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
      { sentinel: "s2", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
      null,
    ]);
    expect(two.result.ok).toBe(true);
    expect(two.quorumPrimary?.host).toBe("valkey1");
    expect(two.quorumPrimary?.configEpoch).toBe(1);
  });

  test("ignores transitional failover_in_progress views before +switch-master completes", () => {
    const o = new SentinelEpochOracle();
    // Leader sets config_epoch=1 while primary->addr is still valkey1 and failover_in_progress is set
    const mid = o.observe([
      {
        sentinel: "s1",
        masterHost: "valkey1",
        masterPort: 6379,
        configEpoch: 1,
        failoverInProgress: true,
      },
      { sentinel: "s2", masterHost: "valkey1", masterPort: 6379, configEpoch: 0 },
      { sentinel: "s3", masterHost: "valkey1", masterPort: 6379, configEpoch: 0 },
    ]);
    expect(mid.result.ok).toBe(true);

    // Once +switch-master completes, Sentinels settle on valkey2 at epoch 1 cleanly
    const after = o.observe([
      { sentinel: "s1", masterHost: "valkey2", masterPort: 6379, configEpoch: 1 },
      { sentinel: "s2", masterHost: "valkey2", masterPort: 6379, configEpoch: 1 },
      { sentinel: "s3", masterHost: "valkey2", masterPort: 6379, configEpoch: 1 },
    ]);
    expect(after.result.ok).toBe(true);
    expect(after.quorumPrimary?.host).toBe("valkey2");
  });

  test("detects split-brain when two primaries share the same config_epoch > 0", () => {
    const o = new SentinelEpochOracle();
    const res = o.observe([
      { sentinel: "s1", masterHost: "valkey1", masterPort: 6379, configEpoch: 2 },
      { sentinel: "s2", masterHost: "valkey2", masterPort: 6379, configEpoch: 2 },
      null,
    ]);
    expect(res.result.ok).toBe(false);
    expect(res.result.violations[0]?.assertionId).toBe("valkey_sentinel_epoch_unique");
  });

  test("allows legitimate failover advancing config_epoch to a new primary", () => {
    const o = new SentinelEpochOracle();
    o.observe([
      { sentinel: "s1", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
      { sentinel: "s2", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
      { sentinel: "s3", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
    ]);
    const failover = o.observe([
      { sentinel: "s1", masterHost: "valkey2", masterPort: 6379, configEpoch: 2 },
      { sentinel: "s2", masterHost: "valkey2", masterPort: 6379, configEpoch: 2 },
      { sentinel: "s3", masterHost: "valkey1", masterPort: 6379, configEpoch: 1 },
    ]);
    expect(failover.result.ok).toBe(true);
    expect(failover.quorumPrimary?.host).toBe("valkey2");
    expect(failover.quorumPrimary?.configEpoch).toBe(2);
  });
});

describe("AllReplicasDurableOracle", () => {
  test("postpones when quorum or primary role is missing or stale, fails on genuine loss", () => {
    const o = new AllReplicasDurableOracle();
    o.confirmAllReplicasAof("wk:1", "val1", 2);

    // Missing quorum -> postpone
    const p1 = o.verifyOnPrimary({
      key: "wk:1",
      quorumPrimary: null,
      primaryRoleConfirmed: true,
      observed: null,
    });
    expect(p1.postponed).toBe(true);
    expect(p1.result.ok).toBe(true);

    // Stale epoch -> postpone
    const p2 = o.verifyOnPrimary({
      key: "wk:1",
      quorumPrimary: { host: "valkey1", port: 6379, configEpoch: 1, agreeingSentinels: 2 },
      primaryRoleConfirmed: true,
      observed: null,
    });
    expect(p2.postponed).toBe(true);

    // Unconfirmed ROLE -> postpone
    const p3 = o.verifyOnPrimary({
      key: "wk:1",
      quorumPrimary: { host: "valkey2", port: 6379, configEpoch: 3, agreeingSentinels: 2 },
      primaryRoleConfirmed: false,
      observed: null,
    });
    expect(p3.postponed).toBe(true);

    // Confirmed quorum primary at epoch >= 2 missing the key -> genuine failure!
    const fail = o.verifyOnPrimary({
      key: "wk:1",
      quorumPrimary: { host: "valkey2", port: 6379, configEpoch: 3, agreeingSentinels: 2 },
      primaryRoleConfirmed: true,
      observed: null,
    });
    expect(fail.postponed).toBe(false);
    expect(fail.result.ok).toBe(false);
    expect(fail.result.violations[0]?.assertionId).toBe("valkey_repl_waitaof_durable");

    // Corrupted value -> genuine failure!
    const badVal = o.verifyOnPrimary({
      key: "wk:1",
      quorumPrimary: { host: "valkey2", port: 6379, configEpoch: 3, agreeingSentinels: 2 },
      primaryRoleConfirmed: true,
      observed: "corrupt",
    });
    expect(badVal.postponed).toBe(false);
    expect(badVal.result.violations[0]?.assertionId).toBe("valkey_repl_waitaof_value_intact");
  });
});

describe("checkReplicaConvergence", () => {
  const pSnap = { role: "master", replid: "abc", offset: 100 };
  const rSnapSynced = { role: "slave", masterLinkUp: true, masterReplid: "abc", offset: 100 };
  const rSnapLagging = { role: "slave", masterLinkUp: true, masterReplid: "abc", offset: 95 };

  test("postpones when replica lags, link is down, or telemetry is null", () => {
    expect(
      checkReplicaConvergence({
        key: "h:1",
        dataType: "hash",
        replicaName: "valkey2",
        primaryBefore: pSnap,
        primaryAfter: pSnap,
        replicaSnap: rSnapLagging,
        primaryValBefore: { a: "1" },
        primaryValAfter: { a: "1" },
        replicaVal: {},
      }).postponed
    ).toBe(true);

    expect(
      checkReplicaConvergence({
        key: "h:1",
        dataType: "hash",
        replicaName: "valkey2",
        primaryBefore: pSnap,
        primaryAfter: null,
        replicaSnap: rSnapSynced,
        primaryValBefore: { a: "1" },
        primaryValAfter: { a: "1" },
        replicaVal: {},
      }).postponed
    ).toBe(true);
  });

  test("detects genuine divergence across data structures once replica offset catches up", () => {
    const ok = checkReplicaConvergence({
      key: "h:1",
      dataType: "hash",
      replicaName: "valkey2",
      primaryBefore: pSnap,
      primaryAfter: pSnap,
      replicaSnap: rSnapSynced,
      primaryValBefore: { a: "1", b: "2" },
      primaryValAfter: { a: "1", b: "2" },
      replicaVal: { b: "2", a: "1" },
    });
    expect(ok.postponed).toBe(false);
    expect(ok.result.ok).toBe(true);

    const diverged = checkReplicaConvergence({
      key: "z:1",
      dataType: "zset",
      replicaName: "valkey2",
      primaryBefore: pSnap,
      primaryAfter: pSnap,
      replicaSnap: rSnapSynced,
      primaryValBefore: [{ member: "m1", score: 10 }],
      primaryValAfter: [{ member: "m1", score: 10 }],
      replicaVal: [{ member: "m1", score: 9 }],
    });
    expect(diverged.postponed).toBe(false);
    expect(diverged.result.ok).toBe(false);
    expect(diverged.result.violations[0]?.assertionId).toBe("valkey_repl_converged_zset");
  });
});
