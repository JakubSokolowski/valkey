import { describe, expect, test } from "bun:test";
import {
  HashOracle,
  ListOracle,
  MonoOracle,
  SetOracle,
  StreamOracle,
  StringOracle,
  ZSetOracle,
  verifyAccountConservation,
} from "./oracle";

describe("StringOracle", () => {
  test("confirmed write survives and detects loss or corruption", () => {
    const o = new StringOracle();
    o.setAck("k:1", "hello");
    expect(o.verify("k:1", "hello").ok).toBe(true);
    expect(o.verify("k:1", null).violations[0]?.assertionId).toBe("valkey_string_durable");
    expect(o.verify("k:1", "corrupted").violations[0]?.assertionId).toBe("valkey_string_value_intact");
  });

  test("ambiguous set accepts either old or new state and resolves on read", () => {
    const o = new StringOracle();
    o.setAck("k:1", "v1");
    o.setAmbiguous("k:1", "v2");
    // Observing v2 resolves to v2; subsequently observing v1 is a rollback/corruption!
    expect(o.verify("k:1", "v2").ok).toBe(true);
    expect(o.verify("k:1", "v1").ok).toBe(false);
  });

  test("ambiguous delete accepts present or nil, confirmed delete rejects resurrection", () => {
    const o = new StringOracle();
    o.setAck("slot:1", "data");
    o.delAmbiguous("slot:1");
    expect(o.verify("slot:1", null).ok).toBe(true);
    // Now resolved to null; resurrection must fail.
    const res = o.verify("slot:1", "data");
    expect(res.ok).toBe(false);
    expect(res.violations[0]?.assertionId).toBe("valkey_delete_stays_deleted");
  });

  test("append tracks both confirmed and ambiguous outcomes", () => {
    const o = new StringOracle();
    o.setAck("k:a", "ab");
    o.appendAmbiguous("k:a", "cd");
    o.appendAck("k:a", "ef");
    // Valid outcomes: "abef" or "abcdef"
    expect(o.verify("k:a", "abcdef").ok).toBe(true);
    expect(o.verify("k:a", "abef").ok).toBe(false);
  });
});

describe("MonoOracle", () => {
  test("tracks exact increments with ambiguous gaps and detects rollback", () => {
    const o = new MonoOracle();
    expect(o.incrAck("m:1", 1).ok).toBe(true);
    o.incrAmbiguous("m:1");
    // Next ack can be 2 (ambiguous failed) or 3 (ambiguous succeeded).
    expect(o.incrAck("m:1", 3).ok).toBe(true);
    expect(o.verify("m:1", "3").ok).toBe(true);
    expect(o.verify("m:1", "2").violations[0]?.assertionId).toBe("valkey_mono_no_rollback");
    expect(o.verify("m:1", null).violations[0]?.assertionId).toBe("valkey_mono_never_vanishes");
  });
});

describe("HashOracle", () => {
  test("tracks persistent fields and catches loss, corruption, and phantom fields", () => {
    const o = new HashOracle();
    o.hsetAck("h:1", [
      ["f1", "v1"],
      ["f2", "v2"],
    ]);
    o.hincrbyAck("h:1", "cnt", 10);
    expect(o.verify("h:1", { f1: "v1", f2: "v2", cnt: "10" }).ok).toBe(true);

    const missing = o.verify("h:1", { f1: "v1", cnt: "10" });
    expect(missing.ok).toBe(false);
    expect(missing.violations[0]?.assertionId).toBe("valkey_hash_field_durable");

    const phantom = o.verify("h:1", { f1: "v1", f2: "v2", cnt: "10", ghost: "x" });
    expect(phantom.ok).toBe(false);
    expect(phantom.violations[0]?.assertionId).toBe("valkey_hash_no_phantom_field");
  });

  test("HEXPIRE allows expiration without corrupting persistent sibling fields; HPERSIST restores durability", () => {
    const o = new HashOracle();
    o.hsetAck("h:1", [
      ["keep", "solid"],
      ["ttl:1", "temp"],
    ]);
    o.hexpireApplied("h:1", "ttl:1");

    // Still present with intact value -> ok
    expect(o.verify("h:1", { keep: "solid", "ttl:1": "temp" }).ok).toBe(true);
    // Still present with corrupted value -> fail
    expect(o.verify("h:1", { keep: "solid", "ttl:1": "bad" }).ok).toBe(false);

    // HPERSIST returns 1 -> field must now survive
    o.hpersistAck("h:1", "ttl:1", 1);
    const vanished = o.verify("h:1", { keep: "solid" });
    expect(vanished.ok).toBe(false);
    expect(vanished.violations[0]?.assertionId).toBe("valkey_hash_field_durable");
  });

  test("HEXPIRE field hidden by forward clock jump may reappear with intact value after backward clock jump, but never corrupted", () => {
    const o = new HashOracle();
    o.hsetAck("h:2", [
      ["keep", "solid"],
      ["ttl:2", "ephemeral"],
    ]);
    o.hexpireApplied("h:2", "ttl:2");
    // Forward clock jump: HGETALL skips expired field without deleting it
    expect(o.verify("h:2", { keep: "solid" }).ok).toBe(true);
    // Backward clock jump: intact original value is still valid
    expect(o.verify("h:2", { keep: "solid", "ttl:2": "ephemeral" }).ok).toBe(true);
    // Corrupted value is still rejected
    const corrupted = o.verify("h:2", { keep: "solid", "ttl:2": "corrupted" });
    expect(corrupted.ok).toBe(false);
    expect(corrupted.violations[0]?.assertionId).toBe("valkey_hash_field_intact");
    // Explicit HDEL resolves permanently absent so resurrection is caught
    o.hdelAck("h:2", ["ttl:2"]);
    expect(o.verify("h:2", { keep: "solid", "ttl:2": "ephemeral" }).ok).toBe(false);
  });
});

describe("ListOracle", () => {
  test("models push/pop/lset/ltrim with ambiguous branches and resolves on verify", () => {
    const o = new ListOracle();
    o.rpush("l:1", "a", false);
    o.rpush("l:1", "b", false);
    o.lpush("l:1", "z", true); // ambiguous: ["a","b"] or ["z","a","b"]
    o.lset("l:1", 0, "X", false); // ["X","b"] or ["X","a","b"]

    expect(o.verify("l:1", ["X", "a", "b"]).ok).toBe(true);
    // Collapsed to ["X","a","b"]
    expect(o.verify("l:1", ["X", "b"]).ok).toBe(false);

    o.ltrim("l:1", 0, 1, false);
    expect(o.verify("l:1", ["X", "a"]).ok).toBe(true);
    expect(o.verify("l:1", ["X"]).violations[0]?.assertionId).toBe("valkey_list_state_intact");
  });
});

describe("SetOracle", () => {
  test("tracks intset/listpack/hashtable membership and ambiguous spop", () => {
    const o = new SetOracle();
    o.saddAck("s:1", ["1", "2", "3"]);
    o.sremAmbiguous("s:1", ["2"]);
    expect(o.verify("s:1", ["1", "3"]).ok).toBe(true);
    // Member "2" resolved to absent; reappearing is a violation.
    expect(o.verify("s:1", ["1", "2", "3"]).violations[0]?.assertionId).toBe(
      "valkey_set_no_phantom_member"
    );
    // Member "1" confirmed present; disappearing is a violation.
    expect(o.verify("s:1", ["3"]).violations[0]?.assertionId).toBe("valkey_set_member_durable");
    // Duplicate entries from server are caught.
    expect(o.verify("s:1", ["1", "3", "3"]).violations[0]?.assertionId).toBe(
      "valkey_set_no_duplicates"
    );
  });
});

describe("ZSetOracle", () => {
  test("checks scores, ordering, durability, and ambiguous zincrby", () => {
    const o = new ZSetOracle();
    o.zaddAck("z:1", [
      { member: "a", score: 10 },
      { member: "b", score: 20 },
    ]);
    o.zincrbyAmbiguous("z:1", "a", 5); // a is 10 or 15
    expect(
      o.verify("z:1", [
        { member: "a", score: 15 },
        { member: "b", score: 20 },
      ]).ok
    ).toBe(true);

    // Out-of-order reply detected
    const badOrder = o.verify("z:1", [
      { member: "b", score: 20 },
      { member: "a", score: 15 },
    ]);
    expect(badOrder.ok).toBe(false);
    expect(badOrder.violations[0]?.assertionId).toBe("valkey_zset_order_valid");

    // Score rollback detected
    const rollback = o.verify("z:1", [
      { member: "a", score: 10 },
      { member: "b", score: 20 },
    ]);
    expect(rollback.ok).toBe(false);
    expect(rollback.violations[0]?.assertionId).toBe("valkey_zset_score_intact");
  });
});

describe("StreamOracle", () => {
  test("tracks explicit stream IDs, xtrim, xdel, and xack pending invariants", () => {
    const o = new StreamOracle();
    o.xaddAck("x:1", "1-0", { a: "1" });
    o.xaddAck("x:1", "2-0", { a: "2" });
    o.xaddAmbiguous("x:1", "3-0", { a: "3" });
    o.xaddAck("x:1", "4-0", { a: "4" });

    // XTRIM MAXLEN 2 acknowledged: 1-0 is definitely trimmed (since 2-0 and 4-0 are definite);
    // 2-0 might be trimmed if 3-0 existed!
    o.xtrimApplied("x:1", 2, false);
    expect(
      o.verifyRange("x:1", [
        { id: "3-0", fields: { a: "3" } },
        { id: "4-0", fields: { a: "4" } },
      ]).ok
    ).toBe(true);

    // 4-0 missing is a violation
    const lost = o.verifyRange("x:1", [{ id: "3-0", fields: { a: "3" } }]);
    expect(lost.ok).toBe(false);
    expect(lost.violations[0]?.assertionId).toBe("valkey_stream_entry_durable");

    // XACK durability
    o.xackConfirmed("x:1", ["3-0"]);
    expect(o.verifyPending("x:1", ["4-0"]).ok).toBe(true);
    expect(o.verifyPending("x:1", ["3-0"]).violations[0]?.assertionId).toBe(
      "valkey_stream_xack_durable"
    );
  });
});

describe("verifyAccountConservation", () => {
  test("passes on valid balances and catches imbalance or negative balance", () => {
    expect(verifyAccountConservation(["500", "500"], 2, 1000).ok).toBe(true);
    expect(verifyAccountConservation(["600", "500"], 2, 1000).ok).toBe(false);
    expect(verifyAccountConservation(["-10", "1010"], 2, 1000).ok).toBe(false);
    expect(verifyAccountConservation(["500", null], 2, 1000).ok).toBe(false);
  });
});
