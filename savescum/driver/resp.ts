import * as net from "node:net";

export type RespValue =
  | { kind: "simple"; val: string }
  | { kind: "error"; val: string }
  | { kind: "int"; val: number }
  | { kind: "bulk"; val: string | null }
  | { kind: "array"; val: RespValue[] | null };

export function encodeResp(args: string[]): Buffer {
  const parts: Buffer[] = [Buffer.from(`*${args.length}\r\n`, "utf8")];
  for (const a of args) {
    const b = Buffer.from(a, "utf8");
    parts.push(Buffer.from(`$${b.length}\r\n`, "utf8"), b, Buffer.from("\r\n", "utf8"));
  }
  return Buffer.concat(parts);
}

export function parseResp(buf: Buffer, offset = 0): { value: RespValue; next: number } | null {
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

export function isOk(r: RespValue | null): boolean {
  return r?.kind === "simple" && r.val === "OK";
}

export function asString(r: RespValue | null): string | null {
  if (!r) return null;
  if (r.kind === "bulk") return r.val;
  if (r.kind === "simple") return r.val;
  return null;
}

export function asInt(r: RespValue | null): number | null {
  if (!r) return null;
  if (r.kind === "int") return r.val;
  if (r.kind === "bulk" && r.val !== null) {
    const n = Number(r.val);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

export function asStringArray(r: RespValue | null): string[] | null {
  if (!r || r.kind !== "array" || r.val === null) return null;
  const out: string[] = [];
  for (const item of r.val) {
    if (item.kind !== "bulk" || item.val === null) return null;
    out.push(item.val);
  }
  return out;
}

export function asHashRecord(r: RespValue | null): Record<string, string> | null {
  const arr = asStringArray(r);
  if (!arr || arr.length % 2 !== 0) return null;
  const rec: Record<string, string> = {};
  for (let i = 0; i < arr.length; i += 2) {
    rec[arr[i]] = arr[i + 1];
  }
  return rec;
}

export interface StreamEntry {
  id: string;
  fields: Record<string, string>;
}

export function parseStreamEntries(r: RespValue | null): StreamEntry[] | null {
  if (!r || r.kind !== "array" || r.val === null) return null;
  const entries: StreamEntry[] = [];
  for (const item of r.val) {
    if (item.kind !== "array" || !item.val || item.val.length !== 2) return null;
    const idVal = item.val[0];
    const fieldsVal = item.val[1];
    if (idVal.kind !== "bulk" || idVal.val === null) return null;
    const fields = asHashRecord(fieldsVal);
    if (!fields) return null;
    entries.push({ id: idVal.val, fields });
  }
  return entries;
}

export function parseInfoSection(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/)) {
    if (!line || line.startsWith("#")) continue;
    const idx = line.indexOf(":");
    if (idx === -1) continue;
    out[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
  }
  return out;
}

export class RespClient {
  public readonly host: string;
  public readonly port: number;
  private sock: net.Socket | null = null;
  private buf: Buffer = Buffer.alloc(0);
  private busy = false;

  constructor(host: string, port: number) {
    this.host = host;
    this.port = port;
  }

  public close(): void {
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
      const sock = net.createConnection({ host: this.host, port: this.port });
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

  /**
   * Send a pipelined batch of commands (e.g. MULTI ... EXEC) on one connection
   * and wait for all replies in order. Any error/timeout tears down the socket
   * and returns null so the caller treats the batch as ambiguous.
   */
  async pipeline(batch: string[][], timeoutMs = 1000): Promise<RespValue[] | null> {
    if (batch.length === 0) return [];
    while (this.busy) {
      await Bun.sleep(2);
    }
    this.busy = true;
    try {
      const ok = await this.connect(Math.min(timeoutMs, 400));
      if (!ok || !this.sock || this.sock.destroyed) return null;

      return await new Promise<RespValue[] | null>((resolve) => {
        let done = false;
        const sock = this.sock!;
        const results: RespValue[] = [];
        const finish = (val: RespValue[] | null, killSock = false) => {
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
          while (results.length < batch.length) {
            const parsed = parseResp(this.buf, 0);
            if (!parsed) break;
            this.buf = this.buf.subarray(parsed.next);
            results.push(parsed.value);
          }
          if (results.length === batch.length) {
            finish(results, false);
          }
        };
        const onErr = () => finish(null, true);
        const onClose = () => finish(null, true);
        const timer = setTimeout(() => finish(null, true), timeoutMs);

        sock.on("data", onData);
        sock.once("error", onErr);
        sock.once("close", onClose);
        try {
          sock.write(Buffer.concat(batch.map(encodeResp)));
        } catch {
          finish(null, true);
        }
      });
    } finally {
      this.busy = false;
    }
  }
}
