// 2-client convergence E2E test.
//
// Spawns two Node WebSocket clients. Each maintains its OWN local RGA (the
// same TS implementation the browser uses). Each emits scripted ops while
// also receiving the peer's ops over the WS. After the dust settles we
// assert:
//
//   client A.materialize() === client B.materialize() === server snapshot text
//
// This is a real convergence test — it would fail under tiebreaker bugs, lost
// ops, divergent merge logic, etc.
//
// Run from repo root after `npm install`:
//   make server &
//   npm run e2e
// Or:
//   make smoke

import { WebSocket } from "ws";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { randomUUID } from "node:crypto";
import {
  ClientFrameSchema,
  ServerFrameSchema,
  type Op,
} from "../client/src/gen/sync_pb.js";
import { RGA, idFromProto, type LocalID } from "../client/src/crdt/rga.js";

const URL = process.env.SYNCDRAFT_WS ?? "ws://localhost:8080/ws";
const DOC_ID = `e2e-${Date.now()}`;

class Client {
  name: string;
  siteID: string;
  rga: RGA;
  ws!: WebSocket;
  private ready: Promise<void>;
  private readyResolve!: () => void;

  constructor(name: string) {
    this.name = name;
    this.siteID = `site-${name}-${randomUUID().slice(0, 8)}`;
    this.rga = new RGA(this.siteID);
    this.ready = new Promise((res) => {
      this.readyResolve = res;
    });
  }

  async connect(url: string, docID: string): Promise<void> {
    this.ws = new WebSocket(url);
    this.ws.binaryType = "arraybuffer";
    this.ws.on("open", () => {
      const hello = create(ClientFrameSchema, {
        kind: { case: "hello", value: { docId: docID, knownLamport: 0n } },
      });
      this.ws.send(toBinary(ClientFrameSchema, hello));
    });
    this.ws.on("message", (data: Buffer | ArrayBuffer) => {
      const u8 =
        data instanceof ArrayBuffer
          ? new Uint8Array(data)
          : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
      const frame = fromBinary(ServerFrameSchema, u8);
      if (frame.kind.case === "snapshot") {
        const stateBytes = frame.kind.value.rgaState;
        if (stateBytes && stateBytes.length > 0) {
          this.rga.loadSnapshot(new TextDecoder().decode(stateBytes));
        }
        this.readyResolve();
      } else if (frame.kind.case === "op") {
        this.rga.apply(frame.kind.value);
      }
    });
    this.ws.on("error", (e: Error) => {
      console.error(`[${this.name}] ws error: ${e.message}`);
    });
    await this.ready;
  }

  /** localInsert + send. Returns the new LocalID for chaining. */
  insert(parent: LocalID, ch: string): LocalID {
    const op: Op = this.rga.localInsert(parent, ch);
    const frame = create(ClientFrameSchema, { kind: { case: "op", value: op } });
    this.ws.send(toBinary(ClientFrameSchema, frame));
    if (op.kind.case !== "insert") throw new Error("not insert");
    return idFromProto(op.kind.value.id);
  }

  close(): Promise<void> {
    return new Promise((res) => {
      this.ws.once("close", () => res());
      this.ws.close();
    });
  }
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function main(): Promise<void> {
  console.log(`[e2e] connecting to ${URL} doc=${DOC_ID}`);

  const a = new Client("A");
  const b = new Client("B");
  await Promise.all([a.connect(URL, DOC_ID), b.connect(URL, DOC_ID)]);

  // Each client types 5 chars at head, interleaved.
  let parentA: LocalID = RGA.rootID();
  let parentB: LocalID = RGA.rootID();
  for (let i = 0; i < 5; i++) {
    parentA = a.insert(parentA, "Hello"[i]);
    parentB = b.insert(parentB, "World"[i]);
    await sleep(10);
  }

  // Wait for fan-out to settle.
  await sleep(800);

  const aText = a.rga.materialize();
  const bText = b.rga.materialize();

  // Independent observer — its snapshot is the server's authoritative view.
  const observer = new Client("OBS");
  await observer.connect(URL, DOC_ID);
  await sleep(200);
  const obsText = observer.rga.materialize();
  await observer.close();

  console.log(`[e2e] A.materialize() = ${JSON.stringify(aText)}`);
  console.log(`[e2e] B.materialize() = ${JSON.stringify(bText)}`);
  console.log(`[e2e] OBS (server snapshot) = ${JSON.stringify(obsText)}`);

  let failures = 0;
  if (aText !== bText) {
    console.error("[e2e] FAIL: A and B diverged");
    failures++;
  }
  if (aText !== obsText) {
    console.error("[e2e] FAIL: A and observer diverged (server snapshot wrong)");
    failures++;
  }
  if (aText.length !== 10) {
    console.error(`[e2e] FAIL: expected 10-char doc, got ${aText.length}`);
    failures++;
  }
  // Histogram check — every input character must be present.
  const histogram = (s: string): Map<string, number> => {
    const m = new Map<string, number>();
    for (const c of s) m.set(c, (m.get(c) ?? 0) + 1);
    return m;
  };
  const want = histogram("HelloWorld");
  const got = histogram(aText);
  for (const [c, n] of want) {
    if ((got.get(c) ?? 0) < n) {
      console.error(`[e2e] FAIL: expected at least ${n} '${c}', got ${got.get(c) ?? 0}`);
      failures++;
    }
  }

  await Promise.all([a.close(), b.close()]);

  if (failures > 0) {
    console.error(`[e2e] ${failures} assertion(s) failed`);
    process.exit(1);
  }
  console.log(`[e2e] PASS: A, B, and server all converged to ${JSON.stringify(aText)}`);
  process.exit(0);
}

main().catch((e: unknown) => {
  console.error("[e2e] error:", e);
  process.exit(2);
});
