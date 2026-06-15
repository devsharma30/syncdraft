// Round-trip encode/decode tests for the wire protocol. We don't spin up a
// real WebSocket server here — that's the E2E script's job.

import { describe, it, expect } from "vitest";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  ClientFrameSchema,
  ServerFrameSchema,
  OpSchema,
} from "../gen/sync_pb.js";

describe("wire protocol round-trip", () => {
  it("encodes/decodes a ClientHello", () => {
    const cf = create(ClientFrameSchema, {
      kind: {
        case: "hello",
        value: { docId: "doc1", knownLamport: 42n },
      },
    });
    const bin = toBinary(ClientFrameSchema, cf);
    const got = fromBinary(ClientFrameSchema, bin);
    expect(got.kind.case).toBe("hello");
    if (got.kind.case === "hello") {
      expect(got.kind.value.docId).toBe("doc1");
      expect(got.kind.value.knownLamport).toBe(42n);
    }
  });

  it("encodes/decodes an Op (insert)", () => {
    const op = create(OpSchema, {
      docId: "doc1",
      kind: {
        case: "insert",
        value: {
          id: { lamport: 5n, site: "X" },
          parent: { lamport: 0n, site: "" },
          ch: "h",
        },
      },
    });
    const bin = toBinary(OpSchema, op);
    const got = fromBinary(OpSchema, bin);
    expect(got.docId).toBe("doc1");
    expect(got.kind.case).toBe("insert");
    if (got.kind.case === "insert") {
      expect(got.kind.value.ch).toBe("h");
      expect(got.kind.value.id?.lamport).toBe(5n);
      expect(got.kind.value.id?.site).toBe("X");
    }
  });

  it("encodes/decodes a ServerFrame Snapshot", () => {
    const sf = create(ServerFrameSchema, {
      kind: {
        case: "snapshot",
        value: {
          docId: "doc1",
          rgaState: new Uint8Array([1, 2, 3]),
          text: "hello",
          lamport: 10n,
        },
      },
    });
    const bin = toBinary(ServerFrameSchema, sf);
    const got = fromBinary(ServerFrameSchema, bin);
    expect(got.kind.case).toBe("snapshot");
    if (got.kind.case === "snapshot") {
      expect(got.kind.value.text).toBe("hello");
      expect(got.kind.value.rgaState).toEqual(new Uint8Array([1, 2, 3]));
      expect(got.kind.value.lamport).toBe(10n);
    }
  });
});
