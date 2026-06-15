// WebSocket transport. One protobuf message per binary frame, no length prefix.
// Auto-reconnect with exponential backoff (capped at 5s).

import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  ClientFrameSchema,
  ServerFrameSchema,
  type ServerFrame,
  type Op,
} from "../gen/sync_pb.js";

export type ServerHandler = (frame: ServerFrame) => void;

export interface Transport {
  send(op: Op): void;
  close(): void;
}

interface ConnectOptions {
  url: string;
  docID: string;
  knownLamport?: bigint;
  onFrame: ServerHandler;
  onStatus?: (s: "open" | "closed" | "reconnecting") => void;
}

export function connect(opts: ConnectOptions): Transport {
  let ws: WebSocket | null = null;
  let closedByCaller = false;
  let backoff = 250;
  let queue: Op[] = [];

  const open = () => {
    ws = new WebSocket(opts.url);
    ws.binaryType = "arraybuffer";

    ws.onopen = () => {
      backoff = 250;
      const hello = create(ClientFrameSchema, {
        kind: {
          case: "hello",
          value: {
            docId: opts.docID,
            knownLamport: opts.knownLamport ?? 0n,
          },
        },
      });
      ws!.send(toBinary(ClientFrameSchema, hello));
      // Flush queued ops.
      for (const op of queue) sendOp(op);
      queue = [];
      opts.onStatus?.("open");
    };

    ws.onmessage = (ev) => {
      if (!(ev.data instanceof ArrayBuffer)) return;
      const frame = fromBinary(ServerFrameSchema, new Uint8Array(ev.data));
      opts.onFrame(frame);
    };

    ws.onclose = () => {
      if (closedByCaller) {
        opts.onStatus?.("closed");
        return;
      }
      opts.onStatus?.("reconnecting");
      const delay = Math.min(backoff, 5000);
      backoff = Math.min(backoff * 2, 5000);
      setTimeout(open, delay);
    };

    ws.onerror = () => {
      // onclose follows; nothing to do here.
    };
  };

  const sendOp = (op: Op) => {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      queue.push(op);
      return;
    }
    const frame = create(ClientFrameSchema, {
      kind: { case: "op", value: op },
    });
    ws.send(toBinary(ClientFrameSchema, frame));
  };

  open();

  return {
    send: sendOp,
    close: () => {
      closedByCaller = true;
      ws?.close();
    },
  };
}
