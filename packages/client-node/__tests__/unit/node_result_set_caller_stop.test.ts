import {
  describe,
  it,
  expect,
  beforeAll,
  afterAll,
  beforeEach,
  afterEach,
} from "vitest";
import Http from "node:http";
import Zlib from "node:zlib";
import type { AddressInfo } from "node:net";
import type Stream from "stream";
import type {
  ClickHouseClient,
  ErrorLogParams,
  Logger,
  LogParams,
} from "@clickhouse/client-common";
import { ClickHouseLogLevel } from "@clickhouse/client-common";
import { createSimpleNodeTestClient } from "../utils/simple_node_client";

// A stop that the caller asks for is not an error (#1252). The local server
// sends JSONEachRow rows until the client closes the connection, the same as
// a large query that still runs. The requests go through `createClient`, so
// the test covers the loggers of the client and of the decompressor.

const query = "SELECT number FROM system.numbers";
// The server cuts the response of a query with this ID: a real failure.
const cutQueryId = "cut-the-response";

const errors: ErrorLogParams[] = [];

class CapturingLogger implements Logger {
  trace(_params: LogParams): void {}
  debug(_params: LogParams): void {}
  info(_params: LogParams): void {}
  warn(_params: LogParams): void {}
  error(params: ErrorLogParams): void {
    errors.push(params);
  }
}

function rows(from: number): string {
  let text = "";
  for (let n = from; n < from + 1000; n++) {
    text += `{"number":"${n}"}\n`;
  }
  return text;
}

describe.each([false, true])(
  "[Node.js] a stop of the caller, with compression.response: %s",
  (response) => {
    let server: Http.Server;
    let client: ClickHouseClient<Stream.Readable>;
    let onResponseClose: (() => void) | undefined;

    function nextResponseClosed(): Promise<void> {
      return new Promise((resolve) => (onResponseClose = resolve));
    }

    beforeAll(async () => {
      server = Http.createServer((req, res) => {
        const url = new URL(req.url ?? "/", "http://localhost");
        const gzip = /\bgzip\b/.test(req.headers["accept-encoding"] ?? "");
        res.on("close", () => onResponseClose?.());
        res.writeHead(200, {
          "Content-Type": "application/x-ndjson; charset=UTF-8",
          ...(gzip ? { "Content-Encoding": "gzip" } : {}),
        });
        if (url.searchParams.get("query_id") === cutQueryId) {
          // Half of the body, then the connection closes.
          const body = gzip ? Zlib.gzipSync(rows(0)) : Buffer.from(rows(0));
          const half = Math.floor(body.length / 2);
          res.write(body.subarray(0, half), () => res.destroy());
          return;
        }
        const compressor = gzip ? Zlib.createGzip() : undefined;
        compressor?.pipe(res);
        res.on("close", () => compressor?.destroy());
        let next = 0;
        const send = (): void => {
          while (!res.destroyed) {
            const ok = (compressor ?? res).write(rows(next));
            next += 1000;
            compressor?.flush();
            if (!ok) {
              (compressor ?? res).once("drain", send);
              return;
            }
          }
        };
        send();
      });
      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
    });

    beforeEach(() => {
      errors.length = 0;
      // SAFETY: the server listens on a TCP port (see `beforeAll`)
      const { port } = server.address() as AddressInfo;
      client = createSimpleNodeTestClient({
        url: `http://127.0.0.1:${port}`,
        compression: { response },
        log: { LoggerClass: CapturingLogger, level: ClickHouseLogLevel.WARN },
      }) as unknown as ClickHouseClient<Stream.Readable>;
    });

    afterEach(async () => {
      await client.close();
    });

    afterAll(async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve())),
      );
    });

    it("logs no error after destroy() and break in a for await loop", async () => {
      const closed = nextResponseClosed();
      const rs = await client.query({ query, format: "JSONEachRow" });
      const stream = rs.stream();
      for await (const _rows of stream) {
        stream.destroy();
        break;
      }
      // The client logs before it closes the connection.
      await closed;
      expect(errors).toEqual([]);
    });

    it("logs no error after close()", async () => {
      const closed = nextResponseClosed();
      const rs = await client.query({ query, format: "JSONEachRow" });
      rs.close();
      await closed;
      expect(errors).toEqual([]);
    });

    it("logs an error when the server cuts the response", async () => {
      const rs = await client.query({
        query,
        format: "JSONEachRow",
        query_id: cutQueryId,
      });
      const consume = async () => {
        for await (const _rows of rs.stream()) {
          // read all
        }
      };
      await expect(consume()).rejects.toThrow();
      expect(errors).toContainEqual(
        expect.objectContaining({
          message: "Error while processing the ResultSet.",
        }),
      );
    });
  },
);
