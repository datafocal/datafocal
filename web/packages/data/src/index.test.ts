import { createFakeClient, type Envelope, type LogLine, type SearchResponse } from "@datafocal/api";
import { expect, test, vi } from "vitest";
import { createTail } from "./index";
import { matches } from "./match";

const line = (row: number, service = "db"): LogLine => ({
  timestamp: new Date(Date.UTC(2026, 9, 20, 14, 0, 0, row)).toISOString(),
  level: "info",
  message: `line ${row}`,
  pattern_id: `p${row % 3}`,
  service,
  segment: "s1",
  row,
});
const batch = (lines: LogLine[]): Envelope<SearchResponse> => ({
  data: { mode: "tail", lines },
  meta: {
    snapshot: "s",
    coverage: 1,
    approx: false,
    cost: { gets: 0, bytes_read: 0 },
    token_estimate: 0,
  },
});
const rows = (n: number, from = 0) => Array.from({ length: n }, (_, i) => line(from + i));

test("the ring buffer never holds more than its capacity", async () => {
  const client = createFakeClient({ followFn: async (_req, onBatch) => onBatch(batch(rows(100))) });
  const tail = createTail(client, { capacity: 10 });
  tail.start({});
  await vi.waitFor(async () => expect(await tail.window(0, 1000)).toHaveLength(10));
  tail.stop();
  expect((await tail.window(0, 1000)).map((l) => l.row)).toEqual(rows(10, 90).map((l) => l.row));
});

test("a stream that ends is followed again, keeping every line each sent", async () => {
  const streams = [rows(5), rows(6, 5)];
  const client = createFakeClient({
    followFn: async (_req, onBatch) => {
      const lines = streams.shift();
      if (lines) {
        onBatch(batch(lines));
      }
    },
  });
  const tail = createTail(client, { capacity: 100 });
  tail.start({});
  await vi.waitFor(async () => expect(await tail.window(0, 100)).toHaveLength(11), {
    timeout: 3000,
  });
  tail.stop();
  expect((await tail.window(0, 100)).map((l) => l.row)).toEqual(rows(11).map((l) => l.row));
});

test("a failed follow is the tail's error until the next batch", async () => {
  const refusal = new Error("unbounded_scan: search_logs: give it a time range");
  const results = [() => Promise.reject(refusal)];
  const client = createFakeClient({
    followFn: async (_req, onBatch) => (results.shift() ?? (async () => onBatch(batch(rows(1)))))(),
  });
  const tail = createTail(client, { capacity: 10 });
  tail.start({});
  await vi.waitFor(() => expect(tail.stats().error).toBe(refusal));
  await vi.waitFor(() => expect(tail.stats().error).toBeUndefined(), { timeout: 2000 });
  tail.stop();
});

test("a tail keeps only the lines its selector's predicates match", async () => {
  const lines = [line(1, "db"), line(2, "web"), line(3, "db"), line(4, "queue")];
  const client = createFakeClient({ followFn: async (_req, onBatch) => onBatch(batch(lines)) });
  const tail = createTail(client, { capacity: 100 });
  tail.start({ where: [{ field: "service", op: "eq", value: "db" }] });
  await vi.waitFor(async () => expect(await tail.window(0, 100)).toHaveLength(2));
  tail.stop();
  expect((await tail.window(0, 100)).map((l) => l.row)).toEqual([1, 3]);
});

test("a line matches a predicate as the querier decides a row", () => {
  const l: LogLine = { ...line(7), attributes: { riveter: "door-018-SPR1", force_kn: "41.5" } };
  const at = (field: string, op: string, value = "") =>
    matches({ where: [{ field, op, value }] }, l);
  expect(at("riveter", "eq", "door-018-SPR1")).toBe(true);
  expect(at("riveter", "eq", "door-018-SPR2")).toBe(false);
  expect(at("riveter", "ne", "door-018-SPR2")).toBe(true);
  expect(at("riveter", "exists")).toBe(true);
  expect(at("dispenser", "exists")).toBe(false);
  // An absent field matches only eq "".
  expect(at("dispenser", "eq", "")).toBe(true);
  expect(at("dispenser", "ne", "x")).toBe(false);
  expect(at("message", "match", "line")).toBe(true);
  expect(at("message", "nomatch", "line")).toBe(false);
  expect(at("riveter", "regex", "SPR[0-9]$")).toBe(true);
  expect(at("riveter", "noregex", "SPR[0-9]$")).toBe(false);
  // Numbers order as numbers: 41.5 is above 9.
  expect(at("force_kn", "gt", "9")).toBe(true);
  expect(at("force_kn", "le", "41.5")).toBe(true);
  expect(at("service", "eq", "db")).toBe(true);
  expect(matches({}, l)).toBe(true);
});
