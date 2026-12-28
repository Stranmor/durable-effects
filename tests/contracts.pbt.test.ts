import { describe, expect, test } from "bun:test";
import * as fc from "fast-check";
import { z } from "zod";
import { createContractRegistry, type ExhaustiveContractHandlers } from "../src/contracts/index.ts";

const schemas = {
  payout_obligation: z.object({
    schemaVersion: z.literal(1),
    payoutId: z.string().min(3),
    amountCents: z.number().int().positive(),
    currency: z.enum(["USD", "EUR", "USDT"]),
  }),
  webhook_notification: z.object({
    schemaVersion: z.literal(1),
    targetUrl: z.string().url(),
    eventId: z.string().min(1),
  }),
} as const;

const registry = createContractRegistry({
  schemas,
  tombstones: [
    {
      legacyId: "file_queue_pending_v0",
      legacySurface: "/var/spool/legacy-triggers/*.json",
      retiredAt: "2026-01-15",
      replacedBy: "webhook_notification",
      reason: "Untyped filesystem dead-drop accumulated orphaned jobs when consumer stopped.",
    },
  ],
});

describe("ContractRegistry — Zod validation, tombstones & exhaustive dispatch", () => {
  test("PBT: valid payout payloads dispatch cleanly; negative/zero amounts fail closed", async () => {
    const handlers: ExhaustiveContractHandlers<typeof schemas, { calls: string[] }> = {
      payout_obligation: async (payload, key, ctx) => {
        ctx.calls.push(`${key}:${payload.amountCents}`);
        return { channel: "payout_obligation", key, accepted: true, status: "queued" };
      },
      webhook_notification: async (_payload, key) => ({
        channel: "webhook_notification",
        key,
        accepted: true,
        status: "sent",
      }),
    };

    await fc.assert(
      fc.asyncProperty(
        fc.stringMatching(/^[a-z0-9_-]{3,16}$/),
        fc.integer({ min: 1, max: 10_000_000 }),
        fc.constantFrom<"USD" | "EUR" | "USDT">("USD", "EUR", "USDT"),
        async (payoutId, amountCents, currency) => {
          const ctx = { calls: [] as string[] };
          const res = await registry.dispatch(
            {
              channel: "payout_obligation",
              key: `po:${payoutId}`,
              payload: { schemaVersion: 1, payoutId, amountCents, currency },
            },
            handlers,
            ctx,
          );
          expect(res.accepted).toBe(true);
          expect(ctx.calls).toEqual([`po:${payoutId}:${amountCents}`]);
        },
      ),
      { numRuns: 60 },
    );

    await expect(
      registry.dispatch(
        {
          channel: "payout_obligation",
          key: "po:bad",
          payload: { schemaVersion: 1, payoutId: "bad1", amountCents: -50, currency: "USD" },
        },
        handlers,
        { calls: [] },
      ),
    ).rejects.toThrow("Invalid payload");
  });

  test("Fail-closed: retired legacy channels raise explicit tombstone errors pointing to typed replacement", () => {
    expect(() => registry.assertChannelActive("file_queue_pending_v0")).toThrow("retired");
    expect(() => registry.assertChannelActive("/var/spool/legacy-triggers/*.json")).toThrow(
      "webhook_notification",
    );
    expect(() => registry.assertChannelActive("totally_unknown_channel")).toThrow("Unknown contract channel");
  });
});
