import type { z } from "zod";

/**
 * Compile-Time Exhaustive Typed Contract Plane.
 *
 * Every durable cross-module obligation or event channel is registered with a strict
 * Zod schema and a compile-time exhaustive handler map. Forgetting a consumer breaks
 * TypeScript compilation immediately; referencing a retired legacy queue fails closed
 * with a tombstone error pointing to its typed replacement.
 */

export interface RetiredChannelTombstone<TChannel extends string = string> {
  readonly legacyId: string;
  readonly legacySurface: string;
  readonly retiredAt: string;
  readonly replacedBy: TChannel;
  readonly reason: string;
}

export interface ContractDispatchResult<TChannel extends string = string> {
  readonly channel: TChannel;
  readonly key: string;
  readonly accepted: boolean;
  readonly status: string;
  readonly details?: Record<string, unknown>;
}

export type ContractSchemaMap = Readonly<Record<string, z.ZodTypeAny>>;

export type ContractPayloadMap<TSchemas extends ContractSchemaMap> = {
  [K in keyof TSchemas & string]: z.infer<TSchemas[K]>;
};

export type ExhaustiveContractHandlers<TSchemas extends ContractSchemaMap, TCtx> = {
  readonly [K in keyof TSchemas & string]: (
    payload: ContractPayloadMap<TSchemas>[K],
    key: string,
    ctx: TCtx,
  ) => Promise<ContractDispatchResult<keyof TSchemas & string>>;
};

export function assertNever(x: never, label = "unexpected contract channel"): never {
  throw new Error(`${label}: ${String(x)}`);
}

export interface ContractRegistry<TSchemas extends ContractSchemaMap> {
  readonly channelIds: readonly (keyof TSchemas & string)[];
  readonly tombstones: readonly RetiredChannelTombstone<keyof TSchemas & string>[];
  isRetired(id: string): RetiredChannelTombstone<keyof TSchemas & string> | null;
  assertChannelActive(channel: string): asserts channel is keyof TSchemas & string;
  validatePayload<K extends keyof TSchemas & string>(
    channel: K,
    rawPayload: unknown,
  ): ContractPayloadMap<TSchemas>[K];
  dispatch<K extends keyof TSchemas & string, TCtx>(
    envelope: { channel: K; key: string; payload: unknown },
    handlers: ExhaustiveContractHandlers<TSchemas, TCtx>,
    ctx: TCtx,
  ): Promise<ContractDispatchResult<keyof TSchemas & string>>;
}

export function createContractRegistry<TSchemas extends ContractSchemaMap>(config: {
  readonly schemas: TSchemas;
  readonly tombstones?: readonly RetiredChannelTombstone<keyof TSchemas & string>[];
}): ContractRegistry<TSchemas> {
  const channelIds = Object.keys(config.schemas) as (keyof TSchemas & string)[];
  const channelSet = new Set<string>(channelIds);
  const tombstones = config.tombstones ?? [];

  const isRetired = (id: string): RetiredChannelTombstone<keyof TSchemas & string> | null => {
    const normalized = id.trim().toLowerCase();
    return (
      tombstones.find(
        (t) =>
          t.legacyId.toLowerCase() === normalized || t.legacySurface.toLowerCase() === normalized,
      ) ?? null
    );
  };

  function assertChannelActive(channel: string): asserts channel is keyof TSchemas & string {
    const retired = isRetired(channel);
    if (retired) {
      throw new Error(
        `Contract channel "${channel}" is retired (${retired.retiredAt}); use typed channel "${retired.replacedBy}" instead.`,
      );
    }
    if (!channelSet.has(channel)) {
      throw new Error(`Unknown contract channel "${channel}" (fail-closed)`);
    }
  }

  function validatePayload<K extends keyof TSchemas & string>(
    channel: K,
    rawPayload: unknown,
  ): ContractPayloadMap<TSchemas>[K] {
    assertChannelActive(channel);
    const schema = config.schemas[channel];
    if (!schema) {
      throw new Error(`Missing Zod schema for contract channel "${channel}"`);
    }
    const parsed = schema.safeParse(rawPayload);
    if (!parsed.success) {
      const issues = parsed.error.issues
        .map((i) => `${i.path.join(".") || "<root>"}: ${i.message}`)
        .join("; ");
      throw new Error(`Invalid payload for contract channel "${channel}": ${issues}`);
    }
    return parsed.data as ContractPayloadMap<TSchemas>[K];
  }

  async function dispatch<K extends keyof TSchemas & string, TCtx>(
    envelope: { channel: K; key: string; payload: unknown },
    handlers: ExhaustiveContractHandlers<TSchemas, TCtx>,
    ctx: TCtx,
  ): Promise<ContractDispatchResult<keyof TSchemas & string>> {
    assertChannelActive(envelope.channel);
    const key = String(envelope.key ?? "").trim();
    if (!key) {
      throw new Error(`Contract envelope for "${envelope.channel}" requires a non-empty key`);
    }
    const validated = validatePayload(envelope.channel, envelope.payload);
    const handler = handlers[envelope.channel];
    if (typeof handler !== "function") {
      throw new Error(`Missing handler for active contract channel "${envelope.channel}"`);
    }
    return handler(validated, key, ctx);
  }

  return {
    channelIds,
    tombstones,
    isRetired,
    assertChannelActive,
    validatePayload,
    dispatch,
  };
}
