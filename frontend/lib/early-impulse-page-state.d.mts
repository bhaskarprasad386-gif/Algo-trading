export type EarlyImpulsePageEnvelope = {
  schema: "early-impulse-page-v1";
  generated_at_ms: number;
  status: Record<string, unknown>;
  history: Record<string, unknown>;
};
export type EarlyImpulsePageSource = "push" | "rest";
export type EarlyImpulsePageModel = { value: EarlyImpulsePageEnvelope; source: EarlyImpulsePageSource };
export function validEarlyImpulsePage(value: unknown): value is EarlyImpulsePageEnvelope;
export function isFreshEarlyImpulsePage(value: unknown, now: number): boolean;
export function acceptEarlyImpulsePage(current: EarlyImpulsePageModel | null, incoming: unknown, source: EarlyImpulsePageSource, now: number): boolean;
export function canShowEarlyImpulseLive(model: EarlyImpulsePageModel | null, transportStatus: string, now: number): boolean;
