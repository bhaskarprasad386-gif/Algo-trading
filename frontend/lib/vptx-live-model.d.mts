export function usableLiveFrame(frame: unknown): boolean;
export function freshIndex(index: {status: string; quote_age_ms?: number | null; spot_age_ms?: number | null} | undefined, elapsed: number): boolean;
export function displaySignal<T extends {status: string; stage: string; entry_at_ms?: number | null; armed_at_ms?: number | null}>(candidate: T, serverNow: number): T;
export function groupActiveAlerts<T extends {underlying: string; direction: string; status: string; score: number; signal_id: string}>(alerts: T[]): {key: string; primary: T; members: T[]}[];
