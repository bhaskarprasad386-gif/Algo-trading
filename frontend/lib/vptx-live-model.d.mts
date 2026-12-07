export function usableLiveFrame(frame: unknown): boolean;
export function hasCalculatedIndex(index: {status: string; candidates: unknown[]} | undefined): boolean;
export function groupActiveAlerts<T extends {underlying: string; direction: string; status: string; score: number; signal_id: string}>(alerts: T[]): {key: string; primary: T; members: T[]}[];
