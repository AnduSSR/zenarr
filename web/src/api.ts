export interface GatewayReply<T> {
  ok: boolean;
  key_expr?: string;
  latency_us?: number;
  data: T;
  error?: string;
}

export async function apiRequest<T>(
  path: string,
  options?: RequestInit
): Promise<GatewayReply<T>> {
  const res = await fetch(path, {
    headers: {
      'Content-Type': 'application/json',
      ...(options?.headers ?? {}),
    },
    ...options,
  });
  const json = await res.json();
  if (!res.ok || !json.ok) {
    throw new Error(json.error || `HTTP ${res.status} on ${path}`);
  }
  return json as GatewayReply<T>;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, i);
  return `${val.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

export function formatKib(kib: number | null | undefined): string {
  if (!kib || kib <= 0) return '0.0 MiB';
  return `${(kib / 1024).toFixed(1)} MiB`;
}

export function formatSpeed(bps: number | null | undefined): string {
  if (!bps || bps <= 0) return '0 B/s';
  return `${formatBytes(bps)}/s`;
}

export function formatUptime(secs: number): string {
  if (secs < 60) return `${secs}s`;
  if (secs < 3600) return `${Math.floor(secs / 60)}m ${secs % 60}s`;
  const h = Math.floor(secs / 3600);
  const m = Math.floor((secs % 3600) / 60);
  return `${h}h ${m}m`;
}
