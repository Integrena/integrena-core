import { formatDistanceToNow, parseISO } from 'date-fns';

export function formatRelativeTime(
  iso: string | null | undefined,
  nowMs: number = Date.now(),
): string {
  if (!iso) return '—';
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return '—';
  const diffSec = Math.max(0, Math.floor((nowMs - ts) / 1000));
  if (diffSec < 60) return 'just now';
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  if (diffDay < 30) return `${diffDay}d ago`;
  return new Date(ts).toLocaleDateString(undefined, {
    month: 'short',
    day: 'numeric',
    year: 'numeric',
  });
}

export function formatUtcTimestamp(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  return d
    .toISOString()
    .replace('T', ' ')
    .replace(/\.\d{3}Z$/, ' UTC');
}

export function formatRelativeUtc(iso: string | null | undefined): {
  readonly label: string;
  readonly exactUtc: string | undefined;
} {
  if (!iso) return { label: 'Never', exactUtc: undefined };
  try {
    const parsed = parseISO(iso);
    if (Number.isNaN(parsed.getTime())) {
      return { label: '—', exactUtc: undefined };
    }
    return {
      label: formatDistanceToNow(parsed, { addSuffix: true }),
      exactUtc: parsed.toUTCString(),
    };
  } catch {
    return { label: '—', exactUtc: undefined };
  }
}
