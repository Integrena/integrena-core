import { cn } from '@integrena/ui';
import { Cable, Cloud, Database, Radio, Server, Shield, Webhook, Zap } from 'lucide-react';
import React from 'react';

interface BrandMarkDefinition {
  readonly surfaceClass: string;
  readonly render: (className: string) => React.JSX.Element;
}

const WHITE_BRAND_SURFACE = 'bg-white dark:bg-zinc-50 ring-1 ring-border/80 shadow-2xs';

const VENDOR_BRAND_MARKS: Readonly<Record<string, BrandMarkDefinition>> = {
  sap_isu: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <path d="M4 11h32L25.5 29H4V11Z" fill="#0070F2" />
        <text
          x="7.5"
          y="23.5"
          fill="#FFFFFF"
          fontSize="11.5"
          fontWeight="800"
          fontFamily="system-ui, sans-serif"
          letterSpacing="-0.5"
        >
          SAP
        </text>
      </svg>
    ),
  },
  oracle_mdm: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect
          x="5.5"
          y="12.5"
          width="29"
          height="15"
          rx="7.5"
          stroke="#C74634"
          strokeWidth="4.2"
        />
      </svg>
    ),
  },
  landis_gyr: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <circle cx="20" cy="20" r="13.5" fill="#67B346" fillOpacity="0.14" />
        <path
          d="M11 20a9 9 0 0 1 15.4-6.3"
          stroke="#4F9A2F"
          strokeWidth="3.2"
          strokeLinecap="round"
        />
        <path
          d="M29 20a9 9 0 0 1-15.4 6.3"
          stroke="#7AC143"
          strokeWidth="3.2"
          strokeLinecap="round"
        />
        <path
          d="M20.5 13.5v13M14 20h13"
          stroke="#3B7A22"
          strokeWidth="2.8"
          strokeLinecap="round"
        />
      </svg>
    ),
  },
  itron: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect x="6" y="6" width="28" height="28" rx="8" fill="#E31837" />
        <path
          d="M13.5 26V14M19.5 26v-7.5a3.5 3.5 0 0 1 7 0V26M19.5 14h7"
          stroke="#FFFFFF"
          strokeWidth="2.8"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  itron_ee: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect x="6" y="6" width="28" height="28" rx="8" fill="#C41230" />
        <path
          d="M12.5 25V15M18 15h8M18 20h6.5M18 25h8M18 15v10"
          stroke="#FFFFFF"
          strokeWidth="2.6"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  siemens: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect x="5" y="9" width="30" height="22" rx="5" fill="#009999" />
        <path
          d="M13.5 16.5c0-1.4 1.3-2.3 3-2.3 1.4 0 2.6.5 3.4 1.3M13.5 16.5c0 2.8 6.8 2.1 6.8 5.4 0 1.6-1.5 2.7-3.6 2.7-1.7 0-3-.6-3.9-1.5M23.5 14.5h3.5M23.5 20h3M23.5 24.5h3.5M23.5 14.5v10"
          stroke="#FFFFFF"
          strokeWidth="2.3"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  zonos: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect x="6" y="6" width="28" height="28" rx="8" fill="#4F46E5" />
        <path
          d="M13 14h14l-14 12h14"
          stroke="#FFFFFF"
          strokeWidth="3.2"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  sensus: {
    surfaceClass: WHITE_BRAND_SURFACE,
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <circle cx="20" cy="20" r="14" fill="#0284C7" fillOpacity="0.12" />
        <path
          d="M14 25a8.5 8.5 0 0 1 0-10M26 15a8.5 8.5 0 0 1 0 10M17 22.8a4.2 4.2 0 0 1 0-5.6M23 17.2a4.2 4.2 0 0 1 0 5.6"
          stroke="#0284C7"
          strokeWidth="2.6"
          strokeLinecap="round"
        />
        <circle cx="20" cy="20" r="2.4" fill="#0369A1" />
      </svg>
    ),
  },
  utility_oms: {
    surfaceClass: 'bg-amber-50 dark:bg-amber-950/60 ring-1 ring-amber-200/80 dark:ring-amber-500/30 shadow-2xs',
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <path
          d="M22.5 7.5 11.5 21.5h8l-2 11 11-14h-8l2-11Z"
          fill="#D97706"
          stroke="#B45309"
          strokeWidth="1.5"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  kafka: {
    surfaceClass: 'bg-slate-900 dark:bg-zinc-900 ring-1 ring-slate-700/80 shadow-2xs',
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <circle cx="15" cy="20" r="3.4" stroke="#FFFFFF" strokeWidth="2.4" />
        <circle cx="15" cy="10.5" r="2.6" stroke="#FFFFFF" strokeWidth="2.2" />
        <circle cx="15" cy="29.5" r="2.6" stroke="#FFFFFF" strokeWidth="2.2" />
        <circle cx="26.5" cy="14" r="2.6" stroke="#38BDF8" strokeWidth="2.2" />
        <circle cx="26.5" cy="26" r="2.6" stroke="#38BDF8" strokeWidth="2.2" />
        <path
          d="M15 13.2v3.3M15 23.5v3.3M18 18.5l5.8-3.3M18 21.5l5.8 3.3"
          stroke="#CBD5E1"
          strokeWidth="2"
          strokeLinecap="round"
        />
      </svg>
    ),
  },
  sftp: {
    surfaceClass: 'bg-teal-50 dark:bg-teal-950/60 ring-1 ring-teal-200/80 dark:ring-teal-500/30 shadow-2xs',
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <rect x="7" y="10" width="26" height="20" rx="4" stroke="#0F766E" strokeWidth="2.4" />
        <path
          d="M13 17h14M13 22.5h9M25 22.5l3 2.5-3 2.5"
          stroke="#0D9488"
          strokeWidth="2.2"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    ),
  },
  webhook: {
    surfaceClass: 'bg-indigo-50 dark:bg-indigo-950/60 ring-1 ring-indigo-200/80 dark:ring-indigo-500/30 shadow-2xs',
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <circle cx="20" cy="12" r="3.2" stroke="#4338CA" strokeWidth="2.4" />
        <circle cx="12.5" cy="26.5" r="3.2" stroke="#4338CA" strokeWidth="2.4" />
        <circle cx="27.5" cy="26.5" r="3.2" stroke="#4338CA" strokeWidth="2.4" />
        <path
          d="M18.3 15l-4.2 8.4M21.7 15l4.2 8.4M15.8 26.5h8.4"
          stroke="#6366F1"
          strokeWidth="2.2"
          strokeLinecap="round"
        />
      </svg>
    ),
  },
  generic_rest: {
    surfaceClass: 'bg-violet-50 dark:bg-violet-950/60 ring-1 ring-violet-200/80 dark:ring-violet-500/30 shadow-2xs',
    render: (className) => (
      <svg viewBox="0 0 40 40" fill="none" aria-hidden="true" className={className}>
        <circle cx="20" cy="20" r="11" stroke="#6D28D9" strokeWidth="2.4" />
        <ellipse cx="20" cy="20" rx="5.2" ry="11" stroke="#7C3AED" strokeWidth="2" />
        <path d="M9.5 20h21" stroke="#7C3AED" strokeWidth="2" />
      </svg>
    ),
  },
};

const BRAND_MATCHERS: readonly (readonly [RegExp, string])[] = [
  [/\b(?:sap|sap_isu|is[-_]?u)\b/, 'sap_isu'],
  [/\b(?:oracle|oracle_mdm|mdm)\b/, 'oracle_mdm'],
  [/\b(?:landis|landis_gyr|gridstream)\b/, 'landis_gyr'],
  [/\b(?:itron_ee|enterprise\s+edition)\b/, 'itron_ee'],
  [/\b(?:itron|openway)\b/, 'itron'],
  [/\b(?:siemens|energyip)\b/, 'siemens'],
  [/\bzonos\b/, 'zonos'],
  [/\b(?:sensus|flexnet)\b/, 'sensus'],
  [/\b(?:oms|utility_oms|outage)\b/, 'utility_oms'],
  [/\b(?:kafka|redpanda|eventhub)\b/, 'kafka'],
  [/\b(?:sftp|ftp|ssh)\b/, 'sftp'],
  [/\b(?:webhook|ingress)\b/, 'webhook'],
  [/\b(?:rest|generic_rest|generic)\b/, 'generic_rest'],
];

function resolveBrandMark(connectorType: string, label?: string): BrandMarkDefinition | null {
  const key = connectorType.trim().toLowerCase();
  const exact = VENDOR_BRAND_MARKS[key];
  if (exact) {
    return exact;
  }
  const combined = `${key.replaceAll('_', ' ')} ${(label ?? '').toLowerCase()}`;
  for (const [pattern, markKey] of BRAND_MATCHERS) {
    if (pattern.test(combined)) {
      return VENDOR_BRAND_MARKS[markKey] ?? null;
    }
  }
  return null;
}

function renderFallbackGlyph(connectorType: string, iconClass: string): React.JSX.Element {
  const normalized = connectorType.toLowerCase();
  if (normalized.includes('hes') || normalized.includes('ami')) {
    return <Radio aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('oms') || normalized.includes('outage')) {
    return <Zap aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('mdm') || normalized.includes('db')) {
    return <Database aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('webhook')) {
    return <Webhook aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('sftp') || normalized.includes('file')) {
    return <Server aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('cloud') || normalized.includes('s3')) {
    return <Cloud aria-hidden="true" className={iconClass} />;
  }
  if (normalized.includes('security') || normalized.includes('vault')) {
    return <Shield aria-hidden="true" className={iconClass} />;
  }
  return <Cable aria-hidden="true" className={iconClass} />;
}

export interface ConnectorIconProps {
  readonly connectorType: string;
  readonly label?: string;
  readonly size?: 'sm' | 'md' | 'lg';
  readonly className?: string;
}

const SIZE_TOKENS = {
  sm: { container: 'h-8 w-8 rounded-md', graphic: 'h-5 w-5' },
  md: { container: 'h-11 w-11 rounded-lg', graphic: 'h-7 w-7' },
  lg: { container: 'h-12 w-12 rounded-lg', graphic: 'h-8 w-8' },
} as const;

export function ConnectorIcon({
  connectorType,
  label,
  size = 'md',
  className,
}: ConnectorIconProps): React.JSX.Element {
  const tokens = SIZE_TOKENS[size];
  const mark = resolveBrandMark(connectorType, label);

  if (mark) {
    return (
      <span
        aria-hidden="true"
        className={cn(
          'inline-flex shrink-0 items-center justify-center overflow-hidden select-none',
          tokens.container,
          mark.surfaceClass,
          className,
        )}
      >
        {mark.render(tokens.graphic)}
      </span>
    );
  }

  return (
    <span
      aria-hidden="true"
      className={cn(
        'inline-flex shrink-0 items-center justify-center bg-muted text-muted-foreground ring-1 ring-border/80 shadow-2xs select-none',
        tokens.container,
        className,
      )}
    >
      {renderFallbackGlyph(connectorType, tokens.graphic)}
    </span>
  );
}
