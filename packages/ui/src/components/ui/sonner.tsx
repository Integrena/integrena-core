'use client';

import { InfoIcon, Loader2Icon, OctagonXIcon, TriangleAlertIcon } from 'lucide-react';
import type * as React from 'react';
import { Toaster as Sonner, type ToasterProps } from 'sonner';

const Toaster = ({ position = 'bottom-right', theme = 'light', ...props }: ToasterProps) => {
  return (
    <Sonner
      theme={theme}
      position={position}
      className="toaster group"
      icons={{
        info: <InfoIcon className="size-4" />,
        warning: <TriangleAlertIcon className="size-4" />,
        error: <OctagonXIcon className="size-4" />,
        loading: <Loader2Icon className="size-4 animate-spin" />,
      }}
      style={
        {
          '--normal-bg': 'var(--popover)',
          '--normal-text': 'var(--popover-foreground)',
          '--normal-border': 'var(--border)',
          '--border-radius': 'var(--radius)',
        } as React.CSSProperties
      }
      toastOptions={{
        classNames: {
          toast: 'cn-toast flex items-start gap-3 shadow-md',
          title: 'text-sm font-semibold',
          description: 'text-xs text-muted-foreground',
        },
      }}
      {...props}
    />
  );
};

export { Toaster };
