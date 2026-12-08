import * as CheckboxPrimitive from '@radix-ui/react-checkbox';
import { Check, Minus } from 'lucide-react';
import type * as React from 'react';
import { cn } from '../../lib/utils';

export type CheckedState = CheckboxPrimitive.CheckedState;

export type CheckboxProps = React.ComponentProps<typeof CheckboxPrimitive.Root>;

/**
 * Accessible tri-state Checkbox backed by Radix UI (`@radix-ui/react-checkbox`)
 * matching `@integrena/ui` form, keyboard (WAI-ARIA APG Space-only toggle), and DataTable conventions.
 */
export function Checkbox({ className, checked, ...props }: CheckboxProps): React.JSX.Element {
  return (
    <CheckboxPrimitive.Root
      checked={checked}
      className={cn(
        'peer inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-sm border border-ring shadow-xs transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-background disabled:cursor-not-allowed disabled:opacity-50 data-[state=checked]:border-primary data-[state=checked]:bg-primary data-[state=checked]:text-primary-foreground data-[state=indeterminate]:border-primary data-[state=indeterminate]:bg-primary data-[state=indeterminate]:text-primary-foreground',
        className,
      )}
      {...props}
    >
      <CheckboxPrimitive.Indicator className="group flex items-center justify-center text-current">
        <Minus
          aria-hidden="true"
          className="hidden h-3 w-3 stroke-[3] group-data-[state=indeterminate]:block"
        />
        <Check
          aria-hidden="true"
          className="hidden h-3 w-3 stroke-[3] group-data-[state=checked]:block"
        />
      </CheckboxPrimitive.Indicator>
    </CheckboxPrimitive.Root>
  );
}
