import { Check, Copy } from 'lucide-react';
import { toast } from 'sonner';
import { useClipboardCopy } from '../../lib/use-clipboard-copy';
import { Button } from './button';

export interface CopyableCodeCellProps {
  readonly value: string;
  readonly label: string;
}

export function CopyableCodeCell({ value, label }: CopyableCodeCellProps) {
  const { copied, copyText } = useClipboardCopy(1_800);

  const handleCopy = async () => {
    const ok = await copyText(value);
    if (ok) {
      toast.success(`${label} copied`);
    } else {
      toast.error(`Failed to copy ${label}`);
    }
  };

  return (
    <div className="flex min-w-0 items-center gap-1.5">
      <code
        className="min-w-0 truncate rounded border border-border/70 bg-muted/40 px-2 py-0.5 font-mono text-xs text-foreground"
        title={value}
      >
        {value}
      </code>
      <Button
        type="button"
        variant="ghost"
        size="icon"
        aria-label={`Copy ${label} ${value}`}
        title={`Copy ${label}`}
        className="h-6 w-6 shrink-0 text-muted-foreground hover:text-foreground"
        onClick={(e) => {
          e.stopPropagation();
          void handleCopy();
        }}
      >
        {copied ? (
          <Check aria-hidden="true" className="h-3.5 w-3.5 text-[var(--status-healthy-fg)]" />
        ) : (
          <Copy aria-hidden="true" className="h-3.5 w-3.5" />
        )}
      </Button>
    </div>
  );
}
