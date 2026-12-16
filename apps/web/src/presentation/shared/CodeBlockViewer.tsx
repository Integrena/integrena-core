import { Button, cn, useClipboardCopy } from '@integrena/ui';
import { Check, Copy, WrapText } from 'lucide-react';
import React, { useState } from 'react';

export interface CodeBlockViewerProps {
  readonly value: string;
  readonly language?: string;
  readonly label?: string;
  readonly maxHeightClass?: string;
  readonly showLineNumbers?: boolean;
  readonly className?: string;
}

const MAX_LINE_NUMBER_DOM_ROWS = 250;

export function CodeBlockViewer({
  value,
  language = 'json',
  label,
  maxHeightClass = 'max-h-[420px]',
  showLineNumbers = true,
  className,
}: CodeBlockViewerProps): React.JSX.Element {
  const { copied, copyText } = useClipboardCopy(1_800);
  const [wrapLines, setWrapLines] = useState(true);
  const lines = value.split('\n');
  const renderLineNumbers = showLineNumbers && lines.length <= MAX_LINE_NUMBER_DOM_ROWS;

  return (
    <div
      className={cn(
        'overflow-hidden rounded-lg border border-border bg-muted/30 text-card-foreground',
        className,
      )}
    >
      <div className="flex items-center justify-between gap-2 border-b border-border bg-muted/60 px-3 py-1.5">
        <div className="flex items-center gap-2">
          {label ? (
            <span className="text-xs font-medium text-foreground">{label}</span>
          ) : null}
          <span className="rounded bg-background px-1.5 py-0.5 font-mono text-xs uppercase tracking-wider text-muted-foreground">
            {language}
          </span>
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {lines.length} {lines.length === 1 ? 'line' : 'lines'}
          </span>
        </div>
        <div className="flex items-center gap-1">
          <Button
            type="button"
            variant="ghost"
            size="xs"
            aria-pressed={wrapLines}
            onClick={() => setWrapLines((prev) => !prev)}
            title={wrapLines ? 'Disable line wrapping' : 'Enable line wrapping'}
            className="h-7 gap-1 px-2 text-xs text-muted-foreground"
          >
            <WrapText aria-hidden="true" className="h-3 w-3" />
            <span>{wrapLines ? 'Wrap' : 'No wrap'}</span>
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={() => void copyText(value)}
            className="h-7 gap-1 px-2 text-xs"
          >
            <span aria-live="polite" className="inline-flex items-center gap-1">
              {copied ? (
                <>
                  <Check aria-hidden="true" className="h-3 w-3 text-status-healthy-fg" />
                  <span className="text-status-healthy-fg">Copied</span>
                </>
              ) : (
                <>
                  <Copy aria-hidden="true" className="h-3 w-3" />
                  <span>Copy</span>
                </>
              )}
            </span>
          </Button>
        </div>
      </div>

      <div className={cn('scrollbar-thin overflow-auto bg-card/80', maxHeightClass)}>
        {renderLineNumbers ? (
          <div className="table w-full border-collapse font-mono text-xs leading-relaxed">
            {lines.map((line, idx) => (
              <div key={idx} className="table-row">
                <span
                  aria-hidden="true"
                  className={cn(
                    'table-cell w-1 select-none border-r border-border/60 bg-muted/40 px-2.5 text-right align-top text-xs tabular-nums text-muted-foreground/70',
                    idx === 0 && 'pt-3',
                    idx === lines.length - 1 && 'pb-3',
                  )}
                >
                  {idx + 1}
                </span>
                <span
                  className={cn(
                    'table-cell px-3 align-top text-foreground',
                    idx === 0 && 'pt-3',
                    idx === lines.length - 1 && 'pb-3',
                    wrapLines ? 'whitespace-pre-wrap break-words' : 'whitespace-pre',
                  )}
                >
                  {line.length > 0 ? line : ' '}
                </span>
              </div>
            ))}
          </div>
        ) : (
          <pre
            className={cn(
              'p-3 font-mono text-xs leading-relaxed text-foreground',
              wrapLines ? 'whitespace-pre-wrap break-words' : 'whitespace-pre',
            )}
          >
            {value}
          </pre>
        )}
      </div>
    </div>
  );
}
