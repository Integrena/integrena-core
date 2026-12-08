import {
  Button,
  CopyableIdPill,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
  Skeleton,
  useClipboardCopy,
} from '@integrena/ui';
import { Check, ChevronLeft, ChevronRight, Copy, FileCode2 } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useBatchRawSnippet } from '../../application';
import { ApiProblemBanner } from './ApiProblemBanner';
import { clampRawSnippetLength, formatBytesCompact } from './status-mapping';

export interface RawSnippetTarget {
  readonly batchId: string;
  readonly offset?: number;
  readonly length?: number;
  readonly totalBytes?: number;
  readonly label?: string;
}

export interface RawSnippetSheetProps {
  readonly target: RawSnippetTarget | null;
  readonly onClose: () => void;
}

const CHUNK_SIZE_OPTIONS = [1024, 4096, 16_384, 65_536] as const;

function RawSnippetSheetBody({ target }: { readonly target: RawSnippetTarget }): React.JSX.Element {
  const [offset, setOffset] = useState<number>(Math.max(0, target.offset ?? 0));
  const [length, setLength] = useState<number>(clampRawSnippetLength(target.length));

  const windowOptions = useMemo(() => {
    const set = new Set<number>(CHUNK_SIZE_OPTIONS);
    set.add(length);
    return Array.from(set).sort((a, b) => a - b);
  }, [length]);

  const snippetQuery = useBatchRawSnippet({
    batchId: target.batchId,
    offset,
    length,
  });
  const { copied, copyText } = useClipboardCopy();

  const bytesReturned = snippetQuery.data?.bytesReturned ?? 0;
  const canStepPrev = offset > 0;
  const canStepNext =
    target.totalBytes !== undefined
      ? offset + bytesReturned < target.totalBytes
      : bytesReturned >= length;

  return (
    <div className="flex-1 space-y-4 overflow-y-auto p-6">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-muted/30 px-3 py-2 text-xs">
        <div className="flex items-center gap-1.5">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={!canStepPrev || snippetQuery.isFetching}
            onClick={() => setOffset((prev) => Math.max(0, prev - length))}
            className="h-7 gap-1 px-2 text-xs"
          >
            <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Prev</span>
          </Button>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={!canStepNext || snippetQuery.isFetching}
            onClick={() => setOffset((prev) => prev + Math.max(1, bytesReturned))}
            className="h-7 gap-1 px-2 text-xs"
          >
            <span>Next</span>
            <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        </div>
        <div className="flex items-center gap-2">
          <span className="text-muted-foreground">Window:</span>
          <Select
            value={String(length)}
            onValueChange={(val) => setLength(clampRawSnippetLength(Number(val)))}
          >
            <SelectTrigger aria-label="Snippet window size" className="h-7 w-24 text-xs">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {windowOptions.map((size) => (
                <SelectItem key={size} value={String(size)}>
                  {formatBytesCompact(size)}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      </div>

      {snippetQuery.problem ? (
        <ApiProblemBanner
          problem={snippetQuery.problem}
          onRetry={() => void snippetQuery.refetch()}
          titlePrefix="Bronze Byte-Range Read Failed"
        />
      ) : null}

      {snippetQuery.isLoading ? (
        <div className="space-y-3">
          <Skeleton className="h-10 w-full" />
          <Skeleton className="h-64 w-full" />
        </div>
      ) : null}

      {snippetQuery.data ? (
        <>
          <div className="grid grid-cols-1 gap-2 rounded-lg border border-border bg-muted/40 p-3 text-xs sm:grid-cols-2">
            <div className="space-y-1">
              <div className="text-muted-foreground">Batch ID</div>
              <CopyableIdPill value={snippetQuery.data.batchId} truncateLength={24} />
            </div>
            <div className="space-y-1">
              <div className="text-muted-foreground">Bronze SHA-256</div>
              <CopyableIdPill value={snippetQuery.data.bronzeSha256} truncateLength={20} />
            </div>
            <div className="space-y-1 sm:col-span-2">
              <div className="text-muted-foreground">Bronze URI</div>
              <code className="block break-all font-mono text-[11px] text-foreground">
                {snippetQuery.data.bronzeUri}
              </code>
            </div>
            <div className="text-muted-foreground">
              Byte Range:{' '}
              <span className="font-mono text-foreground">
                offset {snippetQuery.data.offset} (+
                {formatBytesCompact(snippetQuery.data.bytesReturned)})
              </span>
            </div>
          </div>

          <div className="space-y-2">
            <div className="flex items-center justify-between">
              <span className="text-xs font-medium uppercase tracking-wider text-muted-foreground">
                UTF-8 Payload Slice
              </span>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => void copyText(snippetQuery.data?.contentUtf8 ?? '')}
                className="h-7 gap-1.5 text-xs"
              >
                {copied ? (
                  <Check aria-hidden="true" className="h-3.5 w-3.5 text-status-healthy-fg" />
                ) : (
                  <Copy aria-hidden="true" className="h-3.5 w-3.5" />
                )}
                <span>{copied ? 'Copied' : 'Copy Snippet'}</span>
              </Button>
            </div>
            <pre className="max-h-[420px] overflow-auto rounded-lg border border-border bg-muted/60 p-4 font-mono text-xs leading-relaxed text-foreground">
              {snippetQuery.data.contentUtf8 || '(empty byte range)'}
            </pre>
          </div>
        </>
      ) : null}
    </div>
  );
}

export function RawSnippetSheet({ target, onClose }: RawSnippetSheetProps): React.JSX.Element {
  const bodyKey = target
    ? `${target.batchId}:${target.offset ?? 0}:${target.length ?? 4096}`
    : 'closed';

  return (
    <Sheet open={target !== null} onOpenChange={(open) => (!open ? onClose() : undefined)}>
      <SheetContent side="right" className="flex w-full flex-col sm:max-w-2xl">
        <SheetHeader className="border-b border-border pb-4">
          <SheetTitle className="flex items-center gap-2">
            <FileCode2 aria-hidden="true" className="h-5 w-5 text-primary" />
            <span>Bronze Raw Payload Snippet</span>
          </SheetTitle>
          <SheetDescription>
            {target?.label ??
              'Byte-range read directly from immutable Bronze object storage without loading the full batch into memory.'}
          </SheetDescription>
        </SheetHeader>

        {target ? <RawSnippetSheetBody key={bodyKey} target={target} /> : null}
      </SheetContent>
    </Sheet>
  );
}
