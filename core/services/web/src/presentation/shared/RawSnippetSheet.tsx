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
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Skeleton,
} from '@integrena/ui';
import { ChevronLeft, ChevronRight, FileCode2 } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useBatchRawSnippet } from '../../application';
import { ApiProblemBanner } from './ApiProblemBanner';
import { CodeBlockViewer } from './CodeBlockViewer';
import { ReadOnlyFieldGrid } from './ReadOnlyFieldGrid';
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

function RawSnippetSheetBody({
  target,
  onClose,
}: {
  readonly target: RawSnippetTarget;
  readonly onClose: () => void;
}): React.JSX.Element {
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

  const bytesReturned = snippetQuery.data?.bytesReturned ?? 0;
  const canStepPrev = offset > 0;
  const canStepNext =
    target.totalBytes !== undefined
      ? offset + bytesReturned < target.totalBytes
      : bytesReturned >= length;

  const detectedLanguage = useMemo(() => {
    const content = snippetQuery.data?.contentUtf8.trim() ?? '';
    if (content.startsWith('<')) return 'xml';
    if (content.startsWith('{') || content.startsWith('[')) return 'json';
    return 'text';
  }, [snippetQuery.data?.contentUtf8]);

  return (
    <>
      <div className="scrollbar-thin flex-1 space-y-4 overflow-y-auto px-6 py-5">
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-muted/30 px-3 py-2 text-xs">
          <div className="flex items-center gap-1.5">
            <Button
              type="button"
              variant="outline"
              size="xs"
              disabled={!canStepPrev || snippetQuery.isFetching}
              onClick={() => setOffset((prev) => Math.max(0, prev - length))}
              className="gap-1"
            >
              <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Prev</span>
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              disabled={!canStepNext || snippetQuery.isFetching}
              onClick={() => setOffset((prev) => prev + Math.max(1, bytesReturned))}
              className="gap-1"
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
            titlePrefix="Raw Payload Read Failed"
          />
        ) : null}

        {snippetQuery.isLoading ? (
          <div className="space-y-3">
            <Skeleton className="h-24 w-full rounded-lg" />
            <Skeleton className="h-64 w-full rounded-lg" />
          </div>
        ) : null}

        {snippetQuery.data ? (
          <>
            <ReadOnlyFieldGrid
              items={[
                {
                  key: 'batchId',
                  label: 'Batch ID',
                  value: <CopyableIdPill value={snippetQuery.data.batchId} truncateLength={24} />,
                },
                {
                  key: 'bronzeSha256',
                  label: 'Payload SHA-256',
                  value: (
                    <CopyableIdPill value={snippetQuery.data.bronzeSha256} truncateLength={20} />
                  ),
                },
                {
                  key: 'byteRange',
                  label: 'Byte Range',
                  value: (
                    <span className="font-mono text-xs">
                      offset {snippetQuery.data.offset} (+
                      {formatBytesCompact(snippetQuery.data.bytesReturned)})
                    </span>
                  ),
                },
                {
                  key: 'bronzeUri',
                  label: 'Source File URI',
                  value: (
                    <span className="break-all font-mono text-xs">
                      {snippetQuery.data.bronzeUri}
                    </span>
                  ),
                },
              ]}
            />

            <CodeBlockViewer
              value={snippetQuery.data.contentUtf8 || '(empty byte range)'}
              language={detectedLanguage}
              label="UTF-8 Payload Slice"
            />
          </>
        ) : null}
      </div>

      <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
        <Button type="button" variant="outline" size="sm" onClick={onClose}>
          Close
        </Button>
      </SheetFooter>
    </>
  );
}

export function RawSnippetSheet({ target, onClose }: RawSnippetSheetProps): React.JSX.Element {
  const bodyKey = target
    ? `${target.batchId}:${target.offset ?? 0}:${target.length ?? 4096}`
    : 'closed';

  return (
    <Sheet open={target !== null} onOpenChange={(open) => (!open ? onClose() : undefined)}>
      <SheetContent side="right" className="flex w-full flex-col p-0 sm:max-w-2xl">
        <SheetHeader className="border-b border-border px-6 py-4">
          <SheetTitle className="flex items-center gap-2">
            <FileCode2 aria-hidden="true" className="h-5 w-5 text-brand-ink" />
            <span>Raw Payload Snippet</span>
          </SheetTitle>
          <SheetDescription>
            {target?.label ??
              'Byte-range preview read directly from archived source storage.'}
          </SheetDescription>
        </SheetHeader>

        {target ? <RawSnippetSheetBody key={bodyKey} target={target} onClose={onClose} /> : null}
      </SheetContent>
    </Sheet>
  );
}
