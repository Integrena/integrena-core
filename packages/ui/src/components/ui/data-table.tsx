import {
  type ColumnDef,
  type ExpandedState,
  flexRender,
  getCoreRowModel,
  getExpandedRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  type OnChangeFn,
  type PaginationState,
  type Table as ReactTable,
  type Row,
  type RowData,
  type SortingState,
  useReactTable,
} from '@tanstack/react-table';
import { AlertTriangle } from 'lucide-react';
import type React from 'react';
import { Fragment, useEffect, useRef, useState } from 'react';
import { cn } from '../../lib/utils';
import { Button } from './button';
import { DataTablePagination, DEFAULT_PAGE_SIZE_OPTIONS } from './data-table-pagination';
import { DataTableToolbar } from './data-table-toolbar';
import { Skeleton } from './skeleton';

export interface DataTableColumnMeta {
  readonly className?: string;
  readonly headerClassName?: string;
  readonly cellClassName?: string;
  readonly stopRowClick?: boolean;
}

declare module '@tanstack/react-table' {
  // Type parameters must match @tanstack/react-table's ColumnMeta declaration
  interface ColumnMeta<TData extends RowData, TValue> extends DataTableColumnMeta {
    readonly _dataTypeBrand?: TData;
    readonly _valueTypeBrand?: TValue;
  }
}

export const DATA_TABLE_GRID_WRAPPER_CLASS =
  'overflow-hidden rounded-lg border border-border bg-card text-card-foreground shadow-2xs';

export const DATA_TABLE_GRID_CLASS =
  'border-separate border-spacing-0 [&_thead_th]:border-b [&_thead_th]:border-r [&_thead_th]:border-border/80 [&_thead_th:last-child]:border-r-0 [&_thead_th]:bg-muted [&_tbody_td]:border-b [&_tbody_td]:border-r [&_tbody_td]:border-border/60 [&_tbody_td:last-child]:border-r-0 [&_tbody_tr:last-child_td]:border-b-0';

const DATA_TABLE_PLAIN_WRAPPER_CLASS =
  'overflow-hidden rounded-lg border border-border bg-card text-card-foreground';

const DATA_TABLE_PLAIN_CLASS =
  'border-separate border-spacing-0 [&_thead_th]:border-b [&_thead_th]:border-border [&_thead_th]:bg-muted [&_tbody_td]:border-b [&_tbody_td]:border-border/70 [&_tbody_tr:last-child_td]:border-b-0';

const DEFAULT_STICKY_MAX_HEIGHT = 'calc(100vh - 260px)';

export type EmptyTableKind = 'none' | 'empty' | 'filtered_empty';

export function resolveEmptyTableKind(
  filteredCount: number,
  unfilteredCount: number,
  hasActiveFilters: boolean,
): EmptyTableKind {
  if (filteredCount > 0) return 'none';
  if (hasActiveFilters || unfilteredCount > 0) return 'filtered_empty';
  return 'empty';
}

export { DataTableColumnHeader, type DataTableColumnHeaderProps } from './data-table-column-header';

export function isSafeNavigationHref(href: string): boolean {
  const trimmed = href.trim();
  if (!trimmed) return false;
  if (trimmed.startsWith('/') && !trimmed.startsWith('//')) {
    return true;
  }
  try {
    const parsed = new URL(trimmed);
    return parsed.protocol === 'https:' || parsed.protocol === 'http:';
  } catch {
    return false;
  }
}

export function shouldShowPagination(
  totalItems: number,
  initialPageSize: number,
  currentPageSize: number,
): boolean {
  return totalItems > Math.min(initialPageSize, currentPageSize);
}

function isInteractiveTarget(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  return Boolean(
    target.closest(
      'button, a, input, select, textarea, [role="switch"], [role="checkbox"], [role="combobox"], [role="menuitem"]',
    ),
  );
}

interface DataTableSharedProps<TData> {
  readonly ariaLabel?: string;
  readonly variant?: 'grid' | 'plain';
  readonly density?: 'comfortable' | 'compact';
  /**
   * Maximum scroll container height (defaults to `"calc(100vh - 260px)"` for a sticky,
   * opaque header when content overflows). Pass `"none"` to disable vertical scrolling
   * and sticky header behavior.
   */
  readonly maxHeight?: string;
  readonly isLoading?: boolean;
  readonly skeletonRows?: number;
  readonly errorMessage?: string | null;
  readonly onRetry?: () => void;
  readonly searchValue?: string;
  readonly onSearchChange?: (value: string) => void;
  readonly searchPlaceholder?: string;
  readonly searchAriaLabel?: string;
  readonly filterSlot?: React.ReactNode;
  readonly hasActiveFilters?: boolean;
  readonly onClearFilters?: () => void;
  readonly toolbarRight?: React.ReactNode;
  readonly emptyIcon?: React.ReactNode;
  readonly emptyTitle?: string;
  readonly emptyDescription?: string;
  readonly emptyAction?: React.ReactNode;
  readonly noMatchesTitle?: string;
  readonly renderExpandedRow?: (row: Row<TData>) => React.ReactNode;
  readonly getGroupBoundary?: (row: Row<TData>, prevRow: Row<TData>) => boolean;
  readonly getRowClassName?: (row: TData) => string | undefined;
  /**
   * Optional URL resolver for a row so Cmd+Click / Ctrl+Click opens in a new browser tab
   * while regular clicks invoke `onRowClick`.
   */
  readonly getRowHref?: (row: TData) => string | undefined;
}

/**
 * Controlled mode: caller owns the TanStack `table` instance (e.g. server-paginated,
 * expandable, or grouped operational feeds).
 */
export interface ControlledDataTableProps<TData> extends DataTableSharedProps<TData> {
  readonly table: ReactTable<TData>;
  readonly columnsLength: number;
  readonly dataLength: number;
  readonly totalUnfilteredCount?: number;
  readonly onRowClick?: (row: Row<TData>) => void;
  readonly pagination?: {
    readonly totalItems: number;
    readonly pageIndex: number;
    readonly pageSize: number;
    readonly onPageIndexChange: (nextPageIndex: number) => void;
    readonly onPageSizeChange?: (nextPageSize: number) => void;
  };
}

/**
 * Managed mode: platform-standard declarative table for operational datasets.
 * Supports optional external sorting/pagination state for URL persistence or server-side orchestration.
 */
export interface ManagedDataTableProps<TData> extends DataTableSharedProps<TData> {
  readonly table?: undefined;
  readonly data: readonly TData[];
  readonly columns: readonly ColumnDef<TData, unknown>[];
  readonly getRowId: (row: TData) => string;
  readonly ariaLabel: string;
  readonly emptyTitle: string;
  readonly totalUnfilteredCount?: number;
  /**
   * Pass a serialized key representing active filter/search criteria so pagination
   * resets cleanly to Page 1 whenever filter criteria change.
   */
  readonly filterResetKey?: string;
  readonly initialSorting?: SortingState;
  readonly sorting?: SortingState;
  readonly onSortingChange?: OnChangeFn<SortingState>;
  readonly pageSize?: number;
  readonly pagination?: PaginationState;
  readonly onPaginationChange?: OnChangeFn<PaginationState>;
  readonly manualSorting?: boolean;
  readonly manualPagination?: boolean;
  readonly totalRowCount?: number;
  readonly onRowClick?: (row: TData) => void;
}

export type DataTableProps<TData> = ControlledDataTableProps<TData> | ManagedDataTableProps<TData>;

interface UnifiedTableViewProps<TData> extends DataTableSharedProps<TData> {
  readonly table: ReactTable<TData>;
  readonly columnCount: number;
  readonly filteredCount: number;
  readonly unfilteredCount: number;
  readonly density: 'comfortable' | 'compact';
  readonly onActivateRow?: (row: Row<TData>, event: React.MouseEvent | React.KeyboardEvent) => void;
  readonly paginationFooter?: {
    readonly totalItems: number;
    readonly pageIndex: number;
    readonly pageSize: number;
    readonly onPageIndexChange: (nextPageIndex: number) => void;
    readonly onPageSizeChange?: (nextPageSize: number) => void;
  } | null;
}

/**
 * Single unified rendering core shared by both Controlled and Managed modes.
 * Eliminates dual-architecture drift across grid styling, skeletons, aria-sort,
 * error/empty states, expandable rows, grouping, and pagination.
 */
function UnifiedDataTableView<TData>({
  table,
  columnCount,
  filteredCount,
  unfilteredCount,
  density,
  ariaLabel,
  variant = 'grid',
  maxHeight,
  isLoading = false,
  skeletonRows = 4,
  errorMessage,
  onRetry,
  searchValue,
  onSearchChange,
  searchPlaceholder,
  searchAriaLabel,
  filterSlot,
  hasActiveFilters = false,
  onClearFilters,
  toolbarRight,
  emptyIcon,
  emptyTitle = 'No results.',
  emptyDescription,
  emptyAction,
  noMatchesTitle = 'No matching results',
  renderExpandedRow,
  getGroupBoundary,
  getRowClassName,
  getRowHref,
  onActivateRow,
  paginationFooter,
}: UnifiedTableViewProps<TData>) {
  const controlsDisabled = isLoading || Boolean(errorMessage);
  const rows = table.getRowModel().rows;
  const isInteractive = Boolean(renderExpandedRow || onActivateRow || getRowHref);
  const wrapperClass =
    variant === 'grid' ? DATA_TABLE_GRID_WRAPPER_CLASS : DATA_TABLE_PLAIN_WRAPPER_CLASS;
  const tableClass = variant === 'grid' ? DATA_TABLE_GRID_CLASS : DATA_TABLE_PLAIN_CLASS;
  const headerPadding = density === 'compact' ? 'h-9 px-3' : 'px-4 py-2.5';
  const cellPadding = density === 'compact' ? 'h-10 px-3 py-1.5' : 'px-4 py-3';
  const resolvedMaxHeight =
    maxHeight === 'none' ? undefined : (maxHeight ?? DEFAULT_STICKY_MAX_HEIGHT);
  const hasStickyHeader = Boolean(resolvedMaxHeight);
  const visibleLeafCols = table.getVisibleLeafColumns();
  const visibleColSpan = Math.max(visibleLeafCols.length, columnCount, 1);
  const emptyKind = resolveEmptyTableKind(filteredCount, unfilteredCount, hasActiveFilters);

  const handleRowActivation = (
    row: Row<TData>,
    event: React.MouseEvent<HTMLTableRowElement> | React.KeyboardEvent<HTMLTableRowElement>,
  ) => {
    if (isInteractiveTarget(event.target)) return;

    if (getRowHref && 'metaKey' in event && (event.metaKey || event.ctrlKey)) {
      const href = getRowHref(row.original);
      if (href && isSafeNavigationHref(href)) {
        window.open(href, '_blank', 'noopener,noreferrer');
        return;
      }
    }

    if (renderExpandedRow) {
      row.toggleExpanded();
      return;
    }

    if (onActivateRow) {
      onActivateRow(row, event);
      return;
    }

    if (getRowHref) {
      const href = getRowHref(row.original);
      if (href && isSafeNavigationHref(href)) {
        window.location.assign(href);
      }
    }
  };

  return (
    <div className="space-y-3">
      <DataTableToolbar
        searchValue={searchValue}
        onSearchChange={onSearchChange}
        searchPlaceholder={searchPlaceholder}
        searchAriaLabel={searchAriaLabel}
        filterSlot={filterSlot}
        hasActiveFilters={hasActiveFilters}
        onClearFilters={onClearFilters}
        rightSlot={toolbarRight}
        disabled={controlsDisabled}
      />

      <div className={wrapperClass}>
        <div
          role="region"
          tabIndex={0}
          aria-label={ariaLabel ?? emptyTitle}
          style={resolvedMaxHeight ? { maxHeight: resolvedMaxHeight } : undefined}
          className={cn(
            'scrollbar-thin max-w-full overflow-x-auto',
            hasStickyHeader && 'overflow-y-auto',
          )}
        >
          <table className={cn('w-full caption-bottom text-left text-sm', tableClass)}>
            <thead>
              {table.getHeaderGroups().map((headerGroup) => (
                <tr
                  key={headerGroup.id}
                  className="text-xs font-medium uppercase tracking-wider text-muted-foreground"
                >
                  {headerGroup.headers.map((header) => {
                    const meta = header.column.columnDef.meta;
                    const sorted = header.column.getIsSorted();
                    const ariaSort =
                      !isLoading && !errorMessage && filteredCount > 0
                        ? sorted === 'asc'
                          ? 'ascending'
                          : sorted === 'desc'
                            ? 'descending'
                            : header.column.getCanSort()
                              ? 'none'
                              : undefined
                        : undefined;
                    return (
                      <th
                        key={header.id}
                        scope="col"
                        aria-sort={ariaSort}
                        style={
                          header.column.columnDef.size !== undefined
                            ? { width: header.column.columnDef.size }
                            : undefined
                        }
                        className={cn(
                          'whitespace-nowrap text-left align-middle',
                          hasStickyHeader && 'sticky top-0 z-10',
                          headerPadding,
                          meta?.headerClassName ?? meta?.className,
                        )}
                      >
                        {header.isPlaceholder
                          ? null
                          : flexRender(header.column.columnDef.header, header.getContext())}
                      </th>
                    );
                  })}
                </tr>
              ))}
            </thead>
            <tbody>
              {isLoading ? (
                Array.from({ length: skeletonRows }, (_, rowIdx) => (
                  <tr key={rowIdx}>
                    {visibleLeafCols.map((col, colIdx) => {
                      const meta = col.columnDef.meta;
                      return (
                        <td
                          key={col.id}
                          className={cn('align-middle', cellPadding, meta?.cellClassName)}
                        >
                          <Skeleton
                            className={cn(
                              'h-4 rounded-sm',
                              colIdx === 0
                                ? 'w-36'
                                : colIdx === visibleLeafCols.length - 1
                                  ? 'ml-auto w-8'
                                  : 'w-24',
                            )}
                          />
                        </td>
                      );
                    })}
                  </tr>
                ))
              ) : errorMessage ? (
                <tr>
                  <td colSpan={visibleColSpan} className="px-6 py-12 text-center">
                    <div
                      role="alert"
                      className="mx-auto flex max-w-md flex-col items-center justify-center gap-3 rounded-lg border border-destructive/30 bg-destructive/5 px-6 py-6"
                    >
                      <AlertTriangle aria-hidden="true" className="h-5 w-5 text-destructive" />
                      <p className="text-sm font-medium text-foreground">{errorMessage}</p>
                      {onRetry ? (
                        <Button type="button" variant="outline" size="sm" onClick={onRetry}>
                          Retry
                        </Button>
                      ) : null}
                    </div>
                  </td>
                </tr>
              ) : emptyKind === 'filtered_empty' ? (
                <tr>
                  <td colSpan={visibleColSpan} className="px-6 py-14 text-center">
                    <div className="flex flex-col items-center justify-center gap-3">
                      <p className="text-sm font-medium text-foreground">{noMatchesTitle}</p>
                      {hasActiveFilters && onClearFilters ? (
                        <Button type="button" variant="outline" size="sm" onClick={onClearFilters}>
                          Clear filters
                        </Button>
                      ) : null}
                    </div>
                  </td>
                </tr>
              ) : emptyKind === 'empty' ? (
                <tr>
                  <td colSpan={visibleColSpan} className="px-6 py-14 text-center">
                    <div className="flex flex-col items-center justify-center gap-2.5">
                      {emptyIcon ? <div className="text-muted-foreground">{emptyIcon}</div> : null}
                      <p className="text-sm font-medium text-foreground">{emptyTitle}</p>
                      {emptyDescription ? (
                        <p className="max-w-sm text-xs text-muted-foreground">{emptyDescription}</p>
                      ) : null}
                      {emptyAction ? <div className="mt-1">{emptyAction}</div> : null}
                    </div>
                  </td>
                </tr>
              ) : (
                rows.map((row, index) => {
                  const previousRow = index > 0 ? rows[index - 1] : undefined;
                  const isNewGroup = Boolean(
                    getGroupBoundary && previousRow && getGroupBoundary(row, previousRow),
                  );
                  const isSelectedOrExpanded = row.getIsExpanded() || row.getIsSelected();
                  const showExpandedContent = Boolean(renderExpandedRow && row.getIsExpanded());
                  const extraClass = getRowClassName ? getRowClassName(row.original) : undefined;

                  return (
                    <Fragment key={row.id}>
                      {isNewGroup ? (
                        <tr>
                          <td colSpan={visibleColSpan} className="h-1 border-b-0 bg-muted/50 p-0" />
                        </tr>
                      ) : null}
                      <tr
                        tabIndex={isInteractive ? 0 : undefined}
                        onClick={isInteractive ? (e) => handleRowActivation(row, e) : undefined}
                        onKeyDown={
                          isInteractive
                            ? (e) => {
                                if (isInteractiveTarget(e.target)) return;
                                if (e.key === 'Enter' || e.key === ' ') {
                                  e.preventDefault();
                                  handleRowActivation(row, e);
                                }
                              }
                            : undefined
                        }
                        className={cn(
                          'group transition-colors duration-150',
                          isInteractive &&
                            'cursor-pointer hover:bg-muted/40 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring',
                          isSelectedOrExpanded && 'bg-muted',
                          extraClass,
                        )}
                      >
                        {row.getVisibleCells().map((cell) => {
                          const meta = cell.column.columnDef.meta;
                          return (
                            <td
                              key={cell.id}
                              onClick={meta?.stopRowClick ? (e) => e.stopPropagation() : undefined}
                              className={cn(
                                'align-middle text-foreground',
                                cellPadding,
                                density === 'compact' && 'whitespace-nowrap',
                                meta?.cellClassName,
                              )}
                            >
                              {flexRender(cell.column.columnDef.cell, cell.getContext())}
                            </td>
                          );
                        })}
                      </tr>
                      {showExpandedContent && renderExpandedRow ? (
                        <tr>
                          <td colSpan={visibleColSpan} className="p-0">
                            {renderExpandedRow(row)}
                          </td>
                        </tr>
                      ) : null}
                    </Fragment>
                  );
                })
              )}
            </tbody>
          </table>
        </div>

        {!isLoading && !errorMessage && filteredCount > 0 && paginationFooter ? (
          <DataTablePagination {...paginationFooter} />
        ) : null}
      </div>
    </div>
  );
}

function ManagedDataTable<TData>({
  data,
  columns,
  getRowId,
  initialSorting = [],
  sorting: controlledSorting,
  onSortingChange: controlledOnSortingChange,
  pageSize = 20,
  pagination: controlledPagination,
  onPaginationChange: controlledOnPaginationChange,
  manualSorting = false,
  manualPagination = false,
  totalRowCount,
  totalUnfilteredCount,
  filterResetKey,
  onRowClick,
  ...sharedProps
}: ManagedDataTableProps<TData>) {
  const [internalSorting, setInternalSorting] = useState<SortingState>(initialSorting);
  const [internalExpanded, setInternalExpanded] = useState<ExpandedState>({});
  const [internalPagination, setInternalPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize,
  });

  const sorting = controlledSorting ?? internalSorting;
  const setSorting = controlledOnSortingChange ?? setInternalSorting;
  const pagination = controlledPagination ?? internalPagination;
  const setPagination = controlledOnPaginationChange ?? setInternalPagination;

  // Reset to page 0 whenever search or filter criteria change
  const effectiveFilterKey = filterResetKey ?? sharedProps.searchValue ?? '';
  const prevFilterKeyRef = useRef(effectiveFilterKey);
  useEffect(() => {
    if (prevFilterKeyRef.current !== effectiveFilterKey) {
      prevFilterKeyRef.current = effectiveFilterKey;
      setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
    }
  }, [effectiveFilterKey, setPagination]);

  const totalItems = totalRowCount ?? data.length;

  // Also clamp pageIndex if total rows shrink below the current page window (skip while loading)
  useEffect(() => {
    if (sharedProps.isLoading) return;
    setPagination((prev) => {
      const maxPage = Math.max(0, Math.ceil(totalItems / prev.pageSize) - 1);
      if (prev.pageIndex <= maxPage) return prev;
      return { ...prev, pageIndex: maxPage };
    });
  }, [sharedProps.isLoading, totalItems, setPagination]);

  const hasExpandableRows = Boolean(sharedProps.renderExpandedRow);

  const table = useReactTable({
    data: data as TData[],
    columns: columns as ColumnDef<TData, unknown>[],
    getRowId,
    state: {
      sorting,
      pagination,
      ...(hasExpandableRows ? { expanded: internalExpanded } : {}),
    },
    onSortingChange: setSorting,
    onPaginationChange: setPagination,
    ...(hasExpandableRows
      ? {
          onExpandedChange: setInternalExpanded,
          getExpandedRowModel: getExpandedRowModel(),
          getRowCanExpand: () => true,
        }
      : {}),
    getCoreRowModel: getCoreRowModel(),
    ...(manualSorting ? { manualSorting: true } : { getSortedRowModel: getSortedRowModel() }),
    ...(manualPagination
      ? {
          manualPagination: true,
          pageCount: Math.max(1, Math.ceil(totalItems / pagination.pageSize)),
        }
      : { getPaginationRowModel: getPaginationRowModel() }),
    autoResetPageIndex: false,
  });

  const showPagination =
    !sharedProps.isLoading &&
    !sharedProps.errorMessage &&
    shouldShowPagination(totalItems, pageSize, pagination.pageSize);

  return (
    <UnifiedDataTableView
      {...sharedProps}
      table={table}
      columnCount={columns.length}
      filteredCount={totalItems}
      unfilteredCount={totalUnfilteredCount ?? totalItems}
      density={sharedProps.density ?? 'comfortable'}
      onActivateRow={
        onRowClick
          ? (row) => onRowClick(row.original)
          : hasExpandableRows
            ? (row) => row.toggleExpanded()
            : undefined
      }
      paginationFooter={
        showPagination
          ? {
              totalItems,
              pageIndex: pagination.pageIndex,
              pageSize: pagination.pageSize,
              onPageIndexChange: (nextIndex) =>
                setPagination((prev) => ({ ...prev, pageIndex: nextIndex })),
              onPageSizeChange: (nextSize) => setPagination({ pageIndex: 0, pageSize: nextSize }),
            }
          : null
      }
    />
  );
}

export function DataTable<TData>(props: ControlledDataTableProps<TData>): React.JSX.Element;
export function DataTable<TData>(props: ManagedDataTableProps<TData>): React.JSX.Element;
export function DataTable<TData>(props: DataTableProps<TData>): React.JSX.Element {
  if (props.table !== undefined) {
    const {
      table,
      columnsLength,
      dataLength,
      totalUnfilteredCount,
      onRowClick,
      pagination,
      variant = 'grid',
      ...sharedProps
    } = props;
    return (
      <UnifiedDataTableView
        {...sharedProps}
        variant={variant}
        table={table}
        columnCount={columnsLength}
        filteredCount={dataLength}
        unfilteredCount={totalUnfilteredCount ?? dataLength}
        density={sharedProps.density ?? 'compact'}
        onActivateRow={onRowClick ? (row) => onRowClick(row) : undefined}
        paginationFooter={
          pagination &&
          shouldShowPagination(
            pagination.totalItems,
            DEFAULT_PAGE_SIZE_OPTIONS[0],
            pagination.pageSize,
          )
            ? pagination
            : null
        }
      />
    );
  }

  return <ManagedDataTable {...props} />;
}
