import type { PaginationState } from '@tanstack/react-table';
import React, { useEffect, useState } from 'react';
import { useConnectionEntityRecords, useDebouncedValue } from '../../../../application';
import {
  canonicalEntityTypeToDataKey,
  CanonicalSyncEntityType,
  type ConnectionEntityConfig,
  DataEntityStorageTier,
} from '../../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, EntityRecordsGrid } from '../../../shared';
import { DEFAULT_PAGE_SIZE } from './entity-helpers';

export interface EntityDataTabProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly schemaPrimaryKey: string | null;
  readonly onUnfilteredTotalChange: (total: number) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityDataTab({
  connectionId,
  entity,
  schemaPrimaryKey,
  onUnfilteredTotalChange,
  onNavigate,
}: EntityDataTabProps): React.JSX.Element {
  const [dataSearch, setDataSearch] = useState('');
  const debouncedDataSearch = useDebouncedValue(dataSearch.trim(), 250);
  const [dataPagination, setDataPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  useEffect(() => {
    setDataSearch('');
    setDataPagination({ pageIndex: 0, pageSize: DEFAULT_PAGE_SIZE });
  }, [connectionId, entity.id]);

  const recordsQuery = useConnectionEntityRecords({
    connectionId,
    entityId: entity.id,
    query: debouncedDataSearch || undefined,
    limit: dataPagination.pageSize,
    offset: dataPagination.pageIndex * dataPagination.pageSize,
  });

  const recordsData = recordsQuery.data;
  useEffect(() => {
    if (!debouncedDataSearch && recordsData) {
      onUnfilteredTotalChange(recordsData.totalCount);
    }
  }, [debouncedDataSearch, onUnfilteredTotalChange, recordsData]);

  const dataEntityKey = canonicalEntityTypeToDataKey(entity.canonicalEntityType) ?? '';
  const storageTier =
    entity.canonicalEntityType === CanonicalSyncEntityType.INTERVAL_READINGS
      ? DataEntityStorageTier.LAKEHOUSE_PARQUET
      : DataEntityStorageTier.POSTGRES;
  const recordColumns = recordsData?.columns ?? [];

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={recordsQuery.problem}
        onRetry={() => void recordsQuery.refetch()}
      />
      <EntityRecordsGrid
        entityKey={recordsData?.entityKey ?? dataEntityKey}
        entityLabel={entity.sourceEntityName}
        primaryKey={recordColumns.find((col) => col.primary)?.key ?? schemaPrimaryKey ?? 'id'}
        storageTier={storageTier}
        columns={recordColumns}
        piiMasked={Boolean(recordsData?.piiMasked)}
        rows={recordsData?.rows ?? []}
        totalCount={recordsData?.totalCount ?? 0}
        isLoading={recordsQuery.isLoading}
        pagination={dataPagination}
        onPaginationChange={setDataPagination}
        searchValue={dataSearch}
        onSearchChange={setDataSearch}
        filterResetKey={`${connectionId}|${entity.id}|${debouncedDataSearch}`}
        ariaLabel={`${entity.sourceEntityName} records`}
        onNavigate={onNavigate}
        onRecordSelect={(recordId) =>
          onNavigate({
            to: '/connections/$connectionId/entities/$entityId/records/$recordId',
            connectionId,
            entityId: entity.id,
            recordId,
          })
        }
      />
    </div>
  );
}
