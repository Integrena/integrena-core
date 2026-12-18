import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  useDiscoverConnectionEntities,
  useSaveConnectionEntities,
} from '../../../application';
import type { DiscoveredEntity } from '../../../domain';
import { buildDiscoveredEntitySaveInputs } from './entity-sync-helpers';

export function useDiscoverEntities(
  connectionId: string,
  open: boolean,
  onOpenChange: (open: boolean) => void,
) {
  const discoverMutation = useDiscoverConnectionEntities();
  const saveEntitiesMutation = useSaveConnectionEntities();
  const { mutateAsync: mutateDiscoverAsync, reset: resetDiscover } = discoverMutation;
  const { mutateAsync: mutateSaveAsync, reset: resetSave } = saveEntitiesMutation;

  const [discoverSearch, setDiscoverSearch] = useState('');
  const [discoveredItems, setDiscoveredItems] = useState<readonly DiscoveredEntity[]>([]);
  const [selectedNames, setSelectedNames] = useState<ReadonlySet<string>>(new Set());

  const requestIdRef = useRef(0);
  const isOpenRef = useRef(open);
  isOpenRef.current = open;

  useEffect(() => {
    requestIdRef.current += 1;
    setDiscoveredItems([]);
    setSelectedNames(new Set());
    setDiscoverSearch('');
    resetDiscover();
    resetSave();
  }, [connectionId, resetDiscover, resetSave]);

  const runDiscovery = useCallback(async (): Promise<void> => {
    const requestId = ++requestIdRef.current;
    resetDiscover();
    resetSave();
    setDiscoverSearch('');
    const res = await mutateDiscoverAsync(connectionId);
    if (requestId !== requestIdRef.current || !isOpenRef.current) return;
    if (res.ok) {
      setDiscoveredItems(res.value);
      setSelectedNames(
        new Set(
          res.value
            .filter((item) => !item.alreadySelected && item.canonicalEntityType !== null)
            .map((item) => item.name),
        ),
      );
    }
  }, [connectionId, mutateDiscoverAsync, resetDiscover, resetSave]);

  useEffect(() => {
    if (open) void runDiscovery();
    else requestIdRef.current += 1;
  }, [open, runDiscovery]);

  const filteredDiscovered = useMemo(() => {
    const q = discoverSearch.trim().toLowerCase();
    if (!q) return discoveredItems;
    return discoveredItems.filter(
      (item) =>
        item.name.toLowerCase().includes(q) ||
        (item.canonicalEntityType ?? '').toLowerCase().includes(q) ||
        item.primaryKey.toLowerCase().includes(q),
    );
  }, [discoverSearch, discoveredItems]);

  const availableDiscovered = useMemo(
    () => discoveredItems.filter((item) => !item.alreadySelected && item.canonicalEntityType !== null),
    [discoveredItems],
  );
  const selectableVisible = useMemo(
    () => filteredDiscovered.filter((item) => !item.alreadySelected && item.canonicalEntityType !== null),
    [filteredDiscovered],
  );
  const allVisibleSelected =
    selectableVisible.length > 0 && selectableVisible.every((item) => selectedNames.has(item.name));

  const handleClose = (): void => {
    if (saveEntitiesMutation.isPending) return;
    requestIdRef.current += 1;
    resetDiscover();
    resetSave();
    onOpenChange(false);
  };

  const handleToggleAll = (): void => {
    setSelectedNames((prev) => {
      const next = new Set(prev);
      for (const item of selectableVisible) {
        if (allVisibleSelected) next.delete(item.name);
        else next.add(item.name);
      }
      return next;
    });
  };

  const handleToggleOne = (entityName: string): void => {
    setSelectedNames((prev) => {
      const next = new Set(prev);
      if (next.has(entityName)) next.delete(entityName);
      else next.add(entityName);
      return next;
    });
  };

  const handleAddSelected = async (): Promise<void> => {
    const toSave = buildDiscoveredEntitySaveInputs(discoveredItems, selectedNames);
    if (toSave.length === 0) {
      handleClose();
      return;
    }
    resetDiscover();
    resetSave();
    const res = await mutateSaveAsync({ connectionId, entities: toSave });
    if (res.ok) onOpenChange(false);
  };

  const problem =
    (discoverMutation.data && !discoverMutation.data.ok ? discoverMutation.data.error : null) ??
    (saveEntitiesMutation.data && !saveEntitiesMutation.data.ok
      ? saveEntitiesMutation.data.error
      : null);

  return {
    discoverSearch,
    setDiscoverSearch,
    discoveredItems,
    filteredDiscovered,
    availableDiscovered,
    selectableVisible,
    selectedNames,
    allVisibleSelected,
    isDiscoverPending: discoverMutation.isPending,
    isSavePending: saveEntitiesMutation.isPending,
    problem,
    runDiscovery,
    handleClose,
    handleToggleAll,
    handleToggleOne,
    handleAddSelected,
  };
}
