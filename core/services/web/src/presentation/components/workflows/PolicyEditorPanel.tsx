import { type ApiProblem, Badge, Button, Input, Label } from '@integrena/ui';
import { ArrowLeft, Save } from 'lucide-react';
import React, { useEffect, useId, useMemo, useState } from 'react';
import type {
  CreatePolicyCommand,
  PolicyRecord,
  PolicyTypeDescriptor,
  UpdatePolicyCommand,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { DynamicPolicyConfigFields } from './DynamicPolicyConfigFields';
import { PolicyMetadataSection } from './PolicyMetadataSection';
import { entriesToScopeJson, type ScopeEntry, scopeJsonToEntries } from './PolicyScopeEditor';
import { validatePolicyConfigFields } from './PolicyTimeRangesField';

function slugifyPolicyKey(name: string): string {
  return name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .slice(0, 62);
}

export interface PolicyEditorPanelProps {
  readonly policyTypes: readonly PolicyTypeDescriptor[];
  readonly existingPolicy: PolicyRecord | null;
  readonly canOperate: boolean;
  readonly isSaving: boolean;
  readonly problem?: ApiProblem | null;
  readonly onCancel: () => void;
  readonly onCreate: (command: CreatePolicyCommand) => Promise<boolean>;
  readonly onUpdate: (command: UpdatePolicyCommand) => Promise<boolean>;
}

export function PolicyEditorPanel({
  policyTypes,
  existingPolicy,
  canOperate,
  isSaving,
  problem = null,
  onCancel,
  onCreate,
  onUpdate,
}: PolicyEditorPanelProps): React.JSX.Element {
  const reasonId = useId();
  const isEditing = existingPolicy !== null;
  const initialType = existingPolicy?.policyType ?? policyTypes[0]?.policyType ?? '';
  const initialDescriptor = policyTypes.find((t) => t.policyType === initialType) ?? null;

  const [policyType, setPolicyType] = useState(initialType);
  const [name, setName] = useState(existingPolicy?.name ?? '');
  const [policyKey, setPolicyKey] = useState(existingPolicy?.policyKey ?? '');
  const [keyManuallyEdited, setKeyManuallyEdited] = useState(isEditing);
  const [description, setDescription] = useState(existingPolicy?.description ?? '');
  const [isActive, setIsActive] = useState(existingPolicy?.isActive ?? true);
  const [scopeEntries, setScopeEntries] = useState<readonly ScopeEntry[]>(() =>
    scopeJsonToEntries(existingPolicy?.scopeJson ?? {}),
  );
  const [config, setConfig] = useState<Record<string, unknown>>(() => ({
    ...initialDescriptor?.defaultConfig,
    ...existingPolicy?.configJson,
  }));
  const [reason, setReason] = useState(
    isEditing ? 'Updated policy configuration' : 'Created policy configuration',
  );
  const [validationError, setValidationError] = useState<string | null>(null);

  useEffect(() => {
    if (!isEditing && !policyType && policyTypes.length > 0) {
      const first = policyTypes[0];
      if (first) {
        setPolicyType(first.policyType);
        setConfig({ ...first.defaultConfig });
      }
    }
  }, [isEditing, policyType, policyTypes]);

  const activeDescriptor = useMemo(
    () => policyTypes.find((t) => t.policyType === policyType) ?? null,
    [policyTypes, policyType],
  );

  const handlePolicyTypeChange = (nextType: string): void => {
    setPolicyType(nextType);
    const nextDesc = policyTypes.find((t) => t.policyType === nextType);
    if (nextDesc) setConfig({ ...nextDesc.defaultConfig });
  };

  const handleNameChange = (nextName: string): void => {
    setName(nextName);
    if (!keyManuallyEdited && !isEditing) {
      setPolicyKey(slugifyPolicyKey(nextName));
    }
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setValidationError(null);
    if (!name.trim()) {
      setValidationError('Policy Name is required.');
      return;
    }
    if (!isEditing && policyKey.trim().length < 2) {
      setValidationError('Policy Key must be at least 2 lowercase characters.');
      return;
    }
    if (!policyType) {
      setValidationError('Select a Policy Type.');
      return;
    }
    if (activeDescriptor) {
      const cfgError = validatePolicyConfigFields(activeDescriptor.fields, config);
      if (cfgError) {
        setValidationError(cfgError);
        return;
      }
    }
    if (reason.trim().length < 5) {
      setValidationError('Provide a brief audit reason (minimum 5 characters).');
      return;
    }

    const scopeJson = entriesToScopeJson(scopeEntries);
    const succeeded = isEditing
      ? await onUpdate({
          policyId: existingPolicy.id,
          name: name.trim(),
          description: description.trim(),
          scopeJson,
          configJson: config,
          isActive,
          reason: reason.trim(),
        })
      : await onCreate({
          policyKey: policyKey.trim().toLowerCase(),
          name: name.trim(),
          policyType,
          description: description.trim(),
          scopeJson,
          configJson: config,
          isActive,
          reason: reason.trim(),
        });
    if (succeeded) onCancel();
  };

  const panelTitle = isEditing
    ? canOperate
      ? `Edit Policy: ${existingPolicy.name}`
      : `View Policy: ${existingPolicy.name}`
    : 'Create Policy';

  return (
    <form onSubmit={(e) => void handleSubmit(e)} className="space-y-5">
      <div className="flex items-center justify-between">
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="gap-1.5"
          disabled={isSaving}
          onClick={onCancel}
        >
          <ArrowLeft aria-hidden="true" className="h-4 w-4" />
          <span>Back to Policies</span>
        </Button>
        {isEditing ? <Badge variant="outline">Version {existingPolicy.version}</Badge> : null}
      </div>

      <ApiProblemBanner problem={problem} />

      <PolicyMetadataSection
        panelTitle={panelTitle}
        descriptionHint={
          activeDescriptor?.description ??
          'Name your policy, choose a policy type, and configure its rules.'
        }
        isEditing={isEditing}
        canOperate={canOperate}
        policyTypes={policyTypes}
        name={name}
        policyKey={policyKey}
        policyType={policyType}
        isActive={isActive}
        description={description}
        scopeEntries={scopeEntries}
        onNameChange={handleNameChange}
        onPolicyKeyChange={(nextKey) => {
          setKeyManuallyEdited(true);
          setPolicyKey(nextKey);
        }}
        onPolicyTypeChange={handlePolicyTypeChange}
        onIsActiveChange={setIsActive}
        onDescriptionChange={setDescription}
        onScopeEntriesChange={setScopeEntries}
      />

      {activeDescriptor ? (
        <DynamicPolicyConfigFields
          fields={activeDescriptor.fields}
          config={config}
          disabled={!canOperate}
          onChange={(k, v) => setConfig((prev) => ({ ...prev, [k]: v }))}
        />
      ) : null}

      {canOperate ? (
        <div className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4 sm:flex-row sm:items-end sm:justify-between">
          <div className="flex-1">
            <Label htmlFor={reasonId} className="text-xs font-medium text-muted-foreground">
              Audit Reason
            </Label>
            <Input
              id={reasonId}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
              className="mt-1"
            />
          </div>
          <div className="flex items-center gap-2">
            <Button type="button" variant="outline" disabled={isSaving} onClick={onCancel}>
              Cancel
            </Button>
            <Button type="submit" disabled={isSaving} className="gap-1.5">
              <Save aria-hidden="true" className="h-4 w-4" />
              <span>{isSaving ? 'Saving...' : isEditing ? 'Save Policy' : 'Create Policy'}</span>
            </Button>
          </div>
        </div>
      ) : null}
      {validationError ? (
        <p role="alert" className="text-xs font-medium text-destructive">
          {validationError}
        </p>
      ) : null}
    </form>
  );
}
