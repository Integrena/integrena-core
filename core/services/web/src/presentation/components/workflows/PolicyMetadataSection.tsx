import {
  FormGrid,
  FormRow,
  FormSection,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Switch,
} from '@integrena/ui';
import React, { useId } from 'react';
import type { PolicyTypeDescriptor } from '../../../domain';
import { PolicyScopeEditor, type ScopeEntry } from './PolicyScopeEditor';

export interface PolicyMetadataSectionProps {
  readonly panelTitle: string;
  readonly descriptionHint: string;
  readonly isEditing: boolean;
  readonly canOperate: boolean;
  readonly policyTypes: readonly PolicyTypeDescriptor[];
  readonly name: string;
  readonly policyKey: string;
  readonly policyType: string;
  readonly isActive: boolean;
  readonly description: string;
  readonly scopeEntries: readonly ScopeEntry[];
  readonly onNameChange: (name: string) => void;
  readonly onPolicyKeyChange: (key: string) => void;
  readonly onPolicyTypeChange: (type: string) => void;
  readonly onIsActiveChange: (active: boolean) => void;
  readonly onDescriptionChange: (desc: string) => void;
  readonly onScopeEntriesChange: (entries: readonly ScopeEntry[]) => void;
}

export function PolicyMetadataSection({
  panelTitle,
  descriptionHint,
  isEditing,
  canOperate,
  policyTypes,
  name,
  policyKey,
  policyType,
  isActive,
  description,
  scopeEntries,
  onNameChange,
  onPolicyKeyChange,
  onPolicyTypeChange,
  onIsActiveChange,
  onDescriptionChange,
  onScopeEntriesChange,
}: PolicyMetadataSectionProps): React.JSX.Element {
  const idPrefix = useId();
  const nameId = `${idPrefix}-name`;
  const keyId = `${idPrefix}-key`;
  const typeId = `${idPrefix}-type`;
  const activeId = `${idPrefix}-active`;
  const descId = `${idPrefix}-desc`;

  return (
    <FormSection title={panelTitle} description={descriptionHint}>
      <div className="space-y-4">
        <FormGrid>
          <FormRow label="Policy Name" htmlFor={nameId}>
            <Input
              id={nameId}
              value={name}
              disabled={!canOperate}
              placeholder="e.g. Commercial Credit Disconnect"
              onChange={(e) => onNameChange(e.target.value)}
            />
          </FormRow>
          <FormRow label="Policy Key (Immutable Slug)" htmlFor={keyId}>
            <Input
              id={keyId}
              value={policyKey}
              disabled={isEditing || !canOperate}
              placeholder="commercial_credit_disconnect"
              onChange={(e) => onPolicyKeyChange(e.target.value)}
            />
          </FormRow>
          <FormRow label="Policy Type" htmlFor={typeId}>
            <Select
              value={policyType}
              disabled={isEditing || !canOperate}
              onValueChange={onPolicyTypeChange}
            >
              <SelectTrigger id={typeId}>
                <SelectValue placeholder="Choose policy type" />
              </SelectTrigger>
              <SelectContent>
                {policyTypes.map((t) => (
                  <SelectItem key={t.policyType} value={t.policyType}>
                    {t.displayName}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </FormRow>
          <div className="flex items-center justify-between rounded-md border border-border px-3.5 py-2">
            <div className="space-y-0.5 pr-3">
              <Label htmlFor={activeId} className="text-sm font-medium">
                Policy Active
              </Label>
              <p className="text-xs text-muted-foreground">
                Inactive policies are ignored by running workflows.
              </p>
            </div>
            <Switch
              id={activeId}
              checked={isActive}
              disabled={!canOperate}
              onCheckedChange={onIsActiveChange}
            />
          </div>
          <div className="sm:col-span-2">
            <FormRow label="Description" htmlFor={descId}>
              <Input
                id={descId}
                value={description}
                disabled={!canOperate}
                placeholder="Describe which meters, tariffs, or workflows use this policy"
                onChange={(e) => onDescriptionChange(e.target.value)}
              />
            </FormRow>
          </div>
        </FormGrid>

        <PolicyScopeEditor
          entries={scopeEntries}
          disabled={!canOperate}
          onChange={onScopeEntriesChange}
        />
      </div>
    </FormSection>
  );
}
