import { Check, PlusCircle } from 'lucide-react';
import { useMemo } from 'react';
import { Badge } from './badge';
import { Button } from './button';
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from './command';
import { Popover, PopoverContent, PopoverTrigger } from './popover';

export interface FacetedFilterOption {
  readonly value: string;
  readonly label: string;
  readonly sublabel?: string;
  readonly count?: number;
}

export interface DataTableFacetedFilterProps {
  readonly title: string;
  readonly options: readonly FacetedFilterOption[];
  readonly selectedValues: ReadonlySet<string>;
  readonly onChange: (nextValues: Set<string>) => void;
  readonly disabled?: boolean;
  readonly searchable?: boolean;
}

export function matchesFacet(selected: ReadonlySet<string>, value: string): boolean {
  return selected.size === 0 || selected.has(value);
}

export function DataTableFacetedFilter({
  title,
  options,
  selectedValues,
  onChange,
  disabled = false,
  searchable,
}: DataTableFacetedFilterProps) {
  const showSearch = searchable ?? options.length > 5;

  const selectedOptions = useMemo(
    () => options.filter((opt) => selectedValues.has(opt.value)),
    [options, selectedValues],
  );

  const toggleValue = (value: string) => {
    const next = new Set(selectedValues);
    if (next.has(value)) {
      next.delete(value);
    } else {
      next.add(value);
    }
    onChange(next);
  };

  const clearAll = () => {
    if (selectedValues.size === 0) return;
    onChange(new Set());
  };

  return (
    <Popover>
      <PopoverTrigger asChild>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={disabled}
          className="h-8 border-dashed px-2.5 text-xs font-normal"
        >
          <PlusCircle aria-hidden="true" className="mr-1.5 h-3.5 w-3.5 text-muted-foreground" />
          <span className="font-medium text-foreground">{title}</span>
          {selectedOptions.length > 0 ? (
            <>
              <span aria-hidden="true" className="mx-2 h-3.5 w-px bg-border" />
              {selectedOptions.length > 2 ? (
                <Badge
                  variant="secondary"
                  className="rounded-sm px-1.5 py-0 font-mono text-[11px] font-normal tabular-nums"
                >
                  {selectedOptions.length} selected
                </Badge>
              ) : (
                <div className="flex items-center gap-1">
                  {selectedOptions.map((opt) => (
                    <Badge
                      key={opt.value}
                      variant="secondary"
                      className="max-w-28 truncate rounded-sm px-1.5 py-0 text-[11px] font-normal"
                    >
                      {opt.label}
                    </Badge>
                  ))}
                </div>
              )}
            </>
          ) : null}
        </Button>
      </PopoverTrigger>
      <PopoverContent align="start" className="w-60 p-0">
        <Command>
          {showSearch ? (
            <CommandInput placeholder={`Filter ${title.toLowerCase()}…`} className="h-9 text-xs" />
          ) : null}
          <CommandList>
            <CommandEmpty className="py-4 text-center text-xs text-muted-foreground">
              No matching {title.toLowerCase()}.
            </CommandEmpty>
            <CommandGroup>
              {options.map((opt) => {
                const isSelected = selectedValues.has(opt.value);
                return (
                  <CommandItem
                    key={opt.value}
                    value={`${opt.label} ${opt.sublabel ?? ''} ${opt.value}`}
                    onSelect={() => toggleValue(opt.value)}
                    className="flex items-center gap-2 text-xs"
                  >
                    <span
                      aria-hidden="true"
                      className={`flex h-3.5 w-3.5 shrink-0 items-center justify-center rounded-[3px] border ${
                        isSelected
                          ? 'border-foreground bg-foreground text-background'
                          : 'border-muted-foreground/40 bg-transparent'
                      }`}
                    >
                      {isSelected ? <Check className="h-2.5 w-2.5 stroke-[3]" /> : null}
                    </span>
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-foreground">{opt.label}</div>
                      {opt.sublabel ? (
                        <div className="truncate font-mono text-[10px] text-muted-foreground">
                          {opt.sublabel}
                        </div>
                      ) : null}
                    </div>
                    {opt.count !== undefined ? (
                      <span className="ml-auto font-mono text-[11px] tabular-nums text-muted-foreground">
                        {opt.count}
                      </span>
                    ) : null}
                  </CommandItem>
                );
              })}
            </CommandGroup>
            {selectedValues.size > 0 ? (
              <>
                <CommandSeparator />
                <CommandGroup>
                  <CommandItem
                    onSelect={clearAll}
                    className="justify-center text-center text-xs text-muted-foreground"
                  >
                    Clear {title.toLowerCase()}
                  </CommandItem>
                </CommandGroup>
              </>
            ) : null}
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  );
}
