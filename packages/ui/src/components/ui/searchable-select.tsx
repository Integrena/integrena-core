import { Button } from './button';
import { Check, ChevronsUpDown } from 'lucide-react';
import * as React from 'react';
import { cn } from '../../lib/utils';
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from './command';
import { Popover, PopoverContent, PopoverTrigger } from './popover';

export interface SearchableSelectOption {
  label: string | React.ReactNode;
  value: string;
  searchString?: string;
}

export interface SearchableSelectProps {
  id?: string;
  ariaLabel?: string;
  options: readonly SearchableSelectOption[];
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  searchPlaceholder?: string;
  emptyText?: string;
  loading?: boolean;
  loadingText?: string;
  disabled?: boolean;
  side?: 'top' | 'right' | 'bottom' | 'left';
  allowCustomValue?: boolean;
  portaled?: boolean;
  onOpenChange?: (open: boolean) => void;
}

export function SearchableSelect({
  id,
  ariaLabel,
  options,
  value,
  onChange,
  placeholder = 'Select option...',
  searchPlaceholder = 'Search...',
  emptyText = 'No results found.',
  loading = false,
  loadingText = 'Loading...',
  disabled = false,
  side,
  allowCustomValue = false,
  portaled = true,
  onOpenChange,
}: SearchableSelectProps) {
  const listboxId = React.useId();
  const [open, setOpen] = React.useState(false);
  const [inputValue, setInputValue] = React.useState('');

  const selectedOption = options.find((opt) => opt.value === value);

  const handleOpenChange = (nextOpen: boolean) => {
    setOpen(nextOpen);
    if (!nextOpen) {
      setInputValue('');
    }
    onOpenChange?.(nextOpen);
  };

  return (
    <Popover open={open} onOpenChange={handleOpenChange}>
      <PopoverTrigger asChild>
        <Button
          id={id}
          type="button"
          variant="outline"
          role="combobox"
          aria-label={ariaLabel}
          aria-expanded={open}
          aria-controls={open ? listboxId : undefined}
          className="w-full justify-between font-normal text-left px-3 h-9 rounded-md shadow-xs border-input hover:bg-accent hover:text-accent-foreground bg-background"
          disabled={disabled}
        >
          <span className="truncate flex-1 text-left">
            {selectedOption ? (
              selectedOption.label
            ) : allowCustomValue && value ? (
              value
            ) : (
              <span className="text-muted-foreground">{placeholder}</span>
            )}
          </span>
          <ChevronsUpDown aria-hidden="true" className="ml-2 h-4 w-4 shrink-0 text-muted-foreground" />
        </Button>
      </PopoverTrigger>
      <PopoverContent
        side={side}
        portaled={portaled}
        className="w-[var(--radix-popover-trigger-width)] p-0 rounded-xl shadow-lg border border-border overflow-hidden"
        align="start"
      >
        <Command>
          <CommandInput
            placeholder={searchPlaceholder}
            value={inputValue}
            onValueChange={setInputValue}
          />
          <CommandList id={listboxId}>
            <CommandEmpty>
              {loading && options.length === 0 ? (
                loadingText
              ) : allowCustomValue && inputValue ? (
                <button
                  type="button"
                  className="w-full px-3 py-2 text-sm cursor-pointer hover:bg-accent hover:text-accent-foreground text-foreground transition-colors m-1 rounded-md text-left"
                  onClick={() => {
                    onChange(inputValue);
                    handleOpenChange(false);
                  }}
                >
                  Create "{inputValue}"
                </button>
              ) : (
                emptyText
              )}
            </CommandEmpty>
            <CommandGroup>
              {options.map((option) => (
                <CommandItem
                  key={option.value}
                  className="cursor-pointer m-1 rounded-md data-[selected=true]:bg-accent data-[selected=true]:text-accent-foreground text-foreground transition-colors"
                  value={
                    option.searchString ||
                    (typeof option.label === 'string' ? option.label : option.value)
                  }
                  onSelect={() => {
                    onChange(option.value);
                    handleOpenChange(false);
                  }}
                >
                  <Check
                    aria-hidden="true"
                    className={cn(
                      'mr-2 h-4 w-4',
                      value === option.value ? 'opacity-100' : 'opacity-0',
                    )}
                  />
                  {option.label}
                </CommandItem>
              ))}
            </CommandGroup>
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  );
}
