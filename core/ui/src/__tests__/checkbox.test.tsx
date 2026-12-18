import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { Checkbox } from '../components/ui/checkbox';

describe('Checkbox', () => {
  it('renders unchecked Radix checkbox attributes by default', () => {
    const html = renderToStaticMarkup(
      React.createElement(Checkbox, { 'aria-label': 'Select trace' }),
    );
    expect(html).toContain('role="checkbox"');
    expect(html).toContain('aria-checked="false"');
    expect(html).toContain('data-state="unchecked"');
    expect(html).toContain('aria-label="Select trace"');
  });

  it('renders checked state with indicator icon', () => {
    const html = renderToStaticMarkup(
      React.createElement(Checkbox, { checked: true, 'aria-label': 'Select all' }),
    );
    expect(html).toContain('aria-checked="true"');
    expect(html).toContain('data-state="checked"');
    expect(html).toContain('<svg');
  });

  it('renders indeterminate state with aria-checked="mixed"', () => {
    const html = renderToStaticMarkup(
      React.createElement(Checkbox, {
        checked: 'indeterminate',
        'aria-label': 'Partially selected',
      }),
    );
    expect(html).toContain('aria-checked="mixed"');
    expect(html).toContain('data-state="indeterminate"');
    expect(html).toContain('<svg');
  });

  it('renders uncontrolled defaultChecked="indeterminate" with Minus indicator class', () => {
    const html = renderToStaticMarkup(
      React.createElement(Checkbox, {
        defaultChecked: 'indeterminate',
        'aria-label': 'Uncontrolled mixed',
      }),
    );
    expect(html).toContain('aria-checked="mixed"');
    expect(html).toContain('data-state="indeterminate"');
    expect(html).toContain('group-data-[state=indeterminate]:block');
  });

  it('propagates disabled state onto the underlying checkbox button', () => {
    const html = renderToStaticMarkup(
      React.createElement(Checkbox, { disabled: true, 'aria-label': 'Disabled row' }),
    );
    expect(html).toContain('disabled=""');
    expect(html).toContain('data-disabled=""');
  });
});
