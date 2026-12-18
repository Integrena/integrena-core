import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { PageHeader } from '../components/ui/page-header';

describe('PageHeader', () => {
  it('renders an inline back arrow button with accessible label when backButton is provided', () => {
    const html = renderToStaticMarkup(
      React.createElement(PageHeader, {
        title: 'Add Custom Station',
        backButton: {
          label: 'Back to My AS2 Profile',
          onClick: () => undefined,
        },
      }),
    );

    expect(html).toContain('Add Custom Station');
    expect(html).toContain('aria-label="Back to My AS2 Profile"');
    expect(html).toContain('<svg');
  });

  it('omits the back button when backButton is not provided', () => {
    const html = renderToStaticMarkup(
      React.createElement(PageHeader, {
        title: 'My AS2 Profile',
      }),
    );

    expect(html).toContain('My AS2 Profile');
    expect(html).not.toContain('aria-label="Back');
  });
});
