import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import React from 'react';
import { beforeEach, describe, expect, it } from 'vitest';
import { AppThemeProvider, useAppTheme } from '../application/theme';

function ThemeProbe(): React.JSX.Element {
  const { theme, setTheme, toggleTheme } = useAppTheme();
  return (
    <div>
      <span data-testid="current-theme">{theme}</span>
      <button type="button" onClick={toggleTheme}>
        Toggle
      </button>
      <button type="button" onClick={() => setTheme('light')}>
        Set Light
      </button>
    </div>
  );
}

describe('AppThemeProvider', () => {
  beforeEach(() => {
    window.localStorage.clear();
    document.documentElement.classList.remove('dark');
    document.documentElement.style.colorScheme = '';
  });

  it('restores persisted dark theme from localStorage', () => {
    window.localStorage.setItem('integrena-theme', 'dark');
    render(
      <AppThemeProvider>
        <ThemeProbe />
      </AppThemeProvider>,
    );

    expect(screen.getByTestId('current-theme')).toHaveTextContent('dark');
    expect(document.documentElement.classList.contains('dark')).toBe(true);
    expect(document.documentElement.style.colorScheme).toBe('dark');
  });

  it('persists theme changes on toggle and explicit setTheme without updater side effects', async () => {
    const user = userEvent.setup();
    render(
      <AppThemeProvider defaultTheme="light">
        <ThemeProbe />
      </AppThemeProvider>,
    );

    expect(screen.getByTestId('current-theme')).toHaveTextContent('light');
    expect(window.localStorage.getItem('integrena-theme')).toBeNull();

    await user.click(screen.getByRole('button', { name: 'Toggle' }));
    expect(screen.getByTestId('current-theme')).toHaveTextContent('dark');
    expect(window.localStorage.getItem('integrena-theme')).toBe('dark');
    expect(document.documentElement.classList.contains('dark')).toBe(true);

    await user.click(screen.getByRole('button', { name: 'Set Light' }));
    expect(screen.getByTestId('current-theme')).toHaveTextContent('light');
    expect(window.localStorage.getItem('integrena-theme')).toBe('light');
    expect(document.documentElement.classList.contains('dark')).toBe(false);
  });
});
