import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { CodeBlockViewer } from '../presentation/shared/CodeBlockViewer';

describe('CodeBlockViewer', () => {
  it('renders line numbers for compact payloads and toggles wrap aria-pressed state', async () => {
    const user = userEvent.setup();
    render(<CodeBlockViewer value={'line 1\nline 2'} label="Raw Header" language="json" />);

    expect(screen.getByText('Raw Header')).toBeInTheDocument();
    expect(screen.getByText('2 lines')).toBeInTheDocument();
    expect(screen.getByText('line 1')).toBeInTheDocument();

    const wrapBtn = screen.getByRole('button', { name: 'Wrap' });
    expect(wrapBtn).toHaveAttribute('aria-pressed', 'true');
    await user.click(wrapBtn);
    expect(screen.getByRole('button', { name: 'No wrap' })).toHaveAttribute('aria-pressed', 'false');

    const copyBtn = screen.getByRole('button', { name: 'Copy' });
    await user.click(copyBtn);
    expect(await screen.findByRole('button', { name: 'Copied' })).toBeInTheDocument();
  });

  it('switches to plain pre rendering above 250 lines without crashing', () => {
    const huge = Array.from({ length: 260 }, (_, idx) => `row-${idx + 1}`).join('\n');
    render(<CodeBlockViewer value={huge} language="text" />);

    expect(screen.getByText('260 lines')).toBeInTheDocument();
    const pre = document.querySelector('pre');
    expect(pre).not.toBeNull();
    expect(pre?.textContent).toContain('row-260');
  });
});
