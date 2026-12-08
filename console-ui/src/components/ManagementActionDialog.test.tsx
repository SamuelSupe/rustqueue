// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ActionPreview, ManagementAction } from '../api/types';
import { I18nProvider } from '../i18n';
import { ManagementActionDialog } from './ManagementActionDialog';

describe('ManagementActionDialog', () => {
  beforeEach(() => {
    localStorage.setItem('rustqueue-language', 'en');
    vi.stubGlobal('ResizeObserver', class {
      observe() {}
      unobserve() {}
      disconnect() {}
    });
  });

  afterEach(() => {
    cleanup();
    localStorage.clear();
    vi.unstubAllGlobals();
  });

  it('requires exact typed confirmation before applying destructive delete', async () => {
    const action: ManagementAction = { kind: 'topic', action: 'delete', topic: 'orders' };
    const preview: ActionPreview = {
      action_token: 'tok-123',
      expires_at_ms: Date.now() + 60_000,
      confirmation_required: 'orders',
      impact: {
        owners: ['rustqueue-0', 'rustqueue-1'],
        stored_messages: 42,
        depth: 10,
        in_flight: 1,
        deferred: 0,
        connections: 2,
        warnings: ['delete_topic'],
      },
    };
    const onPreview = vi.fn().mockResolvedValue(preview);
    const onApply = vi.fn().mockResolvedValue({ status: 'applied' });
    const onComplete = vi.fn();

    render(
      <I18nProvider>
        <ManagementActionDialog
          action={action}
          busy={false}
          onPreview={onPreview}
          onApply={onApply}
          onClose={vi.fn()}
          onComplete={onComplete}
        />
      </I18nProvider>,
    );

    const input = await screen.findByLabelText(/Type the exact name/i);
    const submit = screen.getByRole('button', { name: /^Delete now$/i }) as HTMLButtonElement;
    expect(submit.disabled).toBe(true);

    fireEvent.change(input, { target: { value: 'order' } });
    expect(submit.disabled).toBe(true);

    fireEvent.change(input, { target: { value: 'orders' } });
    expect(submit.disabled).toBe(false);

    fireEvent.click(submit);
    await waitFor(() => {
      expect(onApply).toHaveBeenCalledWith(action, 'tok-123', 'orders');
      expect(onComplete).toHaveBeenCalledWith(action);
    });
  });

  it('surfaces backend apply errors without closing the dialog', async () => {
    const action: ManagementAction = { kind: 'topic', action: 'pause', topic: 'events' };
    const preview: ActionPreview = {
      action_token: 'tok-456',
      expires_at_ms: Date.now() + 60_000,
      impact: {
        owners: ['rustqueue-0'],
        stored_messages: 0,
        depth: 0,
        in_flight: 0,
        deferred: 0,
        connections: 0,
        warnings: [],
      },
    };
    const onPreview = vi.fn().mockResolvedValue(preview);
    const onApply = vi.fn().mockRejectedValue(new Error('owner conflict'));
    const onComplete = vi.fn();

    render(
      <I18nProvider>
        <ManagementActionDialog
          action={action}
          busy={false}
          onPreview={onPreview}
          onApply={onApply}
          onClose={vi.fn()}
          onComplete={onComplete}
        />
      </I18nProvider>,
    );

    const submit = await screen.findByRole('button', { name: /^Pause$/i });
    await waitFor(() => expect((submit as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(submit);

    expect(await screen.findByText('owner conflict')).toBeTruthy();
    expect(onComplete).not.toHaveBeenCalled();
  });
});
