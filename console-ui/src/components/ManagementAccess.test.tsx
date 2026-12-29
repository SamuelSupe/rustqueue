// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { I18nProvider } from '../i18n';
import { ManagementAccess } from './ManagementAccess';

describe('ManagementAccess', () => {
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

  it('catches unlock rejections without closing the modal or leaving unhandled rejections', async () => {
    const onUnlock = vi.fn().mockRejectedValue(new Error('unlock failed'));
    render(
      <I18nProvider>
        <ManagementAccess
          status={{ enabled: true, unlocked: false, confirmation: 'ns/queue' }}
          busy={false}
          error="unlock failed"
          onUnlock={onUnlock}
          onLock={vi.fn().mockResolvedValue(undefined)}
        />
      </I18nProvider>,
    );

    const [openButton, submitButton] = screen.getAllByRole('button', { name: /Unlock management/i });
    fireEvent.click(openButton);
    const input = screen.getByLabelText(/Type namespace\/queue/i);
    fireEvent.change(input, { target: { value: 'ns/queue' } });
    fireEvent.click(submitButton);

    await waitFor(() => {
      expect(onUnlock).toHaveBeenCalledWith('ns/queue', undefined);
    });
    expect(screen.getByLabelText(/Type namespace\/queue/i)).toBeTruthy();
    expect(screen.getByText('unlock failed')).toBeTruthy();
  });

  it('requires authentication token when auth_required is enabled', async () => {
    const onUnlock = vi.fn().mockResolvedValue(undefined);
    render(
      <I18nProvider>
        <ManagementAccess
          status={{ enabled: true, unlocked: false, auth_required: true, confirmation: 'ns/queue', unlock_seconds: 90 }}
          busy={false}
          onUnlock={onUnlock}
          onLock={vi.fn().mockResolvedValue(undefined)}
        />
      </I18nProvider>,
    );

    expect(screen.getByText(/90 seconds/)).toBeTruthy();
    const [openButton, submitButton] = screen.getAllByRole('button', { name: /Unlock management/i }) as HTMLButtonElement[];
    fireEvent.click(openButton);
    fireEvent.change(screen.getByLabelText(/Type namespace\/queue/i), { target: { value: 'ns/queue' } });
    expect(submitButton.disabled).toBe(true);

    fireEvent.change(screen.getByLabelText(/Authentication token/i), { target: { value: 'secret-tok' } });
    expect(submitButton.disabled).toBe(false);

    fireEvent.click(submitButton);
    await waitFor(() => {
      expect(onUnlock).toHaveBeenCalledWith('ns/queue', 'secret-tok');
    });
  });
});
