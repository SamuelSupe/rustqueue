// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { I18nProvider } from '../i18n';
import { CreateResourceDialog } from './CreateResourceDialog';

describe('CreateResourceDialog', () => {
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

  it('validates topic names and requires a positive integer TTL for TTL_DISCARD', () => {
    const onContinue = vi.fn();
    render(
      <I18nProvider>
        <CreateResourceDialog
          open
          kind="topic"
          onClose={vi.fn()}
          onContinue={onContinue}
        />
      </I18nProvider>,
    );

    const nameInput = screen.getByLabelText(/^Topic$/i);
    const submit = screen.getByRole('button', { name: /Continue/i }) as HTMLButtonElement;
    expect(submit.disabled).toBe(true);

    fireEvent.change(nameInput, { target: { value: 'invalid#ephemeral' } });
    expect(submit.disabled).toBe(true);

    fireEvent.change(nameInput, { target: { value: 'live-metrics' } });
    expect(submit.disabled).toBe(false);

    const modeSelect = screen.getByLabelText(/Delivery policy|Delivery mode/i);
    fireEvent.change(modeSelect, { target: { value: 'TTL_DISCARD' } });
    expect(submit.disabled).toBe(true);

    const ttlInput = screen.getByLabelText(/TTL/i);
    fireEvent.change(ttlInput, { target: { value: '0' } });
    expect(submit.disabled).toBe(true);

    fireEvent.change(ttlInput, { target: { value: '9007199254740992' } });
    expect(submit.disabled).toBe(true);

    fireEvent.change(ttlInput, { target: { value: '1e21' } });
    expect(submit.disabled).toBe(true);

    fireEvent.change(ttlInput, { target: { value: '300' } });
    expect(submit.disabled).toBe(false);

    fireEvent.click(submit);
    expect(onContinue).toHaveBeenCalledWith({
      kind: 'topic',
      action: 'create',
      topic: 'live-metrics',
      delivery_mode: 'TTL_DISCARD',
      message_ttl_seconds: 300,
    });
  });
});
