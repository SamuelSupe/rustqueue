// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Topic } from '../api/types';
import { I18nProvider } from '../i18n';
import { ConfigureTopicDialog } from './ConfigureTopicDialog';

const baseTopic: Topic = {
  name: 'events',
  owners: ['rustqueue-0'],
  paused: false,
  delivery_mode: 'RELIABLE',
  ttl_discarded_messages: 0,
  stored_messages: 0,
  segment_count: 1,
  segment_bytes: 0,
  channels: [],
  managed_phase: 'ACTIVE',
  management_revision: 1,
  resource_uid: 'uid-1',
  resource_version: '1',
};

describe('ConfigureTopicDialog', () => {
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

  it('rejects non-safe-integer TTL values and accepts valid positive safe integers', () => {
    const onContinue = vi.fn();
    render(
      <I18nProvider>
        <ConfigureTopicDialog topic={baseTopic} onClose={vi.fn()} onContinue={onContinue} />
      </I18nProvider>,
    );

    const submit = screen.getByRole('button', { name: /Continue/i }) as HTMLButtonElement;
    const modeSelect = screen.getByLabelText(/Delivery mode/i);
    fireEvent.change(modeSelect, { target: { value: 'TTL_DISCARD' } });
    expect(submit.disabled).toBe(true);

    const ttlInput = screen.getByLabelText(/Message TTL/i);
    for (const invalid of ['0', '-5', '1.5', '1e21', '9007199254740992']) {
      fireEvent.change(ttlInput, { target: { value: invalid } });
      expect(submit.disabled).toBe(true);
    }

    fireEvent.change(ttlInput, { target: { value: String(Number.MAX_SAFE_INTEGER) } });
    expect(submit.disabled).toBe(false);
    fireEvent.click(submit);
    expect(onContinue).toHaveBeenCalledWith({
      kind: 'topic',
      action: 'configure',
      topic: 'events',
      delivery_mode: 'TTL_DISCARD',
      message_ttl_seconds: Number.MAX_SAFE_INTEGER,
    });
  });
});
