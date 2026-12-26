// @vitest-environment jsdom

import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Snapshot } from '../api/types';
import { I18nProvider } from '../i18n';
import { ConfigurationPage, flatten } from './ConfigurationPage';

describe('ConfigurationPage', () => {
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

  it('serializes object arrays like tolerations cleanly instead of [object Object]', () => {
    const spec = {
      authHttpAddresses: ['https://auth-1:4181', 'https://auth-2:4181'],
      brokerScheduling: {
        topologyKey: 'kubernetes.io/hostname',
        tolerations: [
          { key: 'dedicated', operator: 'Equal', value: 'rustqueue', effect: 'NoSchedule' },
        ],
      },
    };
    const flattened = Object.fromEntries(flatten(spec));
    expect(flattened.authHttpAddresses).toBe('https://auth-1:4181, https://auth-2:4181');
    expect(flattened['brokerScheduling.tolerations']).toBe(
      '{"key":"dedicated","operator":"Equal","value":"rustqueue","effect":"NoSchedule"}',
    );
    expect(flattened['brokerScheduling.tolerations']).not.toContain('[object Object]');

    const snapshot = {
      cluster: {
        name: 'rustqueue',
        namespace: 'default',
        phase: 'Ready',
        message: 'ready',
        desired_brokers: 3,
        ready_brokers: 3,
        active_storage_feature_level: 1,
        generation: 1,
        observed_generation: 1,
        spec,
      },
    } as unknown as Snapshot;

    render(
      <I18nProvider>
        <ConfigurationPage snapshot={snapshot} />
      </I18nProvider>,
    );
    expect(
      screen.getByText('{"key":"dedicated","operator":"Equal","value":"rustqueue","effect":"NoSchedule"}'),
    ).toBeTruthy();
  });
});
