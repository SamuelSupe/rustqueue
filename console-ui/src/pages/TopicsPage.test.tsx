// @vitest-environment jsdom

import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Snapshot, Topic } from '../api/types';
import { I18nProvider } from '../i18n';
import { TopicsPage } from './TopicsPage';

function makeTopic(index: number): Topic {
  const padded = String(index).padStart(3, '0');
  return {
    name: `topic-${padded}`,
    owners: ['rustqueue-0'],
    paused: false,
    delivery_mode: 'RELIABLE',
    ttl_discarded_messages: 0,
    stored_messages: index,
    segment_count: 1,
    segment_bytes: 1024,
    channels: [],
    managed_phase: 'ACTIVE',
    management_revision: 1,
    resource_uid: `uid-${padded}`,
    resource_version: '1',
  };
}

function makeSnapshot(topicCount: number): Snapshot {
  return {
    schema_version: 1,
    collected_at_ms: Date.now(),
    complete: true,
    errors: [],
    cluster: {
      name: 'rustqueue',
      namespace: 'default',
      phase: 'Ready',
      message: 'ready',
      desired_brokers: 1,
      ready_brokers: 1,
      active_storage_feature_level: 1,
      spec: {},
    },
    summary: {
      stored_messages: 0,
      depth: 0,
      in_flight: 0,
      deferred: 0,
      connections: 0,
      publish_per_second: 0,
      deliver_per_second: 0,
      finish_per_second: 0,
      publish_bytes_per_second: 0,
      retry_total: 0,
      dead_letter_total: 0,
      throttled_total: 0,
    },
    brokers: [],
    topics: Array.from({ length: topicCount }, (_, index) => makeTopic(index)),
    storage: {
      total_bytes: 0,
      available_bytes: 0,
      used_percent: 0,
      segment_count: 0,
      segment_bytes: 0,
      pressure_brokers: [],
      fsync: { buckets: [], count: 0, sum_us: 0 },
      group_commit_wait: { buckets: [], count: 0, sum_us: 0 },
      payload_read: { buckets: [], count: 0, sum_us: 0 },
      scrub: { buckets: [], count: 0, sum_us: 0 },
      gc: { buckets: [], count: 0, sum_us: 0 },
    },
    conditions: [],
    operation_history: [],
    events: [],
    anomalies: [],
    history: [],
    management: { enabled: false, registry_available: true, crd_fresh: true },
  };
}

describe('TopicsPage pagination', () => {
  beforeEach(() => {
    localStorage.setItem('rustqueue-language', 'en');
    vi.stubGlobal('ResizeObserver', class {
      observe() {}
      unobserve() {}
      disconnect() {}
    });
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: vi.fn().mockResolvedValue({ enabled: false, unlocked: false, confirmation: 'default/rustqueue' }),
    }));
  });

  afterEach(() => {
    cleanup();
    localStorage.clear();
    vi.unstubAllGlobals();
  });

  it('paginates large topic lists, navigates pages, resets on filter change, and clamps on shrink', async () => {
    const refresh = vi.fn().mockResolvedValue(undefined);
    const { container, rerender } = render(
      <I18nProvider>
        <TopicsPage snapshot={makeSnapshot(120)} refresh={refresh} />
      </I18nProvider>,
    );
    await act(async () => { await Promise.resolve(); });

    const rowTopicNames = () => Array.from(container.querySelectorAll('tbody button.table-link')).map((node) => node.textContent);
    const nextButton = () => container.querySelector<HTMLButtonElement>('button[aria-label="Next page"], button.cds--pagination__button--forward')!;

    expect(rowTopicNames().length).toBe(50);
    expect(rowTopicNames()[0]).toBe('topic-000');
    expect(rowTopicNames()).not.toContain('topic-050');

    // Advance to page 2 -> renders topic-050..topic-099
    fireEvent.click(nextButton());
    expect(rowTopicNames().length).toBe(50);
    expect(rowTopicNames()[0]).toBe('topic-050');
    expect(rowTopicNames()).not.toContain('topic-000');

    // Filtering resets back to page 1 so matches are visible immediately
    const search = screen.getByPlaceholderText('Search topics') as HTMLInputElement;
    fireEvent.change(search, { target: { value: 'topic-00' } });
    expect(rowTopicNames().length).toBe(10);
    expect(rowTopicNames()[0]).toBe('topic-000');

    // Clear filter, jump to page 3 (20 items: topic-100..topic-119), then shrink snapshot to 10 items
    fireEvent.change(search, { target: { value: '' } });
    fireEvent.click(nextButton());
    fireEvent.click(nextButton());
    expect(rowTopicNames().length).toBe(20);
    expect(rowTopicNames()[0]).toBe('topic-100');

    rerender(
      <I18nProvider>
        <TopicsPage snapshot={makeSnapshot(10)} refresh={refresh} />
      </I18nProvider>,
    );
    expect(rowTopicNames().length).toBe(10);
    expect(rowTopicNames()[0]).toBe('topic-000');
    expect(screen.queryByText('topic-100')).toBeNull();
  }, 15_000);
});
