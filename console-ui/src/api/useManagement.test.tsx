// @vitest-environment jsdom

import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ActionPreview, ManagementAction } from './types';
import { useManagement } from './useManagement';

function okJson(body: unknown): Response {
  return {
    ok: true,
    status: 200,
    json: vi.fn().mockResolvedValue(body),
  } as unknown as Response;
}

describe('useManagement session lifecycle', () => {
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it('unlocks, sends CSRF header on preview/apply, and rejects mutations while locked', async () => {
    const calls: Array<{ url: string; init?: RequestInit }> = [];
    const previewBody: ActionPreview = {
      action_token: 'action-tok',
      expires_at_ms: Date.now() + 60_000,
      impact: {
        owners: ['rustqueue-0'],
        stored_messages: 1,
        depth: 1,
        in_flight: 0,
        deferred: 0,
        connections: 1,
        warnings: [],
      },
    };
    const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({ url, init });
      if (url === '/api/v1/management') {
        return Promise.resolve(okJson({
          enabled: true,
          unlocked: false,
          confirmation: 'rustqueue/rustqueue',
        }));
      }
      if (url === '/api/v1/management/unlock') {
        return Promise.resolve(okJson({
          enabled: true,
          unlocked: true,
          expires_at_ms: Date.now() + 1_800_000,
          csrf_token: 'csrf-secret',
        }));
      }
      if (url === '/api/v1/management/preview') {
        return Promise.resolve(okJson(previewBody));
      }
      if (url === '/api/v1/management/apply') {
        return Promise.resolve(okJson({ status: 'applied', operation_id: 'op-1', resource_revision: 2 }));
      }
      if (url === '/api/v1/management/lock') {
        return Promise.resolve(okJson({ enabled: true, unlocked: false }));
      }
      return Promise.reject(new Error(`unexpected URL ${url}`));
    });
    vi.stubGlobal('fetch', fetchMock);

    let api!: ReturnType<typeof useManagement>;
    function Harness() {
      api = useManagement();
      return <span data-testid="unlocked">{String(Boolean(api.status?.unlocked))}</span>;
    }

    render(<Harness />);
    await act(async () => { await Promise.resolve(); });
    expect(screen.getByTestId('unlocked').textContent).toBe('false');

    const action: ManagementAction = { kind: 'topic', action: 'pause', topic: 'events' };
    await expect(api.preview(action)).rejects.toThrow(/locked/i);

    await act(async () => { await api.unlock('rustqueue/rustqueue'); });
    expect(screen.getByTestId('unlocked').textContent).toBe('true');

    let previewResult!: ActionPreview;
    await act(async () => { previewResult = await api.preview(action); });
    expect(previewResult.action_token).toBe('action-tok');
    const previewCall = calls.find((item) => item.url === '/api/v1/management/preview')!;
    expect((previewCall.init?.headers as Record<string, string>)['x-rustqueue-csrf']).toBe('csrf-secret');

    await act(async () => { await api.apply(action, 'action-tok', ''); });
    const applyCall = calls.find((item) => item.url === '/api/v1/management/apply')!;
    expect((applyCall.init?.headers as Record<string, string>)['x-rustqueue-csrf']).toBe('csrf-secret');

    await act(async () => { await api.lock(); });
    expect(screen.getByTestId('unlocked').textContent).toBe('false');
  });

  it('handles lock failure and 401 session expiry by syncing locked status while preserving error', async () => {
    let unlockedOnServer = true;
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/v1/management') {
        return Promise.resolve(okJson({
          enabled: true,
          unlocked: unlockedOnServer,
          csrf_token: unlockedOnServer ? 'csrf-secret' : undefined,
          confirmation: 'rustqueue/rustqueue',
        }));
      }
      if (url === '/api/v1/management/lock' || url === '/api/v1/management/preview') {
        unlockedOnServer = false;
        return Promise.resolve({
          ok: false,
          status: 401,
          statusText: 'Unauthorized',
          json: vi.fn().mockResolvedValue({ code: 'E_MANAGEMENT_LOCKED', detail: 'session expired' }),
        } as unknown as Response);
      }
      return Promise.reject(new Error(`unexpected URL ${url}`));
    });
    vi.stubGlobal('fetch', fetchMock);

    let api!: ReturnType<typeof useManagement>;
    function Harness() {
      api = useManagement();
      return (
        <div>
          <span data-testid="unlocked">{String(Boolean(api.status?.unlocked))}</span>
          <span data-testid="error">{api.error || ''}</span>
        </div>
      );
    }

    render(<Harness />);
    await act(async () => { await Promise.resolve(); });
    expect(screen.getByTestId('unlocked').textContent).toBe('true');

    // Lock returns 401: should not throw unhandled rejection, should sync status to locked & keep error.
    await act(async () => { await api.lock(); });
    expect(screen.getByTestId('unlocked').textContent).toBe('false');
    expect(screen.getByTestId('error').textContent).toBe('session expired');

    // Re-unlock server state and verify preview 401 also resets stale unlocked state.
    unlockedOnServer = true;
    await act(async () => { await api.refreshStatus(); });
    expect(screen.getByTestId('unlocked').textContent).toBe('true');

    const action: ManagementAction = { kind: 'topic', action: 'pause', topic: 'events' };
    await act(async () => {
      await expect(api.preview(action)).rejects.toThrow('session expired');
    });
    expect(screen.getByTestId('unlocked').textContent).toBe('false');
    expect(screen.getByTestId('error').textContent).toBe('session expired');
  });
});
