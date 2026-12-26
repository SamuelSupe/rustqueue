import { describe, expect, it } from 'vitest';
import { bytes, duration, micros, parsePositiveSafeInteger, percentile } from './format';

describe('format helpers', () => {
  it('formats binary storage units', () => {
    expect(bytes(1024)).toBe('1 KiB');
    expect(bytes(1024 * 1024)).toBe('1.0 MiB');
  });

  it('derives a percentile from non-cumulative histogram buckets', () => {
    expect(percentile({ buckets: [1, 0, 9], count: 10, sum_us: 9000 }, 0.95)).toBe(500);
    expect(micros(500)).toBe('500 µs');
  });

  it('guards duration formatting against invalid and NaN timestamps', () => {
    expect(duration(undefined)).toBe('N/A');
    expect(duration('')).toBe('N/A');
    expect(duration('not-a-timestamp')).toBe('N/A');
    expect(duration(Number.NaN)).toBe('N/A');
    expect(duration('2026-01-15T10:30:00Z')).not.toBe('N/A');
    expect(duration(1_768_473_000_000)).not.toBe('N/A');
  });

  it('validates positive safe integers for TTL inputs', () => {
    expect(parsePositiveSafeInteger('1')).toBe(1);
    expect(parsePositiveSafeInteger('300')).toBe(300);
    expect(parsePositiveSafeInteger(String(Number.MAX_SAFE_INTEGER))).toBe(Number.MAX_SAFE_INTEGER);
    expect(parsePositiveSafeInteger('0')).toBeUndefined();
    expect(parsePositiveSafeInteger('-10')).toBeUndefined();
    expect(parsePositiveSafeInteger('1.5')).toBeUndefined();
    expect(parsePositiveSafeInteger('1e21')).toBeUndefined();
    expect(parsePositiveSafeInteger('9007199254740992')).toBeUndefined();
    expect(parsePositiveSafeInteger('')).toBeUndefined();
  });
});
