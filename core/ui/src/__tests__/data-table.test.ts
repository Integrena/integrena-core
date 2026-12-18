import { describe, expect, it } from 'vitest';
import {
  isSafeNavigationHref,
  resolveEmptyTableKind,
  shouldShowPagination,
} from '../components/ui/data-table';
import { matchesFacet } from '../components/ui/data-table-faceted-filter';
import { computePaginationBounds } from '../components/ui/data-table-pagination';

describe('matchesFacet', () => {
  it('matches any value when no facet options are selected', () => {
    expect(matchesFacet(new Set(), 'AS2')).toBe(true);
    expect(matchesFacet(new Set(), 'SFTP')).toBe(true);
  });

  it('matches only selected facet values', () => {
    const selected = new Set(['AS2', 'ACTIVE']);
    expect(matchesFacet(selected, 'AS2')).toBe(true);
    expect(matchesFacet(selected, 'SFTP')).toBe(false);
  });
});

describe('computePaginationBounds', () => {
  it('returns zero bounds for empty datasets', () => {
    expect(computePaginationBounds(0, 0, 20)).toEqual({
      startIndex: 0,
      endIndex: 0,
      pageCount: 1,
      clampedPageIndex: 0,
    });
  });

  it('computes 1-based start and end indices for middle and trailing pages', () => {
    expect(computePaginationBounds(55, 0, 20)).toEqual({
      startIndex: 1,
      endIndex: 20,
      pageCount: 3,
      clampedPageIndex: 0,
    });
    expect(computePaginationBounds(55, 2, 20)).toEqual({
      startIndex: 41,
      endIndex: 55,
      pageCount: 3,
      clampedPageIndex: 2,
    });
  });

  it('clamps out-of-range pageIndex safely', () => {
    expect(computePaginationBounds(25, 9, 20)).toEqual({
      startIndex: 21,
      endIndex: 25,
      pageCount: 2,
      clampedPageIndex: 1,
    });
    expect(computePaginationBounds(25, -3, 20)).toEqual({
      startIndex: 1,
      endIndex: 20,
      pageCount: 2,
      clampedPageIndex: 0,
    });
  });
});

describe('shouldShowPagination', () => {
  it('hides pagination when total items fit within the default page size', () => {
    expect(shouldShowPagination(12, 20, 20)).toBe(false);
    expect(shouldShowPagination(20, 20, 20)).toBe(false);
  });

  it('keeps pagination visible when user raises page size above total items', () => {
    expect(shouldShowPagination(35, 20, 50)).toBe(true);
  });
});

describe('isSafeNavigationHref', () => {
  it('allows relative app paths and http/https URLs', () => {
    expect(isSafeNavigationHref('/extractions/ig_job_1')).toBe(true);
    expect(isSafeNavigationHref('https://ops.integrena.local/extractions/ig_job_1')).toBe(true);
    expect(isSafeNavigationHref('http://localhost:5173/extractions/ig_job_1')).toBe(true);
  });

  it('rejects javascript, data, protocol-relative, and malformed URLs', () => {
    expect(isSafeNavigationHref('javascript:alert(1)')).toBe(false);
    expect(isSafeNavigationHref('data:text/html,<script>alert(1)</script>')).toBe(false);
    expect(isSafeNavigationHref('//evil.example.com/phish')).toBe(false);
    expect(isSafeNavigationHref('')).toBe(false);
    expect(isSafeNavigationHref('not a url')).toBe(false);
  });
});

describe('resolveEmptyTableKind', () => {
  it('returns none when filtered rows are present', () => {
    expect(resolveEmptyTableKind(5, 10, true)).toBe('none');
    expect(resolveEmptyTableKind(5, 5, false)).toBe('none');
  });

  it('returns filtered_empty for server-filtered zero matches even when unfilteredCount is 0', () => {
    expect(resolveEmptyTableKind(0, 0, true)).toBe('filtered_empty');
  });

  it('returns filtered_empty for client-filtered zero matches when unfiltered rows exist', () => {
    expect(resolveEmptyTableKind(0, 12, false)).toBe('filtered_empty');
  });

  it('returns empty only when dataset has zero rows and no active filters', () => {
    expect(resolveEmptyTableKind(0, 0, false)).toBe('empty');
  });
});
