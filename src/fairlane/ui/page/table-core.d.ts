export interface Sort {
  key?: string | undefined;
  dir?: "asc" | "desc" | undefined;
}

/** Ascending, then descending, then no order of its own. */
export function nextSort(current: Sort, key: string): Sort;

export function computePagination(input: { page: number; limit: number; total: number }): {
  totalPages: number;
  safePage: number;
  fromIndex: number;
  toIndex: number;
};

export function paginationSlots(
  page: number,
  totalPages: number,
  siblings?: number,
): { item: number | "ellipsis"; key: string }[];

/** The first and the last millisecond of "today", "last:7" and the like. */
export function resolveRelativeRange(
  token: string | undefined,
  now?: number,
): { startMs: number; endMs: number } | undefined;
