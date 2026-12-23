/*! @adapttable/core 5.0.0, written by "npm run core" in ui/

MIT License

Copyright (c) 2026 Orwa Mahmoud

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/
// node_modules/@adapttable/core/dist/urlParams-ddZ3lCqa.js
/**
* Relative date tokens. The URL and Saved Views store the token, never a
* resolved calendar day — "last 7 days" stays the last 7 days tomorrow.
* {@link resolveRelativeRange} is the only place a token becomes a window.
*/
/**
* Named windows that need no extra number.
*
* @public
*/
const RELATIVE_NAMED = [
	"today",
	"yesterday",
	"tomorrow",
	"thisWeek",
	"thisMonth",
	"previousMonth"
], NAMED = /* @__PURE__ */ new Set(RELATIVE_NAMED);
function startOfDay(now) {
	return new Date(now.getFullYear(), now.getMonth(), now.getDate());
}
function endOfDay(day) {
	return function(year, monthIndex, day) {
		return new Date(year, monthIndex, day + 1).getTime() - 1;
	}(day.getFullYear(), day.getMonth(), day.getDate());
}
function addDays(day, days) {
	return new Date(day.getFullYear(), day.getMonth(), day.getDate() + days);
}
/**
* Parse a stored token. Unknown strings (including ISO dates) return
* `undefined` so a historical absolute bound is never treated as relative.
*
* @public
*/
function parseRelativeToken(raw) {
	if (raw == null || raw === "") return;
	if (NAMED.has(raw)) return raw;
	let counted = /^(last|next):(\d+)$/.exec(raw);
	if (!counted) return;
	let n = Number(counted[2]);
	if (!(!Number.isInteger(n) || n < 1)) return `${counted[1]}:${n}`;
}
function namedRange(token, now) {
	let today = startOfDay(now);
	if (token === "today") return {
		startMs: today.getTime(),
		endMs: endOfDay(today)
	};
	if (token === "yesterday") {
		let day = addDays(today, -1);
		return {
			startMs: day.getTime(),
			endMs: endOfDay(day)
		};
	}
	if (token === "tomorrow") {
		let day = addDays(today, 1);
		return {
			startMs: day.getTime(),
			endMs: endOfDay(day)
		};
	}
	if (token === "thisWeek") {
		let start = function(now) {
			let day = startOfDay(now), weekday = day.getDay();
			return addDays(day, weekday === 0 ? -6 : 1 - weekday);
		}(now);
		return {
			startMs: start.getTime(),
			endMs: endOfDay(addDays(start, 6))
		};
	}
	if (token === "thisMonth") {
		let start = new Date(now.getFullYear(), now.getMonth(), 1), end = new Date(now.getFullYear(), now.getMonth() + 1, 0);
		return {
			startMs: start.getTime(),
			endMs: endOfDay(end)
		};
	}
	let start = new Date(now.getFullYear(), now.getMonth() - 1, 1), end = new Date(now.getFullYear(), now.getMonth(), 0);
	return {
		startMs: start.getTime(),
		endMs: endOfDay(end)
	};
}
/**
* Resolve a token against `now` (defaults to the current instant). The
* frontend predicate and the server query path must both call this so a
* shared link and a live table agree.
*
* @public
*/
function resolveRelativeRange(raw, now = Date.now()) {
	let token = parseRelativeToken(raw);
	if (!token) return;
	let instant = now instanceof Date ? now : new Date(now);
	if (token.startsWith("last:")) {
		let n = Number(token.slice(5)), today = startOfDay(instant);
		return {
			startMs: addDays(today, -(n - 1)).getTime(),
			endMs: endOfDay(today)
		};
	}
	if (token.startsWith("next:")) {
		let n = Number(token.slice(5)), today = startOfDay(instant), end = addDays(today, n - 1);
		return {
			startMs: today.getTime(),
			endMs: endOfDay(end)
		};
	}
	return namedRange(token, instant);
}
[...RELATIVE_NAMED];
/** Forced-colours frames for the named parts. */
function framedParts(parts, extra = "") {
	return `@media (forced-colors: active) {
  ${[...parts.map((part) => `[data-adapttable-part="${part}"]`), extra].filter(Boolean).join(",\n  ")} {
    border-color: CanvasText;
    background-color: Canvas;
  }
}`;
}
`${/* @__PURE__ */ framedParts([
	"table",
	"filter-tree",
	"pivot-panel"
], ".adapttable-popup,\n  .adapttable-drawer,\n  .adapttable-select-popup")}`, `${/* @__PURE__ */ framedParts(["find-bar"])}`;
/**
* Compute page count and the visible "from–to" range for a paged view.
*
* @param input - Current `page`, `limit`, and `total`.
* @returns The derived {@link PaginationInfo}.
*
* @public
*/
function computePagination(input) {
	let limit = Number.isFinite(input.limit) ? Math.max(input.limit, 1) : 1, total = Number.isFinite(input.total) ? Math.max(input.total, 0) : 0, page = Number.isFinite(input.page) ? input.page : 1, totalPages = Math.max(1, Math.ceil(total / limit)), safePage = Math.min(Math.max(page, 1), totalPages);
	return {
		totalPages,
		safePage,
		fromIndex: total === 0 ? 0 : (safePage - 1) * limit + 1,
		toIndex: Math.min(safePage * limit, total)
	};
}
function range(start, end) {
	let out = [];
	for (let n = start; n <= end; n += 1) out.push(n);
	return out;
}
/**
* Build the keyed pager slots (see {@link PaginationSlot}) for a numbered pager.
* Wraps `paginationItems`, assigning each ellipsis a `left`/`right` side
* key in encounter order — at most two ellipses ever appear, so the side is a
* stable identity that does not rely on the array index.
*
* @param page - The current (1-based) page.
* @param totalPages - Total page count (coerced to ≥ 1).
* @param siblings - Pages to show on each side of the current page.
* @returns Keyed pager slots.
*
* @public
*/
function paginationSlots(page, totalPages, siblings = 1) {
	let nextSide = "left";
	return paginationItems(page, totalPages, siblings).map((item) => {
		if (item === "ellipsis") {
			let key = `ellipsis-${nextSide}`;
			return nextSide = "right", {
				item,
				key
			};
		}
		return {
			item,
			key: String(item)
		};
	});
}
/**
* Build the page-number sequence for a numbered pager — the first and last
* (boundary) pages, the current page with `siblings` neighbours on each side,
* and an `"ellipsis"` marker wherever a run of pages is elided. Mirrors the
* `boundaries: 1` / `siblings: 1` defaults of the kit `<Pagination>` widgets so
* every adapter — including the hand-rendered unstyled and Chakra pagers — lays
* pages out identically.
*
* @param page - The current (1-based) page.
* @param totalPages - Total page count (coerced to ≥ 1).
* @param siblings - Pages to show on each side of the current page.
* @returns Ordered page numbers interleaved with `"ellipsis"` gaps.
*
* @public
*/
function paginationItems(page, totalPages, siblings = 1) {
	let total = Number.isFinite(totalPages) ? Math.max(1, Math.floor(totalPages)) : 1, current = Math.min(Math.max(Math.floor(page) || 1, 1), total);
	if (total <= 2 + siblings * 2 + 3) return range(1, total);
	let left = Math.max(Math.min(current - siblings, total - 1 - siblings * 2 - 1), 3), right = Math.min(Math.max(current + siblings, 1 + siblings * 2 + 2), total - 1 - 1);
	return [
		...range(1, 1),
		left > 3 ? "ellipsis" : 2,
		...range(left, right),
		right < total - 1 - 1 ? "ellipsis" : total - 1,
		...range(total - 1 + 1, total)
	];
}
[
	"row",
	"pinned-top",
	"pinned-bottom",
	"card"
].map((part) => `[data-adapttable-part="${part}"]`).join(",");
/**
* Advance the three-step sort cycle for a column header click:
* inactive → ascending → descending → cleared.
*
* @param current - The current sort pair (both fields unset when inactive).
* @param key - The column key that was clicked.
* @returns The next sort state.
*
* @public
*/
function nextSort(current, key) {
	return current.key === key ? current.dir === "asc" ? {
		key,
		dir: "desc"
	} : {
		key: void 0,
		dir: void 0
	} : {
		key,
		dir: "asc"
	};
}
export { computePagination, nextSort, paginationSlots, resolveRelativeRange };
