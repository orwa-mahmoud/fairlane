import { report } from "./analytics";

interface Found {
  url: string;
  excerpt: string;
  meta: { title?: string };
}

interface Index {
  debouncedSearch(words: string): Promise<{ results: { data(): Promise<Found> }[] } | null>;
}

const MOST = 8;

export function prepareSearch(): void {
  const dialog = document.querySelector<HTMLDialogElement>("#search");
  const input = dialog?.querySelector("input");
  const status = dialog?.querySelector("[role=status]");
  const list = dialog?.querySelector("ol");
  const start = dialog?.querySelector<HTMLElement>("[data-start]");
  if (!dialog || !input || !status || !list || !start) return;

  let index: Index | undefined;
  let failures = 0;
  const load = async (): Promise<Index> => {
    // The index is built from the finished pages, so it is no module of this program.
    const address = new URL("/pagefind/pagefind.js", location.origin);
    // A browser remembers a module that failed, so each new try has an address of its own.
    if (failures) address.search = `?try=${failures}`;
    try {
      index ??= (await import(/* @vite-ignore */ address.href)) as Index;
      return index;
    } catch (error) {
      failures += 1;
      throw error;
    }
  };
  const open = () => {
    dialog.showModal();
    input.select();
    // The first search tries again, and tells the visitor when that fails too.
    load().catch((error) => console.error("The search index could not be loaded.", error));
  };
  document.querySelector("[data-search]")?.addEventListener("click", open);
  document.addEventListener("keydown", (event) => {
    const typing = event.target instanceof Element && event.target.closest("input, textarea");
    const asked = event.key === "/" || (event.key === "k" && (event.metaKey || event.ctrlKey));
    if (asked && !typing && !dialog.open) {
      event.preventDefault();
      open();
    }
  });
  dialog.addEventListener("click", (event) => {
    if (event.target === dialog) dialog.close();
  });
  dialog.querySelector("button")?.addEventListener("click", () => dialog.close());

  const links = () => [...dialog.querySelectorAll("a")].filter((link) => link.checkVisibility());
  dialog.querySelector("form")?.addEventListener("submit", (event) => {
    event.preventDefault();
    if (input.value.trim()) links()[0]?.click();
  });
  dialog.addEventListener("keydown", (event) => {
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    event.preventDefault();
    const stops: HTMLElement[] = [input, ...links()];
    const place = stops.indexOf(document.activeElement as HTMLElement);
    const next = Math.max(place, 0) + (event.key === "ArrowDown" ? 1 : -1);
    stops[(next + stops.length) % stops.length]?.focus();
  });

  input.addEventListener("input", async () => {
    const words = input.value.trim();
    start.hidden = Boolean(words);
    if (!words) {
      status.textContent = "";
      list.replaceChildren();
      return;
    }
    try {
      const answer = await (await load()).debouncedSearch(words);
      const found = await Promise.all((answer?.results ?? []).slice(0, MOST).map((result) => result.data()));
      if (!answer || input.value.trim() !== words) return; // The field has changed in the meantime.
      const pages = answer.results.length === 1 ? "page" : "pages";
      status.textContent = found.length
        ? `${answer.results.length} ${pages} found`
        : `Nothing found for “${words}”. Try a single word, such as “retry”.`;
      list.replaceChildren(...found.map(asItem));
      report("docs_search", words);
    } catch (error) {
      console.error("The search index could not be loaded.", error);
      status.textContent = "Search is unavailable. The documentation page lists every topic.";
    }
  });
}

function asItem({ url, excerpt, meta }: Found): HTMLLIElement {
  const link = document.createElement("a");
  link.href = url;
  const title = document.createElement("strong");
  title.textContent = meta.title ?? url;
  const text = document.createElement("span");
  text.innerHTML = excerpt; // Pagefind escapes the page's text and adds only <mark>.
  link.append(title, text);
  const item = document.createElement("li");
  item.append(link);
  return item;
}
