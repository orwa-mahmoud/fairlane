/** What a page does when someone uses it. Every page works without this file, except for search. */

import { report, startAnalytics } from "./analytics";
import { prepareSearch } from "./search";

startAnalytics();
prepareSearch();

const root = document.documentElement;
document.querySelector("[data-theme-switch]")?.addEventListener("click", () => {
  const dark = root.dataset["theme"]
    ? root.dataset["theme"] === "dark"
    : matchMedia("(prefers-color-scheme: dark)").matches;
  root.dataset["theme"] = dark ? "light" : "dark";
  localStorage.setItem("theme", root.dataset["theme"]);
});

const menu = document.querySelector<HTMLButtonElement>("[data-menu]");
function openMenu(open: boolean): void {
  menu?.setAttribute("aria-expanded", String(open));
  menu?.closest("header")?.toggleAttribute("data-open", open);
}
menu?.addEventListener("click", () => openMenu(menu.getAttribute("aria-expanded") !== "true"));
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape" && menu?.getAttribute("aria-expanded") === "true") {
    openMenu(false);
    menu.focus();
  }
});

for (const block of document.querySelectorAll<HTMLPreElement>("pre")) {
  const frame = document.createElement("div");
  frame.className = "copyable";
  const button = document.createElement("button");
  button.type = "button";
  button.className = "copy";
  button.textContent = "Copy";
  button.setAttribute("aria-live", "polite");
  block.replaceWith(frame);
  frame.append(block, button);
  button.addEventListener("click", async () => {
    const text = block.innerText.trimEnd();
    try {
      await navigator.clipboard.writeText(text);
      button.textContent = "Copied";
      report(text.includes("pip install") ? "copy_install" : "copy_code", text.split("\n", 1)[0] ?? "");
    } catch {
      getSelection()?.selectAllChildren(block);
      button.textContent = "Selected";
    }
    setTimeout(() => (button.textContent = "Copy"), 2000);
  });
}

/** A table that is wider than the page can take the focus, so that the arrow keys scroll it. */
const widths = new ResizeObserver((tables) => {
  for (const { target } of tables) {
    if (target.scrollWidth > target.clientWidth) target.setAttribute("tabindex", "0");
    else target.removeAttribute("tabindex");
  }
});
for (const table of document.querySelectorAll("table")) widths.observe(table);

for (const link of document.querySelectorAll<HTMLElement>("[data-event]")) {
  link.addEventListener("click", () => report("cta_click", link.dataset["event"] ?? ""));
}

document.querySelector("[data-replay]")?.addEventListener("click", () => {
  const trace = document.querySelector<HTMLElement>("[data-trace]");
  if (!trace) return;
  trace.classList.remove("live");
  trace.getBoundingClientRect(); // Reading the layout lets the animation start again.
  trace.classList.add("live", "again");
  report("run_replay", "home");
});
