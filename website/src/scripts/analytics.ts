/** Counts visits, on the published address only. A local build and a robot send nothing. */

import { ANALYTICS, ORIGIN } from "../site.mjs";

type Send = (...values: unknown[]) => void;

declare global {
  interface Window {
    dataLayer?: unknown[];
    gtag?: Send;
    clarity?: Send & { q?: unknown[] };
  }
}

function load(source: string, attributes: Record<string, string> = {}): void {
  const script = document.createElement("script");
  script.src = source;
  script.async = true;
  for (const [name, value] of Object.entries(attributes)) script.setAttribute(name, value);
  document.head.append(script);
}

export function startAnalytics(): void {
  if (location.origin !== ORIGIN || navigator.webdriver) return;
  const { cloudflareToken, googleId, clarityId } = ANALYTICS;
  if (cloudflareToken) {
    load("https://static.cloudflareinsights.com/beacon.min.js", {
      "data-cf-beacon": JSON.stringify({ token: cloudflareToken }),
    });
  }
  if (googleId) {
    const queue: unknown[] = (window.dataLayer ??= []);
    // Google's script reads the arguments object itself, not an array.
    window.gtag = function gtag() {
      queue.push(arguments);
    };
    window.gtag("js", new Date());
    window.gtag("config", googleId);
    load(`https://www.googletagmanager.com/gtag/js?id=${googleId}`);
  }
  if (clarityId) {
    const waiting: unknown[] = [];
    const wait = (...values: unknown[]) => {
      waiting.push(values);
    };
    window.clarity = Object.assign(wait, { q: waiting });
    load(`https://www.clarity.ms/tag/${clarityId}`);
  }
}

export type SiteEvent = "copy_install" | "copy_code" | "cta_click" | "docs_search" | "run_replay";

export function report(name: SiteEvent, item: string): void {
  window.gtag?.("event", name, { item: item.slice(0, 100), page: location.pathname });
}
