/** Structured data that search engines read. */

import { AUTHOR, ORIGIN, REPOSITORY } from "../site.mjs";
import { HOME, modified, type Page } from "./pages";

const address = (route: string) => new URL(route, ORIGIN).href;
const author = { "@type": "Person", ...AUTHOR };

export function trail(...pages: Pick<Page, "label" | "route">[]) {
  return {
    "@context": "https://schema.org",
    "@type": "BreadcrumbList",
    itemListElement: [HOME, ...pages].map(({ label, route }, index) => ({
      "@type": "ListItem",
      position: index + 1,
      name: label,
      item: address(route),
    })),
  };
}

/** A page about the site itself. */
export function plainPage({ title, description, route }: Page) {
  return {
    "@context": "https://schema.org",
    "@type": "WebPage",
    name: title,
    description,
    url: address(route),
  };
}

export function article(page: Page) {
  return {
    "@context": "https://schema.org",
    "@type": "TechArticle",
    headline: page.title,
    description: page.description,
    url: address(page.route),
    image: address(cardOf(page.route)),
    dateModified: modified(page),
    author,
    about: { "@type": "SoftwareSourceCode", name: "Fairlane", codeRepository: REPOSITORY },
  };
}

export function collection(page: Page, parts: Page[]) {
  return {
    "@context": "https://schema.org",
    "@type": "CollectionPage",
    name: page.title,
    description: page.description,
    url: address(page.route),
    hasPart: parts.map(({ title, route }) => ({
      "@type": "TechArticle",
      headline: title,
      url: address(route),
    })),
  };
}

export function software() {
  return [
    {
      "@context": "https://schema.org",
      "@type": "SoftwareApplication",
      name: "Fairlane",
      description: HOME.description,
      url: address("/"),
      applicationCategory: "DeveloperApplication",
      operatingSystem: "Linux, macOS, Windows",
      softwareRequirements: "Python 3.12 or newer",
      license: "https://www.apache.org/licenses/LICENSE-2.0",
      offers: { "@type": "Offer", price: "0", priceCurrency: "USD" },
      author,
    },
    { "@context": "https://schema.org", "@type": "WebSite", name: "Fairlane", url: address("/") },
  ];
}

/** The picture that a shared link shows. `npm run cards` draws it. */
export function cardOf(route: string): string {
  return `/cards/${route.replaceAll("/", " ").trim().replaceAll(" ", "-") || "home"}.jpg`;
}
