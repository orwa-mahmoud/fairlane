import { allPages, modified } from "../lib/pages";
import { ORIGIN } from "../site.mjs";

export async function GET() {
  const entries = (await allPages()).map(
    (page) => `  <url><loc>${ORIGIN}${page.route}</loc><lastmod>${modified(page)}</lastmod></url>`,
  );
  return new Response(
    `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${entries.join("\n")}\n</urlset>\n`,
    { headers: { "Content-Type": "application/xml" } },
  );
}
