import { ORIGIN } from "../site.mjs";

export const GET = () => new Response(`User-agent: *\nAllow: /\n\nSitemap: ${ORIGIN}/sitemap.xml\n`);
