import { readdir } from "node:fs/promises";

import { repositoryPath, repositoryText } from "../../lib/repository";

const FOLDER = "docs/images";

/** The pictures of the documentation, at the address that its pages use. */
export async function getStaticPaths() {
  const files = await readdir(repositoryPath(FOLDER));
  return files.map((file) => ({ params: { name: file.replace(/\.svg$/, "") } }));
}

export async function GET({ params }: { params: { name: string } }) {
  return new Response(await repositoryText(`${FOLDER}/${params.name}.svg`), {
    headers: { "Content-Type": "image/svg+xml" },
  });
}
