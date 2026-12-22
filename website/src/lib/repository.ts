import { readFile } from "node:fs/promises";
import { join, resolve } from "node:path";

/** The folder that holds the library. The site is built from the folder below it. */
export const REPOSITORY_ROOT = resolve(process.cwd(), "..");

export const repositoryPath = (file: string) => join(REPOSITORY_ROOT, file);
export const repositoryText = (file: string) => readFile(repositoryPath(file), "utf8");
