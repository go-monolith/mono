import { fileURLToPath } from 'node:url';

export const siteRoot = fileURLToPath(new URL('..', import.meta.url));
export const repoRoot = fileURLToPath(new URL('../../..', import.meta.url));
export const contentRoot = fileURLToPath(new URL('../src/content/docs', import.meta.url));
export const examplesContentRoot = fileURLToPath(
	new URL('../src/content/docs/examples', import.meta.url),
);
export const repoUrl = 'https://github.com/go-monolith/mono';
