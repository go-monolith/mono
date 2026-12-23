// Markdown plugin that resolves relative links when the site is built.
//
// The pages link to each other, and to files of the repository, with relative
// file paths, so the links also work when a page is read on GitHub:
//
//   ../api/container.md#dead-letters         -> /api/container/#dead-letters
//   ../../../../../../examples/basic/README.md -> /examples/basic/
//   ../../../../../../codecov.yml            -> the file on GitHub
//
// A link to a file that does not exist fails the build.
import { existsSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { contentRoot, examplesContentRoot, repoRoot, repoUrl } from './paths.mjs';

const isInside = (dir, file) => file.startsWith(dir + path.sep);

function pageUrl(relative) {
	const slug = relative
		.split(path.sep)
		.join('/')
		.replace(/\.mdx?$/, '')
		.replace(/(^|\/)index$/, '');
	return slug ? `/${slug}/` : '/';
}

export function resolveLink(url, file) {
	// Absolute URLs, site paths, and anchors of the same page.
	if (/^([a-z][a-z\d+.-]*:|\/|#)/i.test(url) || url === '') return url;

	const [, target, suffix] = url.match(/^([^?#]*)(.*)$/);
	// A copied example README keeps the links of its place in the repository.
	const baseDir = isInside(examplesContentRoot, file)
		? path.join(repoRoot, 'examples', path.basename(file, '.md'))
		: path.dirname(file);
	const resolved = path.resolve(baseDir, decodeURI(target));

	if (!existsSync(resolved)) {
		throw new Error(`Broken link "${url}" in ${path.relative(repoRoot, file)}`);
	}
	if (isInside(contentRoot, resolved) && /\.mdx?$/.test(resolved)) {
		return pageUrl(path.relative(contentRoot, resolved)) + suffix;
	}
	const relative = path.relative(repoRoot, resolved).split(path.sep).join('/');
	const example = relative.match(/^examples\/([^/]+)\/README\.md$/);
	if (example) return `/examples/${example[1]}/${suffix}`;
	if (relative.startsWith('..')) {
		throw new Error(`Link "${url}" in ${path.relative(repoRoot, file)} leaves the repository`);
	}
	const kind = statSync(resolved).isDirectory() ? 'tree' : 'blob';
	return `${repoUrl}/${kind}/main/${relative}${suffix}`;
}

export function repoLinks() {
	const visit = (node, ctx) => {
		if (!ctx.fileURL) return;
		const url = resolveLink(node.url, fileURLToPath(ctx.fileURL));
		if (url !== node.url) ctx.setProperty(node, 'url', url);
	};
	return { name: 'repo-links', link: visit, definition: visit };
}
