// Checks the built site: every internal link must lead to a page or file of
// dist/, and every #fragment to an element of that page. Runs after each build.
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { siteRoot } from './paths.mjs';

const dist = path.join(siteRoot, 'dist');
const origin = 'https://gomono.dev';
const decode = (s) =>
	s
		.replace(/&#(?:x([\da-f]+)|(\d+));/gi, (_, hex, dec) =>
			String.fromCodePoint(hex ? parseInt(hex, 16) : Number(dec)),
		)
		.replace(/&quot;/g, '"')
		.replace(/&lt;/g, '<')
		.replace(/&gt;/g, '>')
		.replace(/&amp;/g, '&');

const pages = new Map();
for (const file of readdirSync(dist, { recursive: true })) {
	if (!file.endsWith('.html')) continue;
	const html = readFileSync(path.join(dist, file), 'utf8');
	pages.set('/' + file.split(path.sep).join('/').replace(/(^|\/)index\.html$/, '$1'), {
		ids: new Set([...html.matchAll(/\sid="([^"]*)"/g)].map((m) => decode(m[1]))),
		links: new Set([...html.matchAll(/<a\s[^>]*?href="([^"]*)"/g)].map((m) => decode(m[1]))),
	});
}

const broken = [];
let checked = 0;
for (const [page, { links }] of pages) {
	for (const link of links) {
		const url = new URL(link, origin + page);
		if (url.origin !== origin) continue;
		checked++;
		const pathname = decodeURI(url.pathname);
		const target = pages.get(pathname);
		if (!target) {
			// A page without its trailing slash would cost a redirect.
			if (pathname.endsWith('/') || pages.has(pathname + '/') || !existsSync(path.join(dist, pathname)))
				broken.push(`${page}: ${link} (no such page)`);
		} else if (url.hash && !target.ids.has(decodeURIComponent(url.hash.slice(1)))) {
			broken.push(`${page}: ${link} (no such heading)`);
		}
	}
}
if (pages.size === 0) broken.push('dist/ holds no pages');
if (broken.length) {
	console.error(`Broken links:\n  ${broken.join('\n  ')}`);
	process.exit(1);
}
console.log(`Checked ${checked} internal links on ${pages.size} pages`);
