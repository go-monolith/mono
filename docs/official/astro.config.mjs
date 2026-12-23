import { satteri } from '@astrojs/markdown-satteri';
import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import { repoLinks } from './scripts/repo-links.mjs';
import { sidebar } from './sidebar.mjs';

export default defineConfig({
	site: 'https://gomono.dev',
	trailingSlash: 'always',
	markdown: {
		processor: satteri({
			mdastPlugins: [repoLinks()],
			// Prose mentions flags and ranges; "--" must not become a dash.
			features: { smartPunctuation: false },
		}),
	},
	integrations: [
		starlight({
			title: 'Mono Framework',
			description:
				'Documentation of the Mono Framework, a Go framework for distributed modular monolith applications powered by NATS.io.',
			favicon: '/favicon.svg',
			social: [
				{ icon: 'github', label: 'GitHub', href: 'https://github.com/go-monolith/mono' },
			],
			editLink: {
				baseUrl: 'https://github.com/go-monolith/mono/edit/main/docs/official/',
			},
			lastUpdated: true,
			expressiveCode: {
				// Keep a leading "// file.go" comment in the code instead of moving it
				// to the title of the block.
				frames: { extractFileNameFromCode: false },
			},
			sidebar,
		}),
	],
});
