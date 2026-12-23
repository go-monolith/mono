// Copies the README of every example of the repository into the site as
// /examples/<name>/. The READMEs stay the only source: the copies are ignored
// by git and rewritten by every `npm run dev` and `npm run build`.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { examplesContentRoot, repoRoot, repoUrl } from './paths.mjs';

const examplesRoot = path.join(repoRoot, 'examples');

rmSync(examplesContentRoot, { recursive: true, force: true });
mkdirSync(examplesContentRoot, { recursive: true });

let count = 0;
for (const entry of readdirSync(examplesRoot, { withFileTypes: true })) {
	const readme = path.join(examplesRoot, entry.name, 'README.md');
	if (!entry.isDirectory() || !existsSync(readme)) continue;

	const source = readFileSync(readme, 'utf8');
	const heading = source.match(/^# (.+)\r?\n/);
	if (!heading) throw new Error(`examples/${entry.name}/README.md must start with a "# Title" line`);

	const title = heading[1].trim();
	const frontmatter = [
		`title: ${JSON.stringify(title)}`,
		`description: ${JSON.stringify(`${title} of the Mono Framework, with the source code on GitHub.`)}`,
		`editUrl: ${repoUrl}/edit/main/examples/${entry.name}/README.md`,
	];
	// The copy has no git history of its own.
	const committed = execFileSync('git', ['log', '-1', '--format=%cI', '--', readme], {
		cwd: repoRoot,
		encoding: 'utf8',
	}).trim();
	if (committed) frontmatter.push(`lastUpdated: ${committed}`);

	writeFileSync(
		path.join(examplesContentRoot, `${entry.name}.md`),
		`---\n${frontmatter.join('\n')}\n---\n\n` +
			`[Source code on GitHub](${repoUrl}/tree/main/examples/${entry.name})\n` +
			source.slice(heading[0].length),
	);
	count++;
}
console.log(`Synced ${count} example READMEs`);
