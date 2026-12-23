# Documentation site

The source of [gomono.dev](https://gomono.dev), built with [Astro](https://astro.build) and [Starlight](https://starlight.astro.build) and served by Cloudflare. It is a standalone Node.js project (22.23.4 or later) inside the Go repository.

```bash
cd docs/official
npm ci
npm run dev      # http://localhost:4321, live reload, no search
npm run build    # builds dist/ and checks every internal link and anchor
npm run preview  # serves dist/ as Cloudflare does, redirects and search included
```

`make docs-dev` and `make docs-build` do the same from the repository root.

## Writing pages

| Path | Holds |
|------|-------|
| `src/content/docs/` | The pages. `guides/testing.md` is `/guides/testing/`, `guides/index.md` is `/guides/` |
| `sidebar.mjs` | The navigation. Add a new page here |
| `public/_redirects`, `public/_headers` | Redirects and response headers. Add a redirect when a page moves |
| `scripts/` | Link resolver, example sync and link check |
| `astro.config.mjs`, `wrangler.jsonc` | Site and Cloudflare configuration |

- **Title:** a page starts with frontmatter holding a `title` and a `description`. The title is rendered as the heading, so the text has no `# Heading` of its own.
- **Links:** link to pages and repository files with relative file paths (`../api/container.md#dead-letters`), which also work on GitHub. The build turns them into site or GitHub URLs, and fails on a missing file or heading.
- **Notes:** `:::note`, `:::tip`, `:::caution` and `:::danger`, closed with `:::`.
- **Examples:** the pages under `/examples/` are copies of `examples/*/README.md`, made before each `dev` and `build`. Edit the README, and add a new example to `sidebar.mjs`.

## Deployment

The workflow [`docs-site.yaml`](../../.github/workflows/docs-site.yaml) builds the site for every pull request that touches it, and deploys it to Cloudflare on every such push to `main`. It can also be started by hand from the Actions tab.

The site is a Cloudflare Worker without code (`gomono-docs`) that serves the files of `dist/`.

### One-time setup

1. In the Cloudflare account that holds the `gomono.dev` zone, create an API token from the template **Edit Cloudflare Workers**, limited to that account and that zone.
2. Add two repository secrets on GitHub (Settings → Secrets and variables → Actions): `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`.
3. If the zone has an `A`, `AAAA` or `CNAME` record for `gomono.dev`, delete it. The deploy creates its own and fails when one is in the way.
4. Run the workflow. The first deploy creates the Worker, the DNS record and the certificate.

To roll back, run `npx wrangler rollback` in this folder, or use the Worker's Deployments tab.
