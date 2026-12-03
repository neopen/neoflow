# NeoFlow Website

Docusaurus site for the NeoFlow documentation and project homepage.

- Content source: [`../docs`](../docs), excluding `development-plan.md`
- Landing page: `src/pages/index.tsx`
- Deployment: [`.github/workflows/pages.yml`](../.github/workflows/pages.yml) via GitHub Pages artifacts

## Local development

```bash
cd website
npm install
npm start        # http://localhost:3000/
npm run build    # static output in build/
npm run serve    # preview the production build
```

## GitHub Pages

1. In the repository settings, open **Pages** and set **Source** to **GitHub Actions**.
2. Push to `main`, or run the `Deploy Docusaurus to GitHub Pages` workflow manually.
3. The production site is `https://flow.helpenx.com/`.

The build reads two optional repository variables; both already default to production values:

| Variable | Default | Purpose |
| --- | --- | --- |
| `DOCUSAURUS_SITE_URL` | `https://flow.helpenx.com` | Canonical site origin |
| `DOCUSAURUS_BASE_URL` | `/` | URL base path |

## Custom domain

`static/CNAME` pins `flow.helpenx.com`. Keep the DNS `CNAME` record pointing at
`neopen.github.io`, then enable **Enforce HTTPS** in the Pages settings after
DNS verification. Override `DOCUSAURUS_SITE_URL` and `DOCUSAURUS_BASE_URL` only
for preview deployments or a different domain.
