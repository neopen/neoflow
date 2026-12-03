# NeoFlow Website

Docusaurus site for the NeoFlow documentation and project homepage.

- Content source: [`../docs`](../docs), excluding `development-plan.md`
- Landing page: `src/pages/index.tsx`
- Deployment: [`.github/workflows/pages.yml`](../.github/workflows/pages.yml) via GitHub Pages artifacts

## Local development

```bash
cd website
npm install
npm start        # http://localhost:3000/neoflow/
npm run build    # static output in build/
npm run serve    # preview the production build
```

## GitHub Pages

1. In the repository settings, open **Pages** and set **Source** to **GitHub Actions**.
2. Push to `main`, or run the `Deploy Docusaurus to GitHub Pages` workflow manually.
3. The default site URL is `https://neopen.github.io/neoflow/`.

The build reads two optional repository variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `DOCUSAURUS_SITE_URL` | `https://neopen.github.io` | Canonical site origin |
| `DOCUSAURUS_BASE_URL` | `/neoflow/` | URL base path; use `/` with a custom domain |

## Custom domain

1. Copy `static/CNAME.example` to `static/CNAME` and adjust the domain.
2. Set repository variables:
   - `DOCUSAURUS_SITE_URL=https://neoflow.helpenx.com`
   - `DOCUSAURUS_BASE_URL=/`
3. Add a DNS `CNAME` from `neoflow.helpenx.com` to `neopen.github.io`.
4. Enable **Enforce HTTPS** in the Pages settings after DNS verification.

The example assumes `neoflow.helpenx.com`. Remove `static/CNAME` if you prefer the default GitHub Pages URL.
