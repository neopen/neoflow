import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

const siteUrl = process.env.DOCUSAURUS_SITE_URL ?? 'https://flow.helpenx.com';
const baseUrl = process.env.DOCUSAURUS_BASE_URL ?? '/';

const config: Config = {
  title: 'NeoFlow',
  tagline: 'HelpenX 分布式工作流控制面',
  favicon: 'img/favicon.svg',
  url: siteUrl,
  baseUrl,
  organizationName: 'neopen',
  projectName: 'neoflow',
  trailingSlash: false,
  onBrokenLinks: 'warn',
  i18n: {
    defaultLocale: 'zh-Hans',
    locales: ['zh-Hans'],
  },
  markdown: {
    mermaid: true,
    format: 'md',
  },
  themes: ['@docusaurus/theme-mermaid'],
  presets: [
    [
      'classic',
      {
        docs: {
          path: '..',
          routeBasePath: 'docs',
          sidebarPath: './sidebars.ts',
          include: ['**/*.md'],
          exclude: ['website/**', 'internal/**'],
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],
  themeConfig: {
    image: 'img/logo.svg',
    colorMode: {
      defaultMode: 'light',
      respectPrefersColorScheme: true,
    },
    navbar: {
      title: 'NeoFlow',
      logo: {
        alt: 'NeoFlow',
        src: 'img/logo.svg',
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'docs',
          position: 'left',
          label: '文档',
        },
        {
          to: '/docs/quickstart',
          label: '快速开始',
          position: 'left',
        },
        {
          to: '/docs/roadmap',
          label: '路线图',
          position: 'left',
        },
        {
          href: 'https://github.com/neopen/neoflow',
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: '文档',
          items: [
            {label: '文档总览', to: '/docs'},
            {label: '快速开始', to: '/docs/quickstart'},
            {label: '架构设计', to: '/docs/architecture'},
            {label: 'HTTP 接口', to: '/docs/api'},
            {label: '传输与消息', to: '/docs/transport'},
            {label: '运维手册', to: '/docs/operations'},
          ],
        },
        {
          title: '项目',
          items: [
            {label: 'GitHub', href: 'https://github.com/neopen/neoflow'},
            {label: 'Issues', href: 'https://github.com/neopen/neoflow/issues'},
            {label: '路线图', to: '/docs/roadmap'},
          ],
        },
        {
          title: 'HelpenX',
          items: [
            {label: '官网', href: 'https://helpenx.com/'},
            {label: 'NeoTask', href: 'https://github.com/neopen/neotask'},
            {label: 'Shared Contracts', href: 'https://github.com/neopen/helpenx-shared-contracts'},
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} neopen (余一叶知秋尽). Licensed under Apache-2.0.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
