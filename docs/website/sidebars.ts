import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

const sidebars: SidebarsConfig = {
  docs: [
    {
      type: 'category',
      label: '开始使用',
      collapsed: false,
      items: ['index', 'quickstart', 'deployment'],
    },
    {
      type: 'category',
      label: '功能详解',
      collapsed: false,
      items: ['workflow-definition', 'scheduling', 'execution-authorization', 'recovery', 'sandbox'],
    },
    {
      type: 'category',
      label: '核心概念',
      collapsed: false,
      items: ['architecture', 'domain-model', 'state-machine', 'database'],
    },
    {
      type: 'category',
      label: '接口与协议',
      collapsed: false,
      items: ['api', 'transport'],
    },
    {
      type: 'category',
      label: '运行与维护',
      collapsed: false,
      items: ['operations'],
    },
    {
      type: 'category',
      label: '参考',
      collapsed: false,
      items: ['cli', 'configuration'],
    },
    {
      type: 'category',
      label: '版本规划',
      collapsed: false,
      items: ['roadmap'],
    },
  ],
};

export default sidebars;
