import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'EventFlow',
  description: 'Lightweight event-sourced workflow orchestration on PostgreSQL',
  
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/logo.svg' }],
  ],

  themeConfig: {
    logo: '/logo.svg',
    
    nav: [
      { text: 'Guide', link: '/guide/introduction' },
      { text: 'API', link: '/api/core' },
      { text: 'Examples', link: '/examples/experiment-validation' },
      {
        text: 'v0.1.0',
        items: [
          { text: 'Changelog', link: '/changelog' },
          { text: 'GitHub', link: 'https://github.com/yohannesHL/eventflow' },
        ],
      },
    ],

    sidebar: {
      '/guide/': [
        {
          text: 'Getting Started',
          items: [
            { text: 'Introduction', link: '/guide/introduction' },
            { text: 'Quick Start', link: '/guide/quick-start' },
            { text: 'Core Concepts', link: '/guide/core-concepts' },
            { text: 'Installation', link: '/guide/installation' },
          ],
        },
        {
          text: 'Fundamentals',
          items: [
            { text: 'Workflows', link: '/guide/workflows' },
            { text: 'Events', link: '/guide/events' },
            { text: 'Reducers', link: '/guide/reducers' },
            { text: 'Reactors', link: '/guide/reactors' },
            { text: 'Effects', link: '/guide/effects' },
          ],
        },
        {
          text: 'Advanced',
          items: [
            { text: 'Worker Architecture', link: '/guide/workers' },
            { text: 'Projections (CQRS)', link: '/guide/projections' },
            { text: 'Scheduling & Cron', link: '/guide/scheduling' },
            { text: 'Testing Workflows', link: '/guide/testing' },
            { text: 'Observability', link: '/guide/observability' },
            { text: 'Deployment', link: '/guide/deployment' },
          ],
        },
      ],
      '/api/': [
        {
          text: 'API Reference',
          items: [
            { text: '@eventflow/core', link: '/api/core' },
            { text: '@eventflow/events', link: '/api/events' },
            { text: '@eventflow/runtime', link: '/api/runtime' },
            { text: '@eventflow/postgres', link: '/api/postgres' },
            { text: '@eventflow/worker', link: '/api/worker' },
            { text: '@eventflow/client', link: '/api/client' },
            { text: '@eventflow/testing', link: '/api/testing' },
            { text: '@eventflow/scheduler', link: '/api/scheduler' },
            { text: '@eventflow/projections', link: '/api/projections' },
            { text: '@eventflow/observability', link: '/api/observability' },
          ],
        },
      ],
      '/examples/': [
        {
          text: 'Examples',
          items: [
            { text: 'Experiment Validation', link: '/examples/experiment-validation' },
            { text: 'AI Agent Orchestration', link: '/examples/ai-agent' },
          ],
        },
      ],
    },

    socialLinks: [
      { icon: 'github', link: 'https://github.com/yohannesHL/eventflow' },
    ],

    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Copyright © 2026 EventFlow Contributors',
    },

    search: {
      provider: 'local',
    },

    editLink: {
      pattern: 'https://github.com/yohannesHL/eventflow/edit/main/apps/docs/:path',
    },
  },
})
