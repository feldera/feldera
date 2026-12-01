import type { PrismTheme } from "prism-react-renderer";
import type { Config } from "@docusaurus/types";
import type * as Preset from "@docusaurus/preset-classic";
import type * as Redocusaurus from "redocusaurus";
import kebabCase from "lodash/kebabCase";
import openapi from "../openapi.json";

// Redirects the per-endpoint pages of docusaurus-plugin-openapi (/api/<summary in kebab case>)
// to the endpoint anchors on the Redoc page.
const apiRedirects = Object.values(openapi.paths)
  .flatMap((ops) => Object.values(ops) as { operationId?: string; summary?: string }[])
  .filter((op) => op.operationId)
  .map((op) => ({ from: `/api/${kebabCase(op.summary)}`, to: `/api/#operation/${op.operationId}` }));

// Code block theme: the website's dark code window. The colours come from
// felderaDarkTheme (website2/src/utils/shiki-theme.mjs), mapped to Prism
// token types. The ground is Onyx (website2/docs/design-system.md, section 9).
// Paper text, light Moss strings, light Clay numbers, types and keys.
const felderaCodeTheme: PrismTheme = {
  plain: {
    color: "#E9E6DF",
    backgroundColor: "#0F100E",
  },
  styles: [
    {
      types: ["comment", "prolog", "doctype", "cdata"],
      style: { color: "#9A9384" },
    },
    {
      types: ["punctuation", "operator", "variable", "tag", "attr-name", "namespace", "url", "entity"],
      style: { color: "#E9E6DF" },
    },
    {
      types: ["keyword", "atrule", "important", "selector"],
      style: { color: "#F4F2EB" },
    },
    {
      types: ["string", "char", "attr-value", "regex", "inserted"],
      style: { color: "#C4C49A" },
    },
    {
      types: ["number", "boolean", "constant", "symbol", "builtin", "property"],
      style: { color: "#D9AE80" },
    },
    {
      types: ["function"],
      style: { color: "#9CC1D3" },
    },
    {
      types: ["class-name"],
      style: { color: "#D8C9BA" },
    },
    {
      types: ["deleted"],
      style: { color: "#E8857A" },
    },
  ],
};

const config: Config = {
  title: "Feldera Documentation",
  tagline: "Keep arbitrarily complex SQL queries instantly fresh over changing data.",
  // The favicon links are in headTags below, so they are in the HTML on every page, like feldera.com.

  // Set the production url of your site here
  url: "https://docs.feldera.com",
  // Set the /<baseUrl>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl: "/",

  // The static host serves canonical pages with a trailing slash and 301s the
  // non-slash form to it. Match that so generated links, canonical tags, and
  // sitemap entries point at the served URL instead of a redirect.
  trailingSlash: true,

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: "feldera", // Usually your GitHub org/user name.
  projectName: "feldera", // Usually your repo name.

  onBrokenLinks: "throw",
  markdown: {
    hooks: {
      onBrokenMarkdownLinks: "warn",
    },
  },

  // Light only: also stop the automatic dark mode of mobile browsers
  headTags: [
    {
      tagName: "meta",
      attributes: {
        name: "color-scheme",
        content: "only light",
      },
    },
    // Same favicon as feldera.com: the .ico for browsers without SVG icons, then the SVG, which turns
    // light in a dark browser theme.
    {
      tagName: "link",
      attributes: {
        rel: "icon",
        href: "/img/favicon.ico",
        sizes: "any",
      },
    },
    {
      tagName: "link",
      attributes: {
        rel: "icon",
        href: "/img/favicon.svg",
        type: "image/svg+xml",
      },
    },
  ],

  clientModules: [
    require.resolve("./src/clientModules/detect-os.ts"),
    require.resolve("./src/clientModules/redoc-follow-active-item.ts"),
    require.resolve("./src/clientModules/redoc-group-tooltips.ts"),
    // Brand fonts, self-hosted: DM Sans for text, Geist Mono for labels and code.
    require.resolve("@fontsource-variable/dm-sans/wght.css"),
    require.resolve("@fontsource-variable/geist-mono/wght.css"),
  ],

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: "en",
    locales: ["en"],
  },

  presets: [
    [
      "classic",
      {
        docs: {
          path: "docs",
          sidebarPath: "./docs/sidebars.js",
          routeBasePath: "/",
        },
        theme: {
          customCss: "./src/css/custom.css",
        },
        sitemap: {
          // Emit a real freshness signal; changefreq/priority are ignored by
          // search engines, but lastmod is honored.
          lastmod: "date",
          // Keep utility routes and the raw OpenAPI spec out of the sitemap.
          ignorePatterns: ["/search", "/**/openapi.json/**", "/**/openapi.json"],
        },
      } satisfies Preset.Options,
    ],
    [
      "redocusaurus",
      {
        specs: [{ id: "feldera-api", spec: "openapi/openapi.json", route: "/api/" }],
        theme: {
          // Colors from the brand tokens in custom.css. Redoc computes shades from
          // them, so they must be hex values, not var() or oklch().
          primaryColor: "#624EB3", // --color-violet
          theme: {
            colors: { text: { primary: "#605E5A" } }, // --color-surface-600
            sidebar: { backgroundColor: "#FAF9F6", textColor: "#3F3D3A" }, // --color-paper, --color-surface-700
            rightPanel: { backgroundColor: "#0F100E", textColor: "#E9E6DF" }, // --code-bg, --code-text
          },
          options: {
            // The request body schema and the code samples already show the payload.
            hideRequestPayloadSample: true,
            // Height of the sticky site navbar (--ifm-navbar-height). The default selector
            // "nav.navbar" resolves to 0 during the server render. With 0, the sidebar starts
            // under the navbar, and after a sidebar click or a link to an endpoint, the URL hash
            // names the endpoint before it.
            scrollYOffset: 64,
          },
        },
      },
    ] satisfies Redocusaurus.PresetEntry,
  ],

  plugins: [
    [
      "@docusaurus/plugin-client-redirects",
      {
        redirects: [
          ...apiRedirects,
          { from: "/api/introduction", to: "/api/" },
          {
            from: "/use_cases",
            to: "/tutorials",
          },
          {
            from: "/api/retrieve-authentication-provider-configuration",
            to: "/api/#operation/get_config_authentication",
          },
          {
            from: "/api/retrieve-general-configuration",
            to: "/api/#operation/get_config",
          },
          {
            from: "/api/retrieve-the-list-of-demos",
            to: "/api/#operation/get_config_demos",
          },
          {
            from: "/api/retrieve-current-session-information",
            to: "/api/#operation/get_config_session",
          },
          {
            from: "/api/retrieve-the-list-of-api-keys",
            to: "/api/#operation/list_api_keys",
          },
          {
            from: "/api/create-a-new-api-key",
            to: "/api/#operation/post_api_key",
          },
          {
            from: "/api/retrieve-an-api-key",
            to: "/api/#operation/get_api_key",
          },
          {
            from: "/api/delete-an-api-key",
            to: "/api/#operation/delete_api_key",
          },
          {
            from: "/api/get-health",
            to: "/api/#operation/get_cluster_health",
          },
          {
            from: "/api/retrieve-the-metrics-of-all-running-pipelines-belonging-to-this-tenant",
            to: "/api/#operation/get_metrics",
          },
          {
            from: "/api/retrieve-the-list-of-pipelines",
            to: "/api/#operation/list_pipelines",
          },
          {
            from: "/api/create-a-new-pipeline",
            to: "/api/#operation/post_pipeline",
          },
          {
            from: "/api/retrieve-a-pipeline",
            to: "/api/#operation/get_pipeline",
          },
          {
            from: "/api/fully-update-a-pipeline-if-it-already-exists-otherwise-create-a-new-pipeline",
            to: "/api/#operation/put_pipeline",
          },
          {
            from: "/api/delete-a-pipeline",
            to: "/api/#operation/delete_pipeline",
          },
          {
            from: "/api/partially-update-a-pipeline",
            to: "/api/#operation/patch_pipeline",
          },
          {
            from: "/api/clears-the-pipeline-storage-asynchronously",
            to: "/api/#operation/post_pipeline_clear",
          },
          {
            from: "/api/requests-the-pipeline-to-pause-which-it-will-do-asynchronously",
            to: "/api/#operation/post_pipeline_pause",
          },
          {
            from: "/api/requests-the-pipeline-to-resume-which-it-will-do-asynchronously",
            to: "/api/#operation/post_pipeline_resume",
          },
          {
            from: "/api/start-the-pipeline-asynchronously-by-updating-the-desired-status",
            to: "/api/#operation/post_pipeline_start",
          },
          {
            from: "/api/stop-the-pipeline-asynchronously-by-updating-the-desired-state",
            to: "/api/#operation/post_pipeline_stop",
          },
          {
            from: "/api/recompile-a-pipeline-with-the-feldera-runtime-version-included-in-the",
            to: "/api/#operation/post_update_runtime",
          },
          {
            from: "/api/requests-the-pipeline-to-activate-if-it-is-currently-in-standby-mode-which-it-will-do",
            to: "/api/#operation/post_pipeline_activate",
          },
          {
            from: "/api/approves-the-pipeline-to-proceed-with-bootstrapping",
            to: "/api/#operation/post_pipeline_approve",
          },
          {
            from: "/api/initiates-checkpoint-for-a-running-or-paused-pipeline",
            to: "/api/#operation/checkpoint_pipeline",
          },
          {
            from: "/api/syncs-latest-checkpoints-to-the-object-store-configured-in-pipeline-config",
            to: "/api/#operation/sync_checkpoint",
          },
          {
            from: "/api/retrieve-status-of-checkpoint-sync-activity-in-a-pipeline",
            to: "/api/#operation/get_checkpoint_sync_status",
          },
          {
            from: "/api/retrieve-status-of-checkpoint-activity-in-a-pipeline",
            to: "/api/#operation/get_checkpoint_status",
          },
          {
            from: [
              "/api/retrieve-the-circuit-performance-profile-of-a-running-or-paused-pipeline",
              "/api/get-performance-profile",
            ],
            to: "/api/#operation/get_pipeline_circuit_json_profile",
          },
          {
            from: "/api/commit-the-current-transaction",
            to: "/api/#operation/commit_transaction",
          },
          {
            from: "/api/check-the-status-of-a-completion-token-returned-by-the-ingress-or-completion-token",
            to: "/api/#operation/completion_status",
          },
          {
            from: "/api/subscribe-to-a-stream-of-updates-from-a-sql-view-or-table",
            to: "/api/#operation/http_output",
          },
          {
            from: "/api/retrieve-the-heap-profile-of-a-running-or-paused-pipeline",
            to: "/api/#operation/get_pipeline_heap_profile",
          },
          {
            from: "/api/push-data-to-a-sql-table",
            to: "/api/#operation/http_input",
          },
          {
            from: "/api/retrieve-logs-of-a-pipeline-as-a-stream",
            to: "/api/#operation/get_pipeline_logs",
          },
          {
            from: "/api/retrieve-circuit-metrics-of-a-running-or-paused-pipeline",
            to: "/api/#operation/get_pipeline_metrics",
          },
          {
            from: "/api/execute-an-ad-hoc-sql-query-in-a-running-or-paused-pipeline",
            to: "/api/#operation/pipeline_adhoc_sql",
          },
          {
            from: "/api/start-a-transaction",
            to: "/api/#operation/start_transaction",
          },
          {
            from: "/api/retrieve-statistics-e-g-performance-counters-of-a-running-or-paused-pipeline",
            to: "/api/#operation/get_pipeline_stats",
          },
          {
            from: "/api/generate-a-support-bundle-for-a-pipeline",
            to: "/api/#operation/get_pipeline_support_bundle",
          },
          {
            from: "/api/generate-a-completion-token-for-an-input-connector",
            to: "/api/#operation/completion_token",
          },
          {
            from: "/api/retrieve-the-status-of-an-input-connector",
            to: "/api/#operation/get_pipeline_input_connector_status",
          },
          {
            from: "/api/start-resume-or-pause-the-input-connector",
            to: "/api/#operation/post_pipeline_input_connector_action",
          },
          {
            from: "/api/retrieve-time-series-for-statistics-of-a-running-or-paused-pipeline",
            to: "/api/#operation/get_pipeline_time_series",
          },
          {
            from: "/api/stream-time-series-for-statistics-of-a-running-or-paused-pipeline",
            to: "/api/#operation/get_pipeline_time_series_stream",
          },
          {
            from: "/api/retrieve-the-status-of-an-output-connector",
            to: "/api/#operation/get_pipeline_output_connector_status",
          },
          {
            from: "/get-started/enterprise/kubernetes-guides/eks/ingress",
            to: "/get-started/enterprise/kubernetes-guides/eks/envoy-gateway",
          },
          {
            from: "/enterprise/kubernetes-guides/k3d",
            to: "/get-started/enterprise/kubernetes-guides/k3d",
          },
          {
            from: "/connectors/sources/kafka/debezium",
            to: "/connectors/sources/debezium",
          },
        ],
      },
    ],

    [
      "posthog-docusaurus",
      {
        apiKey: "phc_p6JuLSh7rq4M8WsXvxJsooG9yfWT7GhzddPWnfPjJV3g",
        enableInDevelopment: true,
      },
    ],
    "docusaurus-plugin-hubspot",
  ],

  themeConfig: {
    //image: 'img/docusaurus-social-card.jpg',
    colorMode: {
      defaultMode: "light",
      disableSwitch: true,
      respectPrefersColorScheme: false,
    },
    hubspot: {
      accountId: 45801078,
      async: true,
      defer: true,
    },
    algolia: {
      appId: "WX24466N8W",
      apiKey: "8cce7b26a5c025f69008e3f843dab4cc",
      indexName: "feldera",
    },
    navbar: {
      logo: {
        alt: "Feldera Logo",
        src: "img/logo-black.svg",
        href: "https://www.feldera.com",
      },
      items: [
        // Guide | Reference | Changelog. Use cases live in the Guides section of the Guide.
        {
          type: "docSidebar",
          sidebarId: "docsSidebar",
          label: "Guide",
          position: "left",
        },
        {
          type: "dropdown",
          label: "Reference",
          position: "left",
          items: [
            { label: "SQL", to: "/sql" },
            { label: "Connectors", to: "/connectors" },
            { label: "REST API", href: "pathname:///api" },
            { label: "Python SDK", href: "pathname:///python/" },
          ],
        },
        {
          label: "Changelog",
          to: "/changelog",
          position: "left",
        },
        {
          type: "dropdown",
          label: "Community",
          position: "right",
          items: [
            {
              label: "Slack",
              href: "https://join.slack.com/t/felderacommunity/shared_invite/zt-3vf3n5dj5-HJuC1DFFY2wE1_AZUyNxqw",
            },
            {
              label: "Discord",
              href: "https://discord.com/invite/s6t5n9UzHE",
            },
            {
              label: "GitHub",
              href: "https://github.com/feldera/feldera",
            },
          ],
        },
      ],
    },
    footer: {
      style: "light",
      links: [
        {
          title: "Docs",
          items: [
            {
              label: "Get Started",
              to: "/get-started",
            },
            {
              label: "Tutorial",
              to: "/tutorials/basics/part1",
            },
            {
              label: "Guides",
              to: "/tutorials",
            },
            {
              label: "SQL Reference",
              to: "/sql/intro",
            },
          ],
        },
        {
          title: "Community",
          items: [
            {
              label: "Slack",
              href: "https://join.slack.com/t/felderacommunity/shared_invite/zt-3vf3n5dj5-HJuC1DFFY2wE1_AZUyNxqw",
            },
            {
              label: "Discord",
              href: "https://discord.com/invite/s6t5n9UzHE",
            },
            {
              label: "Bluesky",
              href: "https://bsky.app/profile/feldera.bsky.social",
            },
          ],
        },
        {
          title: "More",
          items: [
            {
              label: "GitHub",
              href: "https://github.com/feldera/feldera",
            },
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} Feldera Inc.`,
    },
    prism: {
      theme: felderaCodeTheme,
      darkTheme: felderaCodeTheme,
    },
    headTags: [
      // Declare a <link> preconnect tag
      {
        tagName: "link",
        attributes: {
          rel: "preconnect",
          href: "https://feldera.com",
        },
      },
      // Declare some json-ld structured data
      {
        tagName: "script",
        attributes: {
          type: "application/ld+json",
        },
        innerHTML: JSON.stringify({
          "@type": ["Organization", "Brand"],
          name: "Feldera Documentation",
          url: "https://www.feldera.com/",
          logo: "http://www.feldera.com/docs/img/logo.svg",
        }),
      },
    ],
  } satisfies Preset.ThemeConfig,
};

export default config;
