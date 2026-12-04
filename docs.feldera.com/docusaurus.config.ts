import type { PrismTheme } from "prism-react-renderer";
import type { Config } from "@docusaurus/types";
import type * as Preset from "@docusaurus/preset-classic";
import type * as Redocusaurus from "redocusaurus";
import openapi from "../openapi.json";
import oldApiPages from "./api-redirects.json";

// Redirects the old per-endpoint pages of docusaurus-plugin-openapi to the endpoint anchors on the
// Redoc page. api-redirects.json maps each old page slug to an operationId. The plugin made the
// slugs from the endpoint summaries, so the list is fixed: a later summary change must not move them.
const operationIds = new Set(
  Object.values(openapi.paths).flatMap((ops) => Object.values(ops).map((op: { operationId?: string }) => op.operationId)),
);
const unknownOperationIds = Object.values(oldApiPages).filter((id) => !operationIds.has(id));
if (unknownOperationIds.length > 0) {
  throw new Error(
    `api-redirects.json names operations that are not in openapi.json: ${unknownOperationIds.join(", ")}. ` +
      "Map the old slugs to the new operationId.",
  );
}
const apiRedirects = Object.entries(oldApiPages).map(([slug, operationId]) => ({
  from: `/api/${slug}`,
  to: `/api/#operation/${operationId}`,
}));

// A Redoc status color from a custom.css token. Redoc's defaults for light, dark and contrastText
// run color functions on main, which fail on var(), so all four are given.
const redocStatusColor = (token: string) => ({
  main: `var(${token})`,
  light: `color-mix(in oklch, var(${token}), white 40%)`,
  dark: `color-mix(in oklch, var(${token}), black 20%)`,
  contrastText: "#FFFFFF",
});

// The colors of a response code header. The background is the tint that Redoc uses by default.
const redocResponseColor = (token: string) => ({
  color: `var(${token})`,
  backgroundColor: `color-mix(in oklch, var(${token}) 7%, transparent)`,
  tabTextColor: `var(${token})`,
});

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
    require.resolve("./src/clientModules/redoc-field-meta.ts"),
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
          // Colors from the brand tokens in custom.css. Redoc computes shades from primaryColor,
          // text.primary and the schema and sidebar colors, so these are hex values. Redoc uses the
          // status and method colors as they are, so these are var() values.
          primaryColor: "#624EB3", // --color-violet
          theme: {
            colors: {
              text: { primary: "#605E5A" }, // --color-surface-600
              success: redocStatusColor("--color-success-800"),
              warning: redocStatusColor("--color-warning-900"),
              error: redocStatusColor("--color-error-700"),
              responses: {
                success: redocResponseColor("--color-success-800"),
                redirect: redocResponseColor("--color-warning-900"),
                error: redocResponseColor("--color-error-700"),
                info: redocResponseColor("--color-surface-500"),
              },
              // Method badges in the sidebar and in the endpoint URL bar.
              http: {
                get: "var(--color-success-800)",
                post: "var(--color-primary-500)",
                put: "var(--color-warning-900)",
                patch: "var(--color-warning-900)",
                delete: "var(--color-error-700)",
                options: "var(--color-surface-500)",
                head: "var(--color-surface-500)",
                basic: "var(--color-surface-500)",
                link: "var(--color-surface-500)",
              },
            },
            sidebar: { backgroundColor: "#FAF9F6", textColor: "#3F3D3A" }, // --color-paper, --color-surface-700
            rightPanel: { backgroundColor: "#0F100E", textColor: "#E9E6DF" }, // --code-bg, --code-text
            // Schema tables without tree lines, like the old per-endpoint pages.
            schema: {
              linesColor: "transparent",
              defaultDetailsWidth: "60%",
              typeNameColor: "#73716D", // --color-surface-500
              requireLabelColor: "#73716D", // --color-surface-500
              labelsTextSize: "0.75rem",
            },
            typography: {
              // The site's 1.7 is loose for the short endpoint descriptions. 1.4 matches the field descriptions.
              lineHeight: "1.4",
              code: { color: "#3F3D3A", backgroundColor: "#ECECEA" }, // --color-surface-700, --color-shell
            },
            // The menu button on narrow screens.
            fab: { color: "var(--ifm-color-primary)" },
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
