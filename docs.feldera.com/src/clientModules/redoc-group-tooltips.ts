// Shows the description of each endpoint group of the REST API reference
// (Redoc at /api/) as the tooltip of the group title in the sidebar. The
// description is the sentence that Redoc shows at the top of the group. The
// sentences come from `tags(...)` in crates/pipeline-manager/src/api/main.rs.

import type { ClientModule } from "@docusaurus/types";

const GROUP_TITLE_SELECTOR =
  '.redoc-wrap .menu-content li[depth="1"][data-item-id^="tag/"] > label > span[title]';

function setGroupTooltips(): void {
  document.querySelectorAll<HTMLElement>(GROUP_TITLE_SELECTOR).forEach((title) => {
    // The sidebar item and the group section in the page share the ID, for example "tag/Platform".
    const groupId = title.closest("li")?.dataset.itemId;
    const description = groupId && document.getElementById(groupId)?.querySelector(".redoc-markdown")?.textContent?.trim();
    if (description) title.title = description;
  });
}

const clientModule: ClientModule = {
  onRouteDidUpdate() {
    setGroupTooltips();
  },
};

export default clientModule;
