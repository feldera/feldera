// Shows the type and the optionality of each schema field under the field name
// in the REST API reference (Redoc at /api/), for example "string · optional",
// like the old per-endpoint pages. Redoc shows the type in the details cell and
// labels only required fields, and it has no option to change this. This module
// writes the line into the name cell. custom.css then hides Redoc's type line
// and "required" label in the rows that have this line.

import type { ClientModule } from "@docusaurus/types";

const CONTENT_SELECTOR = ".redoc-wrap .api-content";
const META_CLASS = "field-meta";

function writeFieldMeta(nameCell: HTMLElement): void {
  const typeLine = nameCell.nextElementSibling?.querySelector(":scope > div > div:first-child");
  if (!typeLine) return;
  const type = typeLine.textContent?.replace(/\s+/g, " ").trim();
  if (!type) return;
  // Redoc's "required" label is the only div in the name cell.
  const isRequired = nameCell.querySelector(":scope > div") !== null;
  const text = `${type} · ${isRequired ? "required" : "optional"}`;

  let meta = nameCell.querySelector<HTMLElement>(`:scope > .${META_CLASS}`);
  if (!meta) {
    meta = document.createElement("span");
    meta.className = META_CLASS;
    nameCell.append(meta);
  }
  // Write only on a change, so that this write does not start the observer again.
  if (meta.textContent !== text) meta.textContent = text;
}

function writeAllFieldMeta(content: HTMLElement): void {
  content.querySelectorAll<HTMLElement>('td[kind="field"]').forEach(writeFieldMeta);
}

let isFrameScheduled = false;
let fieldObserver: MutationObserver | undefined;

const clientModule: ClientModule = {
  onRouteDidUpdate() {
    fieldObserver?.disconnect();
    const content = document.querySelector<HTMLElement>(CONTENT_SELECTOR);
    if (!content) return;
    writeAllFieldMeta(content);
    // Redoc adds rows when the reader opens a response or a nested object, and it changes
    // rows when the reader picks another oneOf variant.
    fieldObserver = new MutationObserver(() => {
      if (isFrameScheduled) return;
      isFrameScheduled = true;
      requestAnimationFrame(() => {
        isFrameScheduled = false;
        writeAllFieldMeta(content);
      });
    });
    fieldObserver.observe(content, { subtree: true, childList: true, characterData: true });
  },
};

export default clientModule;
