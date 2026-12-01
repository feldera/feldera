// Writes a copy of the OpenAPI spec with request samples (cURL, Node, Go,
// Python) on every endpoint, for the REST API reference (Redoc at /api/).
// Redoc shows the `x-codeSamples` of an operation as "Request samples".
//
// Usage: node scripts/add-code-samples.mjs <input openapi.json> <output openapi.json>

import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import Oas from "oas";
import oasToSnippet from "@readme/oas-to-snippet";

// The address that the rest of the docs use for a local Feldera instance.
const SERVER_URL = "http://127.0.0.1:8080";

const API_KEY_PLACEHOLDER = "<API_KEY>";

const LANGUAGES = [
  { target: ["shell", "curl"], lang: "Shell", label: "cURL" },
  { target: ["node", "fetch"], lang: "JavaScript", label: "Node" },
  { target: ["go", "native"], lang: "Go", label: "Go" },
  { target: ["python", "requests"], lang: "Python", label: "Python" },
];

// A path item can also hold keys such as `parameters` and `summary`.
const HTTP_METHODS = new Set(["get", "put", "post", "delete", "options", "head", "patch", "trace"]);

// Values for the request: placeholders for path parameters, and the spec's own
// example for required query parameters and the request body.
function buildRequestValues(operation) {
  const parameters = operation.getParameters();
  const placeholder = (parameter) => `{${parameter.name}}`;
  const pathValues = parameters
    .filter((parameter) => parameter.in === "path")
    .map((parameter) => [parameter.name, placeholder(parameter)]);
  const queryValues = parameters
    .filter((parameter) => parameter.in === "query" && parameter.required)
    .map((parameter) => [parameter.name, parameter.example ?? parameter.schema?.default ?? placeholder(parameter)]);
  const body = operation.getRequestBodyExamples()[0]?.examples?.[0]?.value;

  return {
    path: Object.fromEntries(pathValues),
    query: Object.fromEntries(queryValues),
    ...(body === undefined ? {} : { body }),
  };
}

// Returns a copy of `spec` with `x-codeSamples` on every operation.
export function addCodeSamples(spec) {
  const specWithSamples = structuredClone(spec);
  const oas = new Oas({ ...specWithSamples, servers: [{ url: SERVER_URL }] });
  const securitySchemeNames = Object.keys(specWithSamples.components?.securitySchemes ?? {});
  const auth = Object.fromEntries(securitySchemeNames.map((name) => [name, API_KEY_PLACEHOLDER]));

  for (const [urlPath, pathItem] of Object.entries(specWithSamples.paths ?? {})) {
    for (const method of Object.keys(pathItem).filter((key) => HTTP_METHODS.has(key))) {
      const operation = oas.operation(urlPath, method);
      const values = buildRequestValues(operation);
      pathItem[method]["x-codeSamples"] = LANGUAGES.map(({ target, lang, label }) => ({
        lang,
        label,
        // The generator URL-encodes the braces of path placeholders: show {pipeline_name}, not %7Bpipeline_name%7D.
        source: oasToSnippet(oas, operation, values, auth, target).code.replace(/%7B(\w+)%7D/g, "{$1}"),
      }));
    }
  }
  return specWithSamples;
}

function main() {
  const [inputPath, outputPath] = process.argv.slice(2);
  if (!inputPath || !outputPath) {
    throw new Error("usage: add-code-samples.mjs <input openapi.json> <output openapi.json>");
  }

  const spec = JSON.parse(fs.readFileSync(inputPath, "utf8"));
  fs.mkdirSync(path.dirname(outputPath), { recursive: true });
  fs.writeFileSync(outputPath, JSON.stringify(addCodeSamples(spec), null, 2));
}

// Run only as a command, not when a test imports this module.
if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  main();
}
