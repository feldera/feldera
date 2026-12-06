// Tests for scripts/add-code-samples.mjs. Run with `yarn test:unit`.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { addCodeSamples } from "../../scripts/add-code-samples.mjs";

const DOCS_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const SCRIPT = path.join(DOCS_DIR, "scripts/add-code-samples.mjs");
const FELDERA_SPEC_PATH = path.join(DOCS_DIR, "../openapi.json");

const BEARER_SCHEME = "JSON web token (JWT) or API key";

// A minimal spec with one operation, GET /v0/things by default. The fields of `operation` override its defaults.
function makeSpec({ path: urlPath = "/v0/things", method = "get", operation = {}, withSecurity = true } = {}) {
  return {
    openapi: "3.0.3",
    info: { title: "test", version: "1" },
    paths: {
      [urlPath]: {
        [method]: {
          operationId: "test_operation",
          responses: { 200: { description: "OK" } },
          ...(withSecurity ? { security: [{ [BEARER_SCHEME]: [] }] } : {}),
          ...operation,
        },
      },
    },
    components: withSecurity ? { securitySchemes: { [BEARER_SCHEME]: { type: "http", scheme: "bearer" } } } : {},
  };
}

// The generated samples of one operation, keyed by label (cURL, Node, Go, Python).
function samplesOf(spec, urlPath = "/v0/things", method = "get") {
  const samples = addCodeSamples(spec).paths[urlPath][method]["x-codeSamples"];
  return Object.fromEntries(samples.map((sample) => [sample.label, sample.source]));
}

function queryParameter(name, extra = {}) {
  return { name, in: "query", schema: { type: "string" }, ...extra };
}

describe("addCodeSamples", () => {
  it("adds cURL, Node, Go and Python samples in this order", () => {
    const samples = addCodeSamples(makeSpec()).paths["/v0/things"].get["x-codeSamples"];
    assert.deepEqual(
      samples.map(({ lang, label }) => [lang, label]),
      [
        ["Shell", "cURL"],
        ["JavaScript", "Node"],
        ["Go", "Go"],
        ["Python", "Python"],
      ],
    );
  });

  it("sends every sample to the local Feldera address", () => {
    for (const [label, source] of Object.entries(samplesOf(makeSpec()))) {
      assert.match(source, /http:\/\/127\.0\.0\.1:8080\/v0\/things/, `${label} sample:\n${source}`);
    }
  });

  it("shows path parameters as {name} placeholders, not URL-encoded", () => {
    const spec = makeSpec({
      path: "/v0/pipelines/{pipeline_name}",
      operation: { parameters: [{ name: "pipeline_name", in: "path", required: true, schema: { type: "string" } }] },
    });
    for (const [label, source] of Object.entries(samplesOf(spec, "/v0/pipelines/{pipeline_name}"))) {
      assert.match(source, /\/v0\/pipelines\/\{pipeline_name\}/, `${label} sample:\n${source}`);
      assert.doesNotMatch(source, /%7B|%7D/, `${label} sample:\n${source}`);
    }
  });

  it("fills a required query parameter with its example", () => {
    const spec = makeSpec({ operation: { parameters: [queryParameter("format", { required: true, example: "json" })] } });
    assert.match(samplesOf(spec).cURL, /\?format=json/);
  });

  it("fills a required query parameter without an example with its schema default", () => {
    const parameter = queryParameter("format", { required: true, schema: { type: "string", default: "csv" } });
    const spec = makeSpec({ operation: { parameters: [parameter] } });
    assert.match(samplesOf(spec).cURL, /\?format=csv/);
  });

  it("fills a required query parameter without an example or default with a placeholder", () => {
    const spec = makeSpec({ operation: { parameters: [queryParameter("format", { required: true })] } });
    assert.match(samplesOf(spec).cURL, /\?format=\{format\}/);
  });

  it("leaves out optional query parameters", () => {
    const spec = makeSpec({ operation: { parameters: [queryParameter("selector", { example: "status" })] } });
    const curl = samplesOf(spec).cURL;
    assert.doesNotMatch(curl, /selector/, curl);
  });

  it("sends the example request body", () => {
    const spec = makeSpec({
      method: "post",
      operation: {
        requestBody: {
          content: { "application/json": { schema: { type: "object" }, example: { name: "example1" } } },
        },
      },
    });
    const samples = samplesOf(spec, "/v0/things", "post");
    assert.match(samples.cURL, /--data[\s\S]*"name": ?"example1"/, samples.cURL);
    assert.match(samples.Python, /"name": ?"example1"/, samples.Python);
  });

  it("sends no body when the operation has none", () => {
    const curl = samplesOf(makeSpec()).cURL;
    assert.doesNotMatch(curl, /--data/, curl);
  });

  it("authorizes with an API key placeholder when the operation needs a security scheme", () => {
    const curl = samplesOf(makeSpec()).cURL;
    assert.match(curl, /authorization: Bearer <API_KEY>/, curl);
  });

  it("sends no authorization header when the spec has no security scheme", () => {
    const curl = samplesOf(makeSpec({ withSecurity: false })).cURL;
    assert.doesNotMatch(curl, /authorization/i, curl);
  });

  it("skips path item keys that are not HTTP methods", () => {
    const spec = makeSpec();
    spec.paths["/v0/things"].summary = "Things";
    spec.paths["/v0/things"].parameters = [];

    const pathItem = addCodeSamples(spec).paths["/v0/things"];
    assert.equal(pathItem.summary, "Things");
    assert.deepEqual(pathItem.parameters, []);
    assert.equal(pathItem.get["x-codeSamples"].length, 4);
  });

  it("returns a spec without paths unchanged", () => {
    const spec = { openapi: "3.0.3", info: { title: "test", version: "1" } };
    assert.deepEqual(addCodeSamples(spec), spec);
  });

  it("does not change the input spec", () => {
    const spec = makeSpec();
    const copyBefore = structuredClone(spec);
    addCodeSamples(spec);
    assert.deepEqual(spec, copyBefore);
  });

  it("adds four non-empty samples to every operation of the Feldera spec", () => {
    const spec = addCodeSamples(JSON.parse(fs.readFileSync(FELDERA_SPEC_PATH, "utf8")));
    const operations = Object.entries(spec.paths).flatMap(([urlPath, pathItem]) =>
      Object.entries(pathItem).map(([method, operation]) => ({ name: `${method.toUpperCase()} ${urlPath}`, operation })),
    );

    assert.ok(operations.length > 0, "the Feldera spec has no operations");
    for (const { name, operation } of operations) {
      const samples = operation["x-codeSamples"] ?? [];
      assert.equal(samples.length, 4, `${name} has ${samples.length} samples`);
      for (const sample of samples) {
        assert.ok(sample.source.trim().length > 0, `${name} has an empty ${sample.label} sample`);
      }
    }
  });
});

describe("add-code-samples.mjs command", () => {
  it("writes the spec with samples to the output path", () => {
    const outputDir = fs.mkdtempSync(path.join(os.tmpdir(), "add-code-samples-"));
    try {
      const inputPath = path.join(outputDir, "input.json");
      const outputPath = path.join(outputDir, "nested/output.json");
      fs.writeFileSync(inputPath, JSON.stringify(makeSpec()));

      execFileSync(process.execPath, [SCRIPT, inputPath, outputPath]);

      const written = JSON.parse(fs.readFileSync(outputPath, "utf8"));
      assert.equal(written.paths["/v0/things"].get["x-codeSamples"].length, 4);
    } finally {
      fs.rmSync(outputDir, { recursive: true, force: true });
    }
  });

  it("fails with a usage message when the output path is missing", () => {
    assert.throws(
      () => execFileSync(process.execPath, [SCRIPT, FELDERA_SPEC_PATH], { stdio: "pipe" }),
      (error) => error.status !== 0 && /usage: add-code-samples\.mjs/.test(error.stderr.toString()),
    );
  });
});
