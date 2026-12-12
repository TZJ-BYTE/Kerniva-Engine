import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import test from "node:test";
import {renderExperiments} from "./workbench-ui/experiments.js";

const archive = JSON.parse(readFileSync(new URL("./workbench-ui/replication-experiments.json", import.meta.url)));

class Element {
  children = [];
  dataset = {};
  attributes = {};
  listeners = {};
  classList = new Set();
  append(...items) { this.children.push(...items); }
  insertRow() { return this.insertCell(); }
  insertCell() {
    const element = new Element();
    this.append(element);
    return element;
  }
  setAttribute(key, value) { this.attributes[key] = value; }
  addEventListener(event, callback) { this.listeners[event] = callback; }
}

function render(options) {
  const elements = new Map();
  const view = {
    querySelector(selector) {
      if (!elements.has(selector)) elements.set(selector, new Element());
      return elements.get(selector);
    }
  };
  const template = {content: {cloneNode: () => view}};
  globalThis.document = {getElementById: () => template, createElement: () => new Element()};
  globalThis.location = {hash: "#/old"};
  globalThis.history = {replaceState: (_state, _unused, url) => { location.hash = url; }};
  const url = (group, page) => "#/experiments?" + new URLSearchParams({series: group, page});
  const container = {replaceChildren: (child) => assert.equal(child, view)};
  renderExperiments({container, archive, url, ...options});
  return {get: (selector) => elements.get(selector), initialHash: location.hash};
}

test("all pages present the original window order and expandable provenance", () => {
  const expected = ["shared", "capacity"].flatMap((series) => archive.records.filter((record) => record.series === series));
  const runs = [];
  for (let page = 1; page <= 4; page++) {
    const {get, initialHash} = render({page, series: "all"});
    assert.equal(initialHash, "#/old");
    assert.equal(get("#experiment-position").textContent, page + " / 4");
    const rows = get("tbody").children;
    for (let i = 0; i < rows.length; i += 2) {
      const [row, detail] = rows.slice(i, i + 2);
      const record = expected[runs.length];
      runs.push(row.dataset.run);
      assert.equal(row.dataset.series, record.series);
      const button = row.children[0].children[0];
      assert.equal(button.attributes["aria-controls"], detail.id);
      assert.equal(detail.hidden, true);
      button.listeners.click();
      assert.equal(detail.hidden, false);
      assert.equal(button.attributes["aria-expanded"], "true");
      const facts = detail.children[0].children[0].children.map((el) => el.textContent);
      assert.ok(facts.includes(record.source_path));
      assert.ok(facts.includes(record.source_sha256));
    }
  }
  assert.deepEqual(runs, expected.map((record) => record.run));
});

test("legacy route clamps page and filters using its own links", () => {
  const {get, initialHash} = render({page: 90, series: "capacity", canonicalize: true});
  assert.equal(initialHash, "#/experiments?series=capacity&page=2");
  assert.equal(get("#experiment-prev").href, "#/experiments?series=capacity&page=1");
  assert.equal(get("#experiment-next").attributes["aria-disabled"], "true");
  assert.deepEqual(
    get("tbody").children.filter((el) => el.dataset.run).map((el) => el.dataset.run),
    ["db8-r2", "db16-r1", "db16-r2"]
  );
  const select = get("#experiment-series");
  select.value = "shared";
  select.listeners.change();
  assert.equal(location.hash, "#/experiments?series=shared&page=1");
});
