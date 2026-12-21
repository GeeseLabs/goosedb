import assert from "node:assert/strict";
import { createRequire, registerHooks } from "node:module";
import { mock, test } from "node:test";
import { api } from "../../api.ts";

// Resolve the hook's extensionless imports as the console bundler does.
const loader = registerHooks({
  resolve(name, context, next) {
    return next(name.startsWith(".") && context.parentURL.endsWith("useSqlNotebook.ts") ? name + ".ts" : name, context);
  },
});

// Run the hook without a DOM, retaining state and refs across explicit renders.
const React = createRequire(import.meta.url)("react");
let slots, index;
mock.method(React, "useState", initial => {
  const key = index++;
  if (!(key in slots)) slots[key] = typeof initial === "function" ? initial() : initial;
  return [slots[key], next => {
    slots[key] = typeof next === "function" ? next(slots[key]) : next;
  }];
});
mock.method(React, "useRef", current => slots[index++] ??= { current });
mock.method(React, "useMemo", calculate => calculate());
mock.method(React, "useCallback", callback => callback);
mock.method(React, "useEffect", () => {});
const { useSqlNotebook } = await import("./useSqlNotebook.ts");
loader.deregister();

function render(sql = "SELECT 1") {
  index = 0;
  return useSqlNotebook({
    activeTabId: "tab", activeTabTitle: "Test", sql, workspace: "", stageMode: "auto",
    onJobFinished() {}, onToast() {},
  });
}

test.beforeEach(() => {
  slots = [];
  render().openNotebookMode();
});

const cell = "tab:cell-0";

test("a failed rerun cannot supply the previous job to downstream cells", async () => {
  for (const failure of ["submitJob", "pollJob"]) {
    api.submitJob = async () => ({ job_id: "old", state: "SUCCEEDED" });
    await render().runNotebookCell(cell);
    assert.equal(render().cellStates[cell].job.job_id, "old");
    api.submitJob = async () => ({ job_id: "new", state: "RUNNING" });
    api[failure] = async () => { throw new Error("offline"); };
    await render("SELECT 2").runNotebookCell(cell);
    const state = render("SELECT 2").cellStates[cell];
    assert.equal(state.runError, "offline");
    assert.equal(state.job, null);
  }
});

test("cancel stops the poll and cancels the submitted job", async () => {
  const polling = Promise.withResolvers();
  api.submitJob = async () => ({ job_id: "active", state: "RUNNING" });
  api.pollJob = (id, wait, signal) => new Promise((_, reject) => {
    polling.resolve(signal);
    signal.addEventListener("abort", () => reject(signal.reason));
  });
  const cancelled = [];
  api.cancelJob = async id => cancelled.push(id);
  const run = render().runNotebookCell(cell);
  const signal = await polling.promise;
  const active = render();
  assert.equal(active.cellStates[cell].job?.job_id, "active");
  active.handleCancelNotebookCell(cell);
  await run;
  assert.ok(signal.aborted);
  assert.deepEqual(cancelled, ["active"]);
  assert.equal(render().cellStates[cell].running, false);
  assert.equal(render().cellStates[cell].job, null);
});
