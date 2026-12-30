import assert from "node:assert/strict";
import test from "node:test";
import * as errors from "../../../src/error-catalog.js";
import * as server from "../../../src/server/index.js";
import * as storage from "../../../src/storage/index.js";

test("source entrypoints expose their runtime exports", () => {
  assert.equal(typeof server.KubeApiServer, "function");
  assert.equal(typeof server.startApiServer, "function");
  assert.equal(typeof storage.MemoryObjectStore, "function");
  for (const ErrorType of [
    errors.ApiError,
    errors.TopologyAffinityError,
    errors.ApiPriorityAndFairnessError,
    errors.ExpiredListContinuation,
    errors.CloudProviderError,
    errors.CpuManagerAdmissionError,
    errors.KubernetesApiError,
    errors.LinuxNetlinkError,
    errors.MemoryManagerAdmissionError,
    errors.PodStreamError,
  ]) assert.equal(typeof ErrorType, "function");
});
