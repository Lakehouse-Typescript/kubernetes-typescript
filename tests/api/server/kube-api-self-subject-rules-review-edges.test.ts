import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("SelfSubjectRulesReview skips malformed rules and returns object metadata", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as {
    authorizer: {
      rulesFor: (user: { username: string; groups: string[] }, namespace: string) => Promise<unknown[]>;
      rulesIncomplete: (user: { username: string; groups: string[] }) => boolean;
    };
    createSelfSubjectRulesReview: (value: unknown, user: { username: string; groups: string[] }) => Promise<Record<string, unknown>>;
  };
  const originalRulesFor = internal.authorizer.rulesFor;
  internal.authorizer.rulesFor = async () => [null, "malformed", {
    verbs: ["get"], apiGroups: [""], resources: ["pods"], resourceNames: ["example"],
    nonResourceURLs: ["/healthz"],
  }];
  try {
    const review = await internal.createSelfSubjectRulesReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectRulesReview", spec: { namespace: "default" },
    }, { username: "alice", groups: [] });
    assert.deepEqual(review.metadata, {});
    assert.deepEqual(review.status, {
      resourceRules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get"], resourceNames: ["example"] }],
      nonResourceRules: [{ verbs: ["get"], nonResourceURLs: ["/healthz"] }],
      incomplete: internal.authorizer.rulesIncomplete({ username: "alice", groups: [] }),
    });
    const reviewWithMetadata = await internal.createSelfSubjectRulesReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectRulesReview",
      metadata: { name: "rules" }, spec: { namespace: "default" },
    }, { username: "alice", groups: [] });
    assert.deepEqual(reviewWithMetadata.metadata, { name: "rules" });
  } finally {
    internal.authorizer.rulesFor = originalRulesFor;
  }
});
