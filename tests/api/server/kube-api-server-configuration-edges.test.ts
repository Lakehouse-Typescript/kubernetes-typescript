import assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";
import { KubeApiServer, type KubeApiServerOptions } from "../../../src/server/kube-api-server.js";

test("API server rejects incompatible and incomplete configuration", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kube-api-config-"));
  const caFile = join(directory, "ca.crt");
  const signingKeyFile = join(directory, "signing.key");
  const verificationKeyFile = join(directory, "verification.key");
  const authenticationConfigFile = join(directory, "authentication.json");
  const tokenWebhookConfigFile = join(directory, "token-webhook.json");
  const tokenAuthFile = join(directory, "tokens.csv");
  const podSecurityConfigFile = join(directory, "pod-security.yaml");
  const egressSelectorConfigFile = join(directory, "egress-selector.json");
  await writeFile(caFile, rootCertificates[0]!);
  const keys = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  await writeFile(signingKeyFile, keys.privateKey.export({ type: "pkcs8", format: "pem" }));
  await writeFile(verificationKeyFile, keys.publicKey.export({ type: "spki", format: "pem" }));
  await writeFile(authenticationConfigFile, JSON.stringify({ apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
    jwt: [{ issuer: { url: "https://issuer.example.test", audiences: ["api"] },
      claimMappings: { username: { claim: "sub", prefix: "oidc:" }, extra: [] } }] }));
  await writeFile(tokenWebhookConfigFile, JSON.stringify({ apiVersion: "v1", kind: "Config", "current-context": "default",
    contexts: [{ name: "default", context: { cluster: "review" } }],
    clusters: [{ name: "review", cluster: { server: "http://127.0.0.1:1/review" } }] }));
  await writeFile(tokenAuthFile, "test-token,limited-user,,\n");
  await writeFile(egressSelectorConfigFile, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1",
    kind: "EgressSelectorConfiguration", egressSelections: [] }));
  await writeFile(podSecurityConfigFile, "apiVersion: pod-security.admission.config.k8s.io/v1\nkind: PodSecurityConfiguration\ndefaults:\n  enforce: baseline\n");
  const base: KubeApiServerOptions = { host: "127.0.0.1", port: 0 };
  const scenarios: Array<{ name: string; options: Partial<KubeApiServerOptions>; message: RegExp }> = [
    { name: "invalid advertise address", options: { advertiseAddress: "localhost" }, message: /concrete IP address/ },
    { name: "wildcard advertise address", options: { advertiseAddress: "0.0.0.0" }, message: /concrete IP address/ },
    { name: "wildcard CORS origin", options: { corsAllowedOrigins: ["*"] }, message: /explicit HTTP or HTTPS origins/ },
    { name: "malformed CORS origin", options: { corsAllowedOrigins: ["not an origin"] }, message: /explicit HTTP or HTTPS origins/ },
    { name: "invalid advertise port", options: { advertisePort: 0 }, message: /advertise port/ },
    { name: "empty node address preference", options: { nodeStreamPreferredAddressTypes: [] }, message: /preferred address types/ },
    { name: "unsupported node address preference", options: { nodeStreamPreferredAddressTypes: ["InternalIP", "Unknown"] }, message: /preferred address types/ },
    { name: "unsupported stream scheme", options: { nodeStreamScheme: "ftp" } as unknown as Partial<KubeApiServerOptions>, message: /scheme must be http or https/ },
    { name: "invalid stream port", options: { nodeStreamPort: 0 }, message: /streaming port/ },
    { name: "blank stream token", options: { nodeStreamBearerToken: "  " }, message: /bearer token must not be empty/ },
    { name: "HTTP stream with a TLS CA", options: { nodeStreamScheme: "http", nodeStreamTlsCaFile: caFile }, message: /TLS CA requires HTTPS/ },
    { name: "composite groups without generic workloads", options: { compositePodGroup: true }, message: /require GenericWorkload/ },
    { name: "topology scheduling without generic workloads", options: { topologyAwareWorkloadScheduling: true }, message: /require GenericWorkload/ },
    { name: "group preemption without generic workloads", options: { podGroupPreemptionPolicy: true }, message: /require GenericWorkload/ },
    { name: "projection without trust bundles", options: { clusterTrustBundle: false, clusterTrustBundleProjection: true }, message: /requires ClusterTrustBundle/ },
    { name: "two Pod Security configuration sources", options: { podSecurityConfigFile: "unused", podSecurityConfiguration: {} }, message: /either a file or an object/ },
    { name: "service account issuer without a signing key", options: { serviceAccountIssuer: "issuer" }, message: /require a signing key file and issuer/ },
    { name: "service account signing key without an issuer", options: { serviceAccountSigningKeyFile: "unused" }, message: /require a signing key file and issuer/ },
    { name: "token webhook settings without a config", options: { tokenWebhookTimeoutMs: 100 }, message: /require a token webhook kubeconfig file/ },
    { name: "empty authentication config path", options: { authenticationConfigFile: "" }, message: /path must not be empty/ },
    { name: "empty egress config path", options: { egressSelectorConfigFile: "" }, message: /path must not be empty/ },
    { name: "request header names without a CA", options: { requestHeaderAllowedNames: ["proxy"] }, message: /require a request-header client CA file/ },
    { name: "request header usernames without a CA", options: { requestHeaderUsernameHeaders: ["x-user"] }, message: /require a request-header client CA file/ },
    { name: "request header UIDs without a CA", options: { requestHeaderUidHeaders: ["x-uid"] }, message: /require a request-header client CA file/ },
    { name: "request header groups without a CA", options: { requestHeaderGroupHeaders: ["x-group"] }, message: /require a request-header client CA file/ },
    { name: "request header extras without a CA", options: { requestHeaderExtraHeaderPrefixes: ["x-extra-"] }, message: /require a request-header client CA file/ },
    { name: "aggregation proxy certificate without a key", options: { aggregationProxyClientCertFile: "unused" }, message: /requires both a client certificate file and a key file/ },
    { name: "aggregation proxy key without a certificate", options: { aggregationProxyClientKeyFile: "unused" }, message: /requires both a client certificate file and a key file/ },
    { name: "API certificate without a key", options: { tlsCertificateFile: "unused" }, message: /TLS requires both a certificate file and a key file/ },
    { name: "API key without a certificate", options: { tlsKeyFile: "unused" }, message: /TLS requires both a certificate file and a key file/ },
    { name: "client CA without API TLS", options: { clientCaFile: caFile }, message: /requires API server TLS/ },
    { name: "request header CA without API TLS", options: { requestHeaderClientCaFile: caFile }, message: /requires API server TLS/ },
    { name: "wildcard host without authentication", options: { host: "0.0.0.0" }, message: /authentication method is required/ },
    { name: "wildcard host without TLS", options: { host: "0.0.0.0", bearerToken: "token" }, message: /TLS is required/ },
  ];

  try {
    for (const scenario of scenarios) {
      assert.throws(() => new KubeApiServer({ ...base, ...scenario.options }), scenario.message, scenario.name);
    }
    assert.throws(() => new KubeApiServer({ ...base, coordinatedLeaderElection: true, emulationVersion: "1.36" }),
      /CoordinatedLeaderElection requires coordination\.k8s\.io\/v1beta1 LeaseCandidate/);

    const configured = new KubeApiServer({
      ...base,
      podSecurityConfiguration: { exemptions: { usernames: ["trusted"] } },
      serviceClusterIPRanges: ["10.1.0.0/24", "fd00:10::/112"],
      serviceNodePortRange: "30000-30100",
      sizeBasedListCostEstimate: true,
      apiPriorityAndFairnessMaxRequestsInFlight: 100,
      apiPriorityAndFairnessMaxMutatingRequestsInFlight: 50,
      apiPriorityAndFairnessQueueWaitMs: 1000,
      serviceAccountSigningKeyFile: signingKeyFile,
      serviceAccountKeyFiles: [verificationKeyFile],
      serviceAccountIssuer: "https://service-account.example.test",
      apiAudiences: ["api"],
      serviceAccountJwksUri: "https://service-account.example.test/jwks",
      serviceAccountMaxTokenExpirationSeconds: 3600,
      tokenWebhookConfigFile,
      tokenWebhookCacheTtlMs: 0,
      tokenWebhookTimeoutMs: 1000,
      tokenWebhookVersion: "v1",
      authenticationConfigFile,
      egressSelectorConfigFile,
      requestHeaderClientCaFile: caFile,
      requestHeaderAllowedNames: ["front-proxy"],
      requestHeaderUsernameHeaders: ["x-remote-user"],
      requestHeaderUidHeaders: ["x-remote-uid"],
      requestHeaderGroupHeaders: ["x-remote-group"],
      requestHeaderExtraHeaderPrefixes: ["x-remote-extra-"],
      tlsCertificateFile: "unused.crt",
      tlsKeyFile: "unused.key",
    });
    await configured.close();
    const tokenWebhookTimeoutOnly = new KubeApiServer({ ...base, tokenWebhookConfigFile, tokenWebhookTimeoutMs: 1000 });
    await tokenWebhookTimeoutOnly.close();
    const tokenWebhookCacheOnly = new KubeApiServer({ ...base, tokenWebhookConfigFile, tokenWebhookCacheTtlMs: 0 });
    await tokenWebhookCacheOnly.close();
    const authenticationWithoutIssuer = new KubeApiServer({ ...base, authenticationConfigFile });
    await authenticationWithoutIssuer.close();
    const configuredFromFile = new KubeApiServer({ ...base, podSecurityConfigFile });
    await configuredFromFile.close();

    assert.throws(() => new KubeApiServer({ host: "192.0.2.1", port: 0 }), /authentication method is required/);
    for (const options of [
      { bearerToken: "admin-token" },
      { tokenAuthFile },
      { tokenWebhookConfigFile },
      { authenticationConfigFile },
    ]) {
      assert.throws(() => new KubeApiServer({ ...base, host: "192.0.2.1", ...options }), /TLS is required/);
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
