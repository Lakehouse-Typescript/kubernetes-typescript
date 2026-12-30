import assert from "node:assert/strict";
import test from "node:test";
import { apiServerClientSigner, kubeletClientSigner, kubeletServingSigner } from "../../src/cluster/certificate-signing.js";
import { readCertificateAuthorities } from "../../src/config/certificate-signing.js";

test("certificate authorities use shared settings and per-signer overrides", () => {
  assert.deepEqual(readCertificateAuthorities({}), {});
  const authorities = readCertificateAuthorities({
    KUBERNETES_CLUSTER_SIGNING_CERT_FILE: " /shared/cert ",
    KUBERNETES_CLUSTER_SIGNING_KEY_FILE: " /shared/key ",
    KUBERNETES_KUBELET_SERVING_SIGNING_CERT_FILE: "/serving/cert",
    KUBERNETES_KUBELET_SERVING_SIGNING_KEY_FILE: "/serving/key",
    KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS: " 600 ",
  });
  const shared = { certificateFile: "/shared/cert", privateKeyFile: "/shared/key", durationSeconds: 600 };
  assert.deepEqual(authorities[kubeletClientSigner], shared);
  assert.deepEqual(authorities[apiServerClientSigner], shared);
  assert.deepEqual(authorities[kubeletServingSigner], {
    certificateFile: "/serving/cert", privateKeyFile: "/serving/key", durationSeconds: 600,
  });
  assert.equal(readCertificateAuthorities({
    KUBERNETES_KUBELET_CLIENT_SIGNING_CERT_FILE: "/client/cert",
    KUBERNETES_KUBELET_CLIENT_SIGNING_KEY_FILE: "/client/key",
  })[kubeletClientSigner]?.durationSeconds, 31_536_000);
});

test("certificate authority configuration validates duration and paired paths", () => {
  for (const duration of ["599", "600.5", "invalid", "9007199254740992"]) {
    assert.throws(() => readCertificateAuthorities({ KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS: duration }), /DURATION_SECONDS/);
  }
  for (const prefix of ["KUBERNETES_CLUSTER_SIGNING", "KUBERNETES_KUBELET_CLIENT_SIGNING",
    "KUBERNETES_KUBELET_SERVING_SIGNING", "KUBERNETES_API_SERVER_CLIENT_SIGNING"]) {
    assert.throws(() => readCertificateAuthorities({ [prefix + "_CERT_FILE"]: "/cert" }), /must be set together/);
    assert.throws(() => readCertificateAuthorities({ [prefix + "_KEY_FILE"]: "/key" }), /must be set together/);
  }
});
