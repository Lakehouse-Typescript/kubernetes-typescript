import {
  apiServerClientSigner, type CertificateAuthorityConfig, kubeletClientSigner, kubeletServingSigner,
} from "../cluster/certificate-signing.js";

export function readCertificateAuthorities(environment: NodeJS.ProcessEnv): Record<string, CertificateAuthorityConfig> {
  const durationValue = environment.KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS?.trim();
  const durationSeconds = durationValue ? Number(durationValue) : 31_536_000;
  if (!Number.isSafeInteger(durationSeconds) || durationSeconds < 600) {
    throw new Error("KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS must be an integer of at least 600");
  }
  const pair = (prefix: string): CertificateAuthorityConfig | undefined => {
    const certificateFile = environment[prefix + "_CERT_FILE"]?.trim();
    const privateKeyFile = environment[prefix + "_KEY_FILE"]?.trim();
    if (!!certificateFile !== !!privateKeyFile) throw new Error(prefix + "_CERT_FILE and " + prefix + "_KEY_FILE must be set together");
    return certificateFile && privateKeyFile ? { certificateFile, privateKeyFile, durationSeconds } : undefined;
  };
  const shared = pair("KUBERNETES_CLUSTER_SIGNING");
  const signers: Record<string, CertificateAuthorityConfig> = {};
  for (const [signer, prefix] of [
    [kubeletClientSigner, "KUBERNETES_KUBELET_CLIENT_SIGNING"],
    [kubeletServingSigner, "KUBERNETES_KUBELET_SERVING_SIGNING"],
    [apiServerClientSigner, "KUBERNETES_API_SERVER_CLIENT_SIGNING"],
  ] as const) {
    const config = pair(prefix) ?? shared;
    if (config !== undefined) signers[signer] = config;
  }
  return signers;
}
