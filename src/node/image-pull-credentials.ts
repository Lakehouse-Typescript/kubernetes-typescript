import { createHash } from "node:crypto";
import type { AuthConfig } from "../runtime/generated/runtime/v1/AuthConfig.js";

export interface CredentialIdentity {
  namespace: string;
  name: string;
  uid: string;
}

export type ImageCredentialSource =
  | { kind: "Node" }
  | { kind: "Unknown" }
  | ({ kind: "Secret"; hash: string } & CredentialIdentity)
  | ({ kind: "ServiceAccount" } & CredentialIdentity);

export interface TrackedImageCredential {
  auth: AuthConfig;
  source: ImageCredentialSource;
}

export function credentialHash(auth: AuthConfig): string {
  const fields = [
    auth.username ?? "", auth.password ?? "", auth.auth ?? "",
    auth.server_address ?? "", auth.identity_token ?? "", auth.registry_token ?? "",
  ];
  return createHash("sha256").update(JSON.stringify(fields)).digest("hex");
}
