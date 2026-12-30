import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { secretTypeCauses } from "../../src/api/secret-validation.js";

function secret(type: string, data?: unknown, annotations?: Record<string, string>): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Secret", metadata: annotations === undefined ? {} : { annotations }, type, data,
  } as KubernetesObject;
}

function fields(object: KubernetesObject): string[] {
  return secretTypeCauses(object).map((cause) => cause.field ?? "");
}

function encoded(value: string): string {
  return Buffer.from(value).toString("base64");
}

test("service-account token Secrets require their identifying annotation", () => {
  assert.deepEqual(fields(secret("kubernetes.io/service-account-token")), [
    "metadata.annotations[kubernetes.io/service-account.name]",
  ]);
  assert.deepEqual(fields(secret("kubernetes.io/service-account-token", {}, {
    "kubernetes.io/service-account.name": "default",
  })), []);
  assert.deepEqual(fields(secret("kubernetes.io/service-account-token", {}, {
    "kubernetes.io/service-account.name": "",
  })), ["metadata.annotations[kubernetes.io/service-account.name]"]);
});

test("Docker configuration Secrets require their data key and parse JSON maps", () => {
  assert.deepEqual(fields(secret("kubernetes.io/dockercfg")), ["data[.dockercfg]"]);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {})), ["data[.dockerconfigjson]"]);
  assert.deepEqual(fields(secret("kubernetes.io/dockercfg", { ".dockercfg": encoded("invalid") })), [
    "data[.dockercfg]",
  ]);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", { ".dockerconfigjson": encoded("[]") })), [
    "data[.dockerconfigjson]",
  ]);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {
    ".dockerconfigjson": encoded('{"auths":{"registry.test":{"auth":"token"}},"extensions":[1,2.5]}'),
  })), []);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {
    ".dockerconfigjson": encoded("null"),
  })), []);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {
    ".dockerconfigjson": encoded("1e999"),
  })), ["data[.dockerconfigjson]"]);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {
    ".dockerconfigjson": encoded('{"auths":[1e999]}'),
  })), ["data[.dockerconfigjson]"]);
  assert.deepEqual(fields(secret("kubernetes.io/dockerconfigjson", {
    ".dockerconfigjson": 42,
  })), []);
});

test("basic-auth Secrets require at least one credential key", () => {
  assert.deepEqual(fields(secret("kubernetes.io/basic-auth")), ["data[username]", "data[password]"]);
  assert.deepEqual(fields(secret("kubernetes.io/basic-auth", { username: "" })), []);
  assert.deepEqual(fields(secret("kubernetes.io/basic-auth", { username: "user", password: "" })), []);
  assert.deepEqual(fields(secret("kubernetes.io/basic-auth", null)), ["data[username]", "data[password]"]);
});

test("SSH and TLS Secrets require their specified key material", () => {
  assert.deepEqual(fields(secret("kubernetes.io/ssh-auth")), ["data[ssh-privatekey]"]);
  assert.deepEqual(fields(secret("kubernetes.io/ssh-auth", { "ssh-privatekey": "" })), ["data[ssh-privatekey]"]);
  assert.deepEqual(fields(secret("kubernetes.io/ssh-auth", { "ssh-privatekey": "private key" })), []);

  assert.deepEqual(fields(secret("kubernetes.io/tls")), ["data[tls.crt]", "data[tls.key]"]);
  assert.deepEqual(fields(secret("kubernetes.io/tls", { "tls.crt": "certificate" })), ["data[tls.key]"]);
  assert.deepEqual(fields(secret("kubernetes.io/tls", { "tls.crt": "", "tls.key": "" })), []);
});

test("custom and opaque Secret types have no built-in type-specific requirements", () => {
  assert.deepEqual(fields(secret("Opaque")), []);
  assert.deepEqual(fields(secret("example.com/custom", { field: "value" })), []);
});
