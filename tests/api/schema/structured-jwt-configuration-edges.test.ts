import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { StructuredJwtAuthenticator } from "../../../src/auth/structured-jwt.js";

type Value = Record<string, unknown>;

function jwt(overrides: Value = {}, issuerOverrides: Value = {}, mappingOverrides: Value = {}) {
  return {
    issuer: { url: "https://issuer.example", audiences: ["api"], ...issuerOverrides },
    claimMappings: { username: { claim: "sub", prefix: "oidc:" }, extra: [], ...mappingOverrides },
    ...overrides,
  };
}

function configuration(entries: unknown[] = [jwt()], overrides: Value = {}) {
  return { apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration", jwt: entries, ...overrides };
}

test("structured JWT parsing rejects invalid issuer, mapping and claim rule combinations", async () => {
  const directory = await mkdtemp(join(tmpdir(), "structured-jwt-edges-"));
  const configPath = join(directory, "authentication.json");
  const invalidCases: Array<[unknown, RegExp]> = [
    [{ ...configuration(), extra: true }, /contains unknown field extra/],
    [{ ...configuration(), apiVersion: "v1" }, /must use apiserver/],
    [{ ...configuration(), kind: "Other" }, /must use apiserver/],
    [configuration([jwt({ extraField: true })]), /contains unknown field extraField/],
    [configuration([null]), /issuer must be an object/],
    [configuration([jwt({}, { unknownField: true })]), /issuer contains unknown field/],
    [configuration([jwt({}, { url: "not a URL" })]), /absolute HTTPS URL/],
    [configuration([jwt({}, { url: "http://issuer.example" })]), /absolute HTTPS URL without credentials/],
    [configuration([jwt({}, { url: "https://user:secret@issuer.example" })]), /without credentials/],
    [configuration([jwt({}, { url: "https://issuer.example?query=1" })]), /without credentials/],
    [configuration([jwt({}, { url: "https://issuer.example#fragment" })]), /without credentials/],
    [configuration([jwt({}, { discoveryURL: "invalid" })]), /discoveryURL must be an absolute HTTPS URL/],
    [configuration([jwt({}, { discoveryURL: "https://issuer.example" })]), /must differ from issuer.url/],
    [configuration([jwt({}, { certificateAuthority: 7 })]), /certificateAuthority must be a string/],
    [configuration([jwt({}, { audiences: "api" })]), /must be an array of non-empty strings/],
    [configuration([jwt({}, { audiences: [] })]), /must contain at least one entry/],
    [configuration([jwt({}, { audiences: ["api", ""] })]), /array of non-empty strings/],
    [configuration([jwt({}, { audiences: ["api", "api"] })]), /must not contain duplicates/],
    [configuration([jwt({}, { audiences: ["api", "other"] })]), /must be MatchAny when multiple audiences/],
    [configuration([jwt({}, { audienceMatchPolicy: "MatchAll" })]), /audienceMatchPolicy must be MatchAny/],
    [configuration([jwt({}, { egressSelectorType: "etcd" })]), /egressSelectorType must be controlplane or cluster/],
    [configuration([jwt({}, { egressSelectorType: "controlplane" })]), /selects unconfigured egress controlplane/],
    [configuration([jwt({ claimMappings: { username: { claim: "sub", prefix: "oidc:" }, unknown: true } })]), /claimMappings contains unknown field/],
    [configuration([jwt({ claimMappings: { groups: { claim: "groups" } } })]), /claimMappings.username must be an object/],
    [configuration([jwt({}, {}, { username: 7 })]), /claimMappings.username must be an object/],
    [configuration([jwt({}, {}, { username: { claim: "sub", expression: "claims.sub", prefix: "oidc:" } })]), /cannot set both claim and expression/],
    [configuration([jwt({}, {}, { username: { expression: "claims.sub", prefix: "oidc:" } })]), /prefix cannot be set with expression/],
    [configuration([jwt({}, {}, { username: { claim: "sub" } })]), /prefix is required when claim is set/],
    [configuration([jwt({}, {}, { username: {} })]), /requires claim or expression/],
    [configuration([jwt({}, {}, { username: { expression: 7 } })]), /expression must be a string/],
    [configuration([jwt({}, {}, { groups: "groups" })]), /claimMappings.groups must be an object/],
    [configuration([jwt({}, {}, { uid: 7 })]), /claimMappings.uid must be an object/],
    [configuration([jwt({}, {}, { uid: { claim: "uid", expression: "claims.uid" } })]), /cannot set both claim and expression/],
    [configuration([jwt({ claimValidationRules: "invalid" })]), /claimValidationRules must be an array/],
    [configuration([jwt({ claimValidationRules: [null] })]), /\[0\] must be an object/],
    [configuration([jwt({ claimValidationRules: [{}] })]), /must set exactly one of claim or expression/],
    [configuration([jwt({ claimValidationRules: [{ claim: "tenant" }] })]), /requiredValue is required with claim/],
    [configuration([jwt({ claimValidationRules: [{ claim: "tenant", requiredValue: "team", message: "no" }] })]), /message is only valid with expression/],
    [configuration([jwt({ claimValidationRules: [
      { claim: "tenant", requiredValue: "team" }, { claim: "tenant", requiredValue: "other" },
    ] })]), /duplicate claim tenant/],
    [configuration([jwt({ claimValidationRules: [{ expression: "true", requiredValue: "team" }] })]), /cannot be set with expression/],
    [configuration([jwt({ claimValidationRules: [{ expression: "true" }, { expression: "true" }] })]), /duplicate expression/],
    [configuration([jwt({ userValidationRules: "invalid" })]), /userValidationRules must be an array/],
    [configuration([jwt({ userValidationRules: [null] })]), /\[0\] must be an object/],
    [configuration([jwt({ userValidationRules: [{ message: "missing" }] })]), /expression must be a non-empty string/],
    [configuration([jwt({ userValidationRules: [{ expression: "true", message: 1 }] })]), /message must be a string/],
    [configuration([jwt({ userValidationRules: [{ expression: "true" }, { expression: "true" }] })]), /duplicate expression/],
    [configuration([jwt({ extraMappings: [] })]), /contains unknown field/],
    [configuration([jwt({}, {}, { extra: "invalid" })]), /claimMappings.extra must be an array/],
    [configuration([jwt({}, {}, { extra: [null] })]), /\[0\] must be an object/],
    [configuration([jwt({}, {}, { extra: [{ key: "example.com/key" }] })]), /valueExpression must be a non-empty string/],
    [configuration([jwt({}, {}, { extra: [{ key: "key", valueExpression: "'value'" }] })]), /must be a domain-prefixed path/],
    [configuration([jwt({}, {}, { extra: [{ key: "example.com/Key", valueExpression: "'value'" }] })]), /must be lowercase/],
    [configuration([jwt({}, {}, { extra: [{ key: "kubernetes.io/key", valueExpression: "'value'" }] })]), /domain reserved for Kubernetes/],
    [configuration([jwt({}, {}, { extra: [
      { key: "example.com/key", valueExpression: "'first'" }, { key: "example.com/key", valueExpression: "'second'" },
    ] })]), /duplicate key example.com\/key/],
    [configuration([jwt({}, {}, { extra: [{ key: "example.com/key", valueExpression: "(" }] })]), /not a valid CEL expression/],
    [configuration([jwt({}, {}, { username: { expression: "claims.email" } })]), /must validate claims.email_verified/],
    [configuration([jwt({}, {}, { username: { expression: "claims[\"email\"]" } })]), /must validate claims.email_verified/],
  ];

  try {
    for (const [value, error] of invalidCases) {
      await writeFile(configPath, JSON.stringify(value));
      assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), error);
    }

    await writeFile(configPath, JSON.stringify({
      apiVersion: "apiserver.config.k8s.io/v1",
      kind: "AuthenticationConfiguration",
      anonymous: { enabled: true },
    }));
    const defaults = new StructuredJwtAuthenticator({ configFile: configPath });
    assert.deepEqual(defaults.anonymousConfiguration, { enabled: true, conditions: [] });
    defaults.close();

    await writeFile(configPath, JSON.stringify({ ...configuration(), jwt: null }));
    const emptyIssuers = new StructuredJwtAuthenticator({ configFile: configPath });
    assert.equal(emptyIssuers.anonymousConfiguration, undefined);
    emptyIssuers.close();

    await writeFile(configPath, JSON.stringify({ ...configuration(), jwt: "invalid" }));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /jwt must be an array/);
    await writeFile(configPath, JSON.stringify({ ...configuration(), jwt: Array.from({ length: 65 }, () => jwt()) }));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /at most 64 JWT issuers/);
    await writeFile(configPath, JSON.stringify({ ...configuration(), anonymous: null }));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /anonymous must be an object/);

    await writeFile(configPath, JSON.stringify(configuration([jwt({
      claimMappings: { username: { expression: "x".repeat(8_193) } },
    })])));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /exceeds the CEL expression size limit/);
    await writeFile(configPath, JSON.stringify(configuration([jwt({
      userValidationRules: [{ expression: "'text' + true" }],
    })])));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /not a valid CEL expression/);

    await writeFile(configPath, JSON.stringify(configuration([jwt({
      userValidationRules: Array.from({ length: 1_025 }, (_, index) => ({ expression: `claims.sub == "value-${index}"` })),
    })])));
    const manyExpressions = new StructuredJwtAuthenticator({ configFile: configPath });
    manyExpressions.close();

    await writeFile(configPath, "");
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /between 1 byte and 4 MiB/);
    await writeFile(configPath, "jwt: [");
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /could not parse authentication configuration file/);

    await writeFile(configPath, JSON.stringify(configuration([
      jwt({}, { discoveryURL: "https://discovery.example/one" }),
      jwt({}, { url: "https://other-issuer.example", discoveryURL: "https://discovery.example/one" }),
    ])));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /duplicate discovery URL/);

    await writeFile(configPath, JSON.stringify(configuration([jwt(), jwt()])));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), /duplicate issuer URL/);

    await writeFile(configPath, JSON.stringify(configuration([jwt({}, { audienceMatchPolicy: "MatchAny", audiences: ["api", "other"] })])));
    assert.doesNotThrow(() => new StructuredJwtAuthenticator({ configFile: configPath }));
    await writeFile(configPath, JSON.stringify(configuration([jwt({ claimValidationRules: [{ expression: "claims.email_verified == true" }] }, {}, {
      username: { claim: "email", prefix: "oidc:" },
    })])));
    assert.doesNotThrow(() => new StructuredJwtAuthenticator({ configFile: configPath }));
    await writeFile(configPath, JSON.stringify(configuration([jwt({
      claimValidationRules: [{ expression: "claims[\"email_verified\"] == true" }],
    }, {}, { username: { expression: "claims[\"email\"]" } })])));
    assert.doesNotThrow(() => new StructuredJwtAuthenticator({ configFile: configPath }));
    const noAnonymous = new StructuredJwtAuthenticator({ configFile: configPath });
    assert.equal(noAnonymous.anonymousConfiguration, undefined);
    noAnonymous.close();
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath, egressSelectorConfigFile: "" }), /must not be empty/);

    const anonymousCases: Array<[Value, RegExp]> = [
      [{ enabled: "yes" }, /anonymous.enabled must be a boolean/],
      [{ enabled: true, conditions: "invalid" }, /anonymous.conditions must be an array/],
      [{ enabled: true, conditions: [null] }, /conditions\[0\] must be an object/],
      [{ enabled: true, conditions: [{ path: "healthz" }] }, /paths must start with/],
      [{ enabled: true, conditions: [{ path: "/healthz" }, { path: "/healthz" }] }, /conditions must be unique/],
      [{ conditions: [{ path: "/healthz" }] }, /conditions require enabled: true/],
      [{ enabled: true, unknown: true }, /anonymous contains unknown field/],
    ];
    for (const [anonymous, error] of anonymousCases) {
      await writeFile(configPath, JSON.stringify(configuration([jwt()], { anonymous })));
      assert.throws(() => new StructuredJwtAuthenticator({ configFile: configPath }), error);
    }
    await writeFile(configPath, JSON.stringify(configuration([jwt()], { anonymous: { enabled: true, conditions: [{ path: "/healthz" }] } })));
    assert.deepEqual(new StructuredJwtAuthenticator({ configFile: configPath }).anonymousConfiguration,
      { enabled: true, conditions: ["/healthz"] });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("structured JWT mapping handles nested claims and invalid optional claim values", async () => {
  const directory = await mkdtemp(join(tmpdir(), "structured-jwt-mapping-edges-"));
  const configPath = join(directory, "authentication.json");
  const config = configuration([jwt({
    claimValidationRules: [{ expression: "claims.identity.name != null" }],
    claimMappings: {
      username: { expression: "'corp:' + claims.identity.name" },
      groups: { expression: "claims.groups" },
      uid: { expression: "claims.uid" },
      extra: [{ key: "example.com/department", valueExpression: "claims.department" }],
    },
    userValidationRules: [{ expression: "user.username == 'corp:alice'" }],
  })]);
  await writeFile(configPath, JSON.stringify(config));
  const authenticator = new StructuredJwtAuthenticator({ configFile: configPath });
  type ProviderInternals = {
    issuerUrl: string;
    jwksExpiresAt: number;
    mapUser(claims: Value): unknown;
    distributedAuthenticator(issuer: string): Promise<unknown>;
    refreshJwks(force?: boolean): Promise<void>;
  };
  const provider = (authenticator as unknown as { providers: ProviderInternals[] }).providers[0]!;
  try {
    assert.deepEqual(provider.mapUser({
      identity: { name: "alice" },
      groups: ["developers", "operators"],
      uid: "user-1",
      department: ["engineering"],
    }), {
      username: "corp:alice",
      uid: "user-1",
      groups: ["developers", "operators", "system:authenticated"],
      extra: { "example.com/department": ["engineering"] },
    });
    assert.equal(provider.mapUser({ identity: { name: "alice" }, groups: ["developers"], department: "engineering" }), undefined);
    assert.equal(provider.mapUser({ identity: { name: "alice" }, groups: "developers", uid: 7, department: "engineering" }), undefined);
    assert.equal(provider.mapUser({ identity: { name: "alice" }, groups: "developers", uid: "user-1", department: 7 }), undefined);
    assert.equal(provider.mapUser({ identity: null, groups: "developers", uid: "user-1", department: "engineering" }), undefined);
    assert.equal(provider.mapUser({ identity: { name: "other" }, groups: "developers", uid: "user-1", department: "engineering" }), undefined);
    assert.equal(await provider.distributedAuthenticator(provider.issuerUrl), provider);
    await assert.rejects(Promise.all([provider.refreshJwks(), provider.refreshJwks()]), /unavailable before discovery/);
    provider.jwksExpiresAt = Date.now() + 60_000;
    await provider.refreshJwks();
  } finally {
    authenticator.close();
    await rm(directory, { recursive: true, force: true });
  }
});
