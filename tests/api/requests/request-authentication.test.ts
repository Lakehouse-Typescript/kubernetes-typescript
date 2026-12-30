import assert from "node:assert/strict";
import { X509Certificate } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { IncomingMessage } from "node:http";
import { rootCertificates, TLSSocket } from "node:tls";
import test from "node:test";
import { RequestAuthenticator, type TokenAuthenticationResult } from "../../../src/auth/authentication.js";
import { RequestHeaderAuthenticator } from "../../../src/auth/request-header.js";
import { parseCertificateAuthorityBundle } from "../../../src/auth/x509-trust.js";

const tokenResult = (username: string): TokenAuthenticationResult => ({
  user: { username, groups: ["example"] }, audiences: ["api"],
});

test("token authentication parses quoted CSV fields and applies identity and audience rules", async () => {
  const directory = await mkdtemp(join(tmpdir(), "request-authentication-"));
  const path = join(directory, "tokens.csv");
  try {
    await writeFile(path, [
      'token,"alice,blue",uid,team,team,"group""quoted"',
      '"token,quoted",user,,first,first',
      "",
    ].join("\r\n"));
    const authenticator = new RequestAuthenticator({ tokenAuthFile: path, apiAudiences: ["api", "other"] });
    const first = await authenticator.authenticateBearerToken("token");
    assert.deepEqual(first, {
      user: { username: "alice,blue", uid: "uid", groups: ["team", 'group"quoted', "system:authenticated"] },
      audiences: ["api", "other"],
    });
    const second = await authenticator.authenticateBearerToken("token,quoted", ["other"]);
    assert.deepEqual(second, {
      user: { username: "user", groups: ["first", "system:authenticated"] }, audiences: ["other"],
    });
    assert.equal(await authenticator.authenticateBearerToken("token,quoted", ["unmatched"]), undefined);
    assert.equal(await authenticator.authenticateBearerToken(""), undefined);
    assert.throws(() => new RequestAuthenticator({ bootstrapToken: "" }), /must not be empty/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("token authentication rejects invalid CSV rows and duplicate credentials", async () => {
  const directory = await mkdtemp(join(tmpdir(), "request-authentication-invalid-"));
  const path = join(directory, "tokens.csv");
  try {
    for (const [contents, message] of [
      ["token,,uid", /row 1 must contain/],
      ["token,user", /row 1 must contain/],
      ["token,user,uid\ntoken,other,uid", /duplicate token/],
      ['"token,user,uid', /unterminated quoted field/],
    ] as const) {
      await writeFile(path, contents);
      assert.throws(() => new RequestAuthenticator({ tokenAuthFile: path }), message);
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("bearer token authentication follows configured provider order", async () => {
  const calls: string[] = [];
  let initialized = 0, closed = 0;
  const authenticator = new RequestAuthenticator({
    bootstrapToken: "bootstrap", apiAudiences: ["api"],
    serviceAccountTokenAuthenticator: async (token) => {
      calls.push("service:" + token);
      return token === "service" ? tokenResult("system:serviceaccount:ns:sa") : undefined;
    },
    structuredJwtAuthenticator: {
      anonymousConfiguration: undefined,
      async initialize() { initialized++; },
      async authenticate(token) {
        calls.push("jwt:" + token);
        return token === "jwt" ? tokenResult("jwt-user") : undefined;
      },
      close() { closed++; },
    },
    tokenWebhookAuthenticator: async (token) => {
      calls.push("webhook:" + token);
      return token === "webhook" ? tokenResult("webhook-user") : undefined;
    },
  });
  assert.equal((await authenticator.authenticateBearerToken("bootstrap"))?.user.username, "kubernetes-admin");
  assert.equal(await authenticator.authenticateBearerToken("bootstrap", ["other"]), undefined);
  assert.equal((await authenticator.authenticateBearerToken("service"))?.user.username, "system:serviceaccount:ns:sa");
  assert.equal((await authenticator.authenticateBearerToken("jwt"))?.user.username, "jwt-user");
  assert.equal((await authenticator.authenticateBearerToken("webhook"))?.user.username, "webhook-user");
  assert.deepEqual(calls, [
    "service:service", "service:jwt", "jwt:jwt", "service:webhook", "jwt:webhook", "webhook:webhook",
  ]);
  await authenticator.initialize();
  authenticator.close();
  assert.equal(initialized, 1);
  assert.equal(closed, 1);

  const direct = new RequestAuthenticator({ bootstrapToken: "direct-token" });
  assert.equal((await direct.authenticate({ headers: { authorization: "Bearer direct-token" } } as unknown as IncomingMessage)).username,
    "kubernetes-admin");
  await assert.rejects(direct.authenticate({ headers: { authorization: "Bearer invalid" } } as unknown as IncomingMessage),
    /bearer token is not recognized/);
});

test("anonymous authentication obeys configured paths and rejects malformed URLs", async () => {
  const make = (enabled: boolean, conditions: string[]) => new RequestAuthenticator({ structuredJwtAuthenticator: {
    anonymousConfiguration: { enabled, conditions },
    async initialize() {},
    async authenticate() { return undefined; },
    close() {},
  } });
  const authenticatePath = (authenticator: RequestAuthenticator, url: string | undefined) =>
    authenticator.authenticate({ headers: {}, url } as unknown as IncomingMessage);

  assert.equal((await authenticatePath(make(true, []), "/anything")).username, "system:anonymous");
  assert.equal((await authenticatePath(make(true, ["/readyz"]), "/readyz")).username, "system:anonymous");
  await assert.rejects(authenticatePath(make(true, ["/readyz"]), "/healthz"), /disabled for this request/);
  await assert.rejects(authenticatePath(make(false, []), "/healthz"), /disabled for this request/);
  await assert.rejects(authenticatePath(make(true, []), "/%E0%A4%A"), /cannot be authenticated anonymously/);
  assert.equal((await authenticatePath(make(true, []), undefined)).username, "system:anonymous");
});

test("request-header authentication extracts duplicate headers and removes authentication data", async () => {
  const directory = await mkdtemp(join(tmpdir(), "request-header-authentication-"));
  const caFile = join(directory, "client-ca.pem");
  try {
    const ca = rootCertificates[0];
    assert.ok(ca);
    const differentCa = rootCertificates.find((certificate) => certificate !== ca);
    assert.ok(differentCa);
    await writeFile(caFile, ca);
    const differentCaFile = join(directory, "different-client-ca.pem");
    await writeFile(differentCaFile, differentCa);
    const authenticator = new RequestHeaderAuthenticator({
      clientCaFile: caFile,
      allowedNames: ["proxy"],
      usernameHeaders: [" X-Remote-User "],
      uidHeaders: ["x-remote-uid"],
      groupHeaders: ["x-remote-group"],
      extraHeaderPrefixes: ["x-remote-extra-"],
    });
    const request = {
      rawHeaders: [
        "X-Remote-User", "alice", "X-Remote-UID", "uid-1", "X-Remote-Group", "team",
        "X-Remote-Group", "system:authenticated", "X-Remote-Extra-Team%2FName", "one",
        "X-Remote-Extra-Team%2FName", "two", "X-Remote-Extra-%E0%A4%A", "raw",
        "Accept", "application/json",
      ],
      headers: { "x-remote-user": "alice", "x-remote-uid": "uid-1", "x-remote-extra-team%2fname": "one", accept: "application/json" },
      headersDistinct: { "x-remote-group": ["team"], "x-remote-extra-team%2fname": ["one", "two"], accept: ["application/json"] },
      socket: {},
    } as unknown as IncomingMessage;
    const identity = authenticator.identityFromRequest(request);
    assert.deepEqual(identity, {
      username: "alice", uid: "uid-1", groups: ["team", "system:authenticated"],
      extra: { "team/name": ["one", "two"], "%e0%a4%a": ["raw"] },
    });
    assert.equal(authenticator.authenticate(request, identity!), undefined);
    authenticator.clearAuthenticationHeaders(request);
    assert.deepEqual(request.headers, { accept: "application/json" });
    assert.deepEqual(request.headersDistinct, { accept: ["application/json"] });
    assert.deepEqual(request.rawHeaders, ["Accept", "application/json"]);

    const fallback = authenticator.identityFromRequest({
      rawHeaders: [], headers: { "x-remote-user": ["fallback", "ignored"], "x-remote-group": "group" },
    } as unknown as IncomingMessage);
    assert.deepEqual(fallback, { username: "fallback", groups: ["group"], extra: {} });
    const emptyGroup = authenticator.identityFromRequest({
      rawHeaders: [], headers: { "x-remote-user": "fallback", "x-remote-group": undefined },
    } as unknown as IncomingMessage);
    assert.deepEqual(emptyGroup, { username: "fallback", groups: [], extra: {} });
    assert.equal(authenticator.identityFromRequest({ rawHeaders: [], headers: {} } as unknown as IncomingMessage), undefined);

    const tlsSocket = new TLSSocket(new Socket());
    try {
      assert.equal(authenticator.authenticate({ socket: tlsSocket } as unknown as IncomingMessage, identity!), undefined);
    } finally {
      tlsSocket.destroy();
    }

    const tlsWithCertificate = new TLSSocket(new Socket());
    Object.defineProperty(tlsWithCertificate, "authorized", { value: true });
    Object.defineProperty(tlsWithCertificate, "getPeerCertificate", { value: () => ({ raw: undefined }) });
    try {
      assert.equal(authenticator.authenticate({ socket: tlsWithCertificate } as unknown as IncomingMessage, identity!), undefined);
    } finally {
      tlsWithCertificate.destroy();
    }

    const rawCertificate = new X509Certificate(ca).raw;
    const trustedSocket = new TLSSocket(new Socket());
    Object.defineProperty(trustedSocket, "authorized", { value: true });
    Object.defineProperty(trustedSocket, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: { CN: "proxy", O: ["engineering"] }, issuerCertificate: { raw: rawCertificate },
    }) });
    try {
      assert.deepEqual(authenticator.authenticate({ socket: trustedSocket } as unknown as IncomingMessage, identity!), {
        username: "alice", uid: "uid-1", groups: ["team", "system:authenticated"],
        extra: { "team/name": ["one", "two"], "%e0%a4%a": ["raw"] },
      });
      assert.deepEqual(authenticator.authenticate({ socket: trustedSocket } as unknown as IncomingMessage, fallback!), {
        username: "fallback", groups: ["group", "system:authenticated"], extra: {},
      });
      const clientCertificateAuthenticator = new RequestAuthenticator({ clientCaFile: caFile });
      assert.deepEqual(await clientCertificateAuthenticator.authenticate({
        headers: {}, socket: trustedSocket,
      } as unknown as IncomingMessage), { username: "proxy", groups: ["engineering", "system:authenticated"] });
    } finally {
      trustedSocket.destroy();
    }

    const missingClientCommonName = new TLSSocket(new Socket());
    Object.defineProperty(missingClientCommonName, "authorized", { value: true });
    Object.defineProperty(missingClientCommonName, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: {}, issuerCertificate: { raw: rawCertificate },
    }) });
    try {
      const clientCertificateAuthenticator = new RequestAuthenticator({ clientCaFile: caFile });
      await assert.rejects(clientCertificateAuthenticator.authenticate({
        headers: {}, socket: missingClientCommonName,
      } as unknown as IncomingMessage), /must identify a common name/);
    } finally {
      missingClientCommonName.destroy();
    }

    const unlistedProxy = new TLSSocket(new Socket());
    Object.defineProperty(unlistedProxy, "authorized", { value: true });
    Object.defineProperty(unlistedProxy, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: { CN: "unlisted" }, issuerCertificate: { raw: rawCertificate },
    }) });
    try {
      assert.equal(authenticator.authenticate({ socket: unlistedProxy } as unknown as IncomingMessage, identity!), undefined);
    } finally {
      unlistedProxy.destroy();
    }

    const missingCommonName = new TLSSocket(new Socket());
    Object.defineProperty(missingCommonName, "authorized", { value: true });
    Object.defineProperty(missingCommonName, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: {}, issuerCertificate: { raw: rawCertificate },
    }) });
    try {
      assert.equal(authenticator.authenticate({ socket: missingCommonName } as unknown as IncomingMessage, identity!), undefined);
    } finally {
      missingCommonName.destroy();
    }

    const untrustedBundleAuthenticator = new RequestHeaderAuthenticator({ clientCaFile: caFile, allowedNames: ["proxy"] });
    untrustedBundleAuthenticator.caBundle = {
      pem: Buffer.from(differentCa),
      certificates: [new X509Certificate(differentCa)],
      fingerprint: "other-root",
    };
    const rejectedTrustedPeer = new TLSSocket(new Socket());
    Object.defineProperty(rejectedTrustedPeer, "authorized", { value: true });
    Object.defineProperty(rejectedTrustedPeer, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: { CN: ["proxy"] }, issuerCertificate: { raw: rawCertificate },
    }) });
    try {
      assert.equal(untrustedBundleAuthenticator.authenticate({ socket: rejectedTrustedPeer } as unknown as IncomingMessage, identity!), undefined);
    } finally {
      rejectedTrustedPeer.destroy();
    }

    const requestAuthenticator = new RequestAuthenticator({ clientCaFile: caFile });
    assert.throws(() => requestAuthenticator.validateCertificateAuthorities(undefined, undefined), /preserve configured/);
    const requestHeaderOnly = new RequestAuthenticator({ requestHeader: { clientCaFile: caFile } });
    assert.throws(() => requestHeaderOnly.validateCertificateAuthorities(undefined, undefined), /preserve configured/);
    const proxyRequestAuthenticator = new RequestAuthenticator({ requestHeader: { clientCaFile: caFile } });
    const proxySocket = new TLSSocket(new Socket());
    Object.defineProperty(proxySocket, "authorized", { value: true });
    Object.defineProperty(proxySocket, "getPeerCertificate", { value: () => ({
      raw: rawCertificate, subject: { CN: "proxy" }, issuerCertificate: { raw: rawCertificate },
    }) });
    const proxyRequest = {
      rawHeaders: ["X-Remote-User", "proxy-user"],
      headers: { "x-remote-user": "proxy-user" },
      headersDistinct: { "x-remote-user": ["proxy-user"] },
      url: "/readyz",
      socket: proxySocket,
    } as unknown as IncomingMessage;
    try {
      assert.equal((await proxyRequestAuthenticator.authenticate(proxyRequest)).username, "proxy-user");
      assert.deepEqual(proxyRequest.headers, {});
    } finally {
      proxySocket.destroy();
    }
    assert.throws(() => new RequestAuthenticator({
      clientCaFile: caFile, requestHeader: { clientCaFile: caFile },
    }), /CA bundles overlap/);
    const reloadAuthenticator = new RequestAuthenticator({
      clientCaFile: caFile, requestHeader: { clientCaFile: differentCaFile },
    });
    const duplicateBundle = parseCertificateAuthorityBundle(Buffer.from(ca), "client CA");
    assert.throws(() => reloadAuthenticator.validateCertificateAuthorities(duplicateBundle, duplicateBundle), /CA bundles overlap/);
    const differentBundle = parseCertificateAuthorityBundle(Buffer.from(differentCa), "request-header client CA");
    reloadAuthenticator.setCertificateAuthorities(duplicateBundle, differentBundle);
    assert.doesNotThrow(() => reloadAuthenticator.validateCertificateAuthorities(duplicateBundle, differentBundle));
    assert.doesNotThrow(() => new RequestAuthenticator({
      clientCaFile: caFile, requestHeader: { clientCaFile: caFile, allowedNames: ["proxy"] },
    }));

    assert.throws(() => new RequestHeaderAuthenticator({ clientCaFile: "" }), /path must not be empty/);
    assert.throws(() => new RequestHeaderAuthenticator({ clientCaFile: caFile, allowedNames: [" "] }), /allowed names/);
    assert.throws(() => new RequestHeaderAuthenticator({ clientCaFile: caFile, usernameHeaders: [""] }), /username headers/);
    assert.throws(() => new RequestHeaderAuthenticator({ clientCaFile: caFile, uidHeaders: ["x-other"] }), /must include x-remote-uid/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("untrusted client certificates are rejected before anonymous fallback", async () => {
  const authenticator = new RequestAuthenticator();
  const socket = new TLSSocket(new Socket());
  Object.defineProperty(socket, "getPeerCertificate", { value: () => ({ raw: Buffer.from("certificate"), subject: { CN: "client" } }) });
  try {
    await assert.rejects(authenticator.authenticate({ headers: {}, socket } as unknown as IncomingMessage), /client certificate is not trusted/);
  } finally {
    socket.destroy();
  }

  const trusted = new TLSSocket(new Socket());
  Object.defineProperty(trusted, "authorized", { value: true });
  Object.defineProperty(trusted, "getPeerCertificate", {
    value: () => ({ raw: Buffer.from("certificate"), subject: { CN: "client" } }),
  });
  try {
    assert.equal((await authenticator.authenticate({ headers: {}, socket: trusted } as unknown as IncomingMessage)).username, "system:anonymous");
  } finally {
    trusted.destroy();
  }

});
