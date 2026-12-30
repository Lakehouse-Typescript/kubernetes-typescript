import assert from "node:assert/strict";
import test from "node:test";
import { parseAdmissionCondition } from "../../src/server/admission-cel.js";
import { isKubernetesRequestURL, KubernetesURL, kubernetesRequestURLError } from "../../src/server/kubernetes-url-cel.js";

test("Kubernetes URL parser rejects malformed authorities and reports useful diagnostics", async () => {
  const invalid = [
    "", "\n", ":relative", "http://host[bad]/", "http://[::1", "http://[::1]x", "http://[192.0.2.1]",
    "http://[fe80::1%25eth%0A]/", "http://foo%2fbar/", "http://foo%zz/", "http://u%zz@host",
    "http://a b@host", "http://bad host/path", "http://host:bad/", "http://host:80:90/",
    "http://host/path%zz", "http://host/path#bad%", "/path%zz", "https://host:443/path%zz", "ftp://host:21/path%zz",
  ];
  for (const value of invalid) {
    assert.equal(isKubernetesRequestURL(value), false, value);
    assert.match(kubernetesRequestURLError(value) ?? "", /^parse /, value);
  }
  assert.equal(kubernetesRequestURLError("http://example.test/path"), undefined);
  assert.equal(isKubernetesRequestURL("http://[fe80::1%25eth%20name]/path"), true);
  assert.equal(isKubernetesRequestURL("http://[fe80::1%25eth0]/path"), true);
  assert.throws(() => parseAdmissionCondition('url(":invalid")')({}), /invalid URL/);
});

test("Kubernetes URL accessors normalize ports and skip invalid query entries", () => {
  const ipv6 = new KubernetesURL("https", "[2001:db8::1]:8443", "/pods", "a=one+two&a&broken;item=x&bad%ZZ=y", "canonical");
  assert.equal(ipv6.hostname(), "2001:db8::1");
  assert.equal(ipv6.port(), "8443");
  assert.deepEqual(ipv6.queryValues(), new Map([
    ["a", ["one two", ""]],
  ]));
  const host = new KubernetesURL("https", "example.test", "/", "", "canonical");
  assert.equal(host.hostname(), "example.test");
  assert.equal(host.port(), "");
});
