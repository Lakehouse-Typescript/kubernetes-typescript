import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  KubernetesApiError, isKubernetesApiError,
} from '../src/error-catalog.js';

test('isKubernetesApiError matches the public class and statusCode', () => {
  const error: unknown = new KubernetesApiError(404, 'NotFound', 'Missing pod');
  assert.ok(isKubernetesApiError(error));
  assert.ok(isKubernetesApiError(error, 404));
  assert.ok(isKubernetesApiError(error, -1, 404));
  assert.equal(isKubernetesApiError(error, -1), false);
  assert.equal(isKubernetesApiError({ statusCode: 404 }), false);
  assert.equal(isKubernetesApiError(null), false);
});
