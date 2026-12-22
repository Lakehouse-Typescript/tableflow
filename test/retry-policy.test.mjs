import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError } from 'kafka-platform/client';
import { isKafkaRebalanceError, isRetryableMaterializationError } from '../dist/retry-policy.js';

test('uncertain writes and cancellation override transient responses', () => {
  for (const field of ['code', 'deltaCode', 'icebergCode', 'sqlCode']) {
    for (const code of ['COMMIT_STATE_UNKNOWN', 'FILE_WRITE_STATE_UNKNOWN', 'ABORT_ERR']) {
      const unknown = { [field]: code };
      assert.equal(isRetryableMaterializationError(unknown), false);
      assert.equal(isRetryableMaterializationError({ status: 503, cause: unknown }), false);
      assert.equal(isRetryableMaterializationError({ retryable: true, cause: unknown }), false);
      assert.equal(
        isRetryableMaterializationError(new AggregateError([{ code: 'ECONNRESET' }, unknown])),
        false,
      );
    }
  }
  const abort = Object.assign(new Error('cancelled'), { name: 'AbortError' });
  assert.equal(isRetryableMaterializationError({ status: 503, cause: abort }), false);
});

test('transient errors retry only when all aggregate failures are transient', () => {
  assert.equal(isRetryableMaterializationError({ status: 503 }), true);
  assert.equal(isRetryableMaterializationError({ cause: { code: 'ECONNRESET' } }), true);
  assert.equal(isRetryableMaterializationError({ icebergCode: 'COMMIT_CONFLICT' }), true);
  assert.equal(isRetryableMaterializationError({ deltaCode: 'COMMIT_CONFLICT' }), true);
  assert.equal(isRetryableMaterializationError({ cause: { code: 'ENOTFOUND' }, status: 503 }), false);
  assert.equal(
    isRetryableMaterializationError(new AggregateError([{ code: 'ECONNRESET' }, { status: 429 }])),
    true,
  );
  assert.equal(
    isRetryableMaterializationError(new AggregateError([{ code: 'ECONNRESET' }, { status: 401 }])),
    false,
  );
  const circular = {};
  circular.cause = circular;
  assert.equal(isRetryableMaterializationError(circular), false);
});

test('retries a Kafka rebalance and preserves permanent broker failures', () => {
  for (const code of [22, 25, 27]) {
    const rebalance = new KafkaBrokerError(code, 'Consumer group membership changed');
    assert.equal(isKafkaRebalanceError(rebalance), true);
    assert.equal(isRetryableMaterializationError(rebalance), true);
  }
  assert.equal(isKafkaRebalanceError(new KafkaBrokerError(29, 'authorization failed')), false);
  assert.equal(isRetryableMaterializationError(new KafkaBrokerError(29, 'authorization failed')), false);
});
