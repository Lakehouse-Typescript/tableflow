import assert from 'node:assert/strict';
import test from 'node:test';
import { LosslessJsonNumber, decimalStringFromNumber, exactInteger } from '../dist/json-number.js';
import { parseLosslessJson } from '../dist/confluent/confluent-json.js';

test('keeps exact JSON integer values without rounding', () => {
  assert.equal(exactInteger('0'), 0n);
  assert.equal(exactInteger('-0.000e20'), 0n);
  assert.equal(exactInteger('1.2300e2'), 123n);
  assert.equal(exactInteger('-12345678901234567890'), -12345678901234567890n);
  assert.equal(exactInteger('1.25'), undefined);
  assert.equal(exactInteger('1e-2'), undefined);
  assert.equal(exactInteger('1e1001'), undefined);
  assert.equal(exactInteger('not-a-number'), undefined);
});

test('renders decimal JSON numbers exactly across exponents', () => {
  assert.equal(decimalStringFromNumber('1.2300'), '1.23');
  assert.equal(decimalStringFromNumber('1.23e2'), '123');
  assert.equal(decimalStringFromNumber('12e3'), '12000');
  assert.equal(decimalStringFromNumber('1e-3'), '0.001');
  assert.equal(decimalStringFromNumber('-0.00'), '0');
  assert.equal(decimalStringFromNumber('-12.5'), '-12.5');
  assert.throws(() => decimalStringFromNumber('NaN'), SyntaxError);
  assert.throws(() => decimalStringFromNumber('1e1001'), RangeError);
  assert.equal(new LosslessJsonNumber('1.25').text, '1.25');
});

test('preserves large integers and decimal lexemes while scanning JSON', () => {
  const parsed = parseLosslessJson(
    '{"large":9007199254740993,"fraction":1.250,"exponential":1e-7,"text":' +
      JSON.stringify('9007199254740993 "quoted"') +
      ',"nested":[-9007199254740995]}',
    { preserveNumberLexemes: true },
  );
  assert.equal(parsed.large, 9007199254740993n);
  assert.equal(parsed.fraction.text, '1.250');
  assert.equal(parsed.exponential.text, '1e-7');
  assert.equal(parsed.text, '9007199254740993 "quoted"');
  assert.equal(parsed.nested[0], -9007199254740995n);

  const defaultParsed = parseLosslessJson('{"safe":12,"decimal":0.5,"big":1e1001}');
  assert.equal(defaultParsed.safe, 12);
  assert.equal(defaultParsed.decimal.text, '0.5');
  assert.equal(defaultParsed.big.text, '1e1001');
});

test('rejects numeric object member names in both number modes', () => {
  for (const text of ['{1.2:3}', '{9007199254740993 : 2}', '{"nested":{1e-3:4}}']) {
    assert.throws(() => parseLosslessJson(text), SyntaxError);
    assert.throws(() => parseLosslessJson(text, { preserveNumberLexemes: true }), SyntaxError);
  }
  assert.equal(parseLosslessJson('{"1.2":3}')['1.2'], 3);
});

test('preserves the source token through overflow, underflow and integer rounding', () => {
  const raw =
    '[-0,-9007199254740993,9007199254740993.0,9.007199254740993E+15,1e-400,1e400,1.00000000000000001]';
  const [zero, negative, decimal, exponent, small, large, fractional] = parseLosslessJson(raw);
  assert.equal(zero, -0);
  assert.equal(negative, -9007199254740993n);
  assert.equal(decimal, 9007199254740993n);
  assert.equal(exponent, decimal);
  assert.equal(small.text, '1e-400');
  assert.equal(large, 10n ** 400n);
  assert.equal(fractional.text, '1.00000000000000001');
  const preserved = parseLosslessJson(raw, { preserveNumberLexemes: true });
  assert.deepEqual(
    preserved.slice(2).map((value) => value.text),
    raw.slice(1, -1).split(',').slice(2),
  );
  assert.equal(parseLosslessJson('9007199254740991'), Number.MAX_SAFE_INTEGER);
  assert.equal(parseLosslessJson('-0.00e-9', { preserveNumberLexemes: true }).text, '-0.00e-9');
});

test('checks decoded field names within each JSON object before mapping numbers', () => {
  for (const preserveNumberLexemes of [false, true]) {
    const parse = (text) => parseLosslessJson(text, { preserveNumberLexemes });
    for (const text of [
      '{"op":"u","op":"d"}',
      '{"before":{"id":9007199254740993,"\\u0069d":2}}',
      '[{"amount":1.230,"amount":1.23e2}]',
      '{"":{"x":1},"":0}',
      '{"__proto__":null,"__proto__":null}',
    ]) {
      assert.throws(() => parse(text), { name: 'SyntaxError', message: /duplicate JSON field/iu });
    }
    const parsed = parse(
      '{"":"a:b","rows":[{"id":9007199254740993,"amount":1.230},{"id":2,"amount":1.25e-2}],"a\\":b":{}}',
    );
    assert.equal(parsed[''], 'a:b');
    assert.deepEqual(parsed['a":b'], {});
    assert.deepEqual(
      parsed.rows.map((row) => row.id),
      [9007199254740993n, 2],
    );
    assert.deepEqual(
      parsed.rows.map((row) => row.amount.text),
      ['1.230', '1.25e-2'],
    );
  }
});
