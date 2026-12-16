import assert from 'node:assert/strict';
import test from 'node:test';
import { LosslessJsonNumber, decimalStringFromNumber, exactInteger } from '../dist/json-number.js';
import { parseLosslessJson } from '../dist/confluent-json.js';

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

test('rejects numeric object member names before replacing number tokens', () => {
  for (const text of ['{1.2:3}', '{9007199254740993 : 2}', '{"nested":{1e-3:4}}']) {
    assert.throws(() => parseLosslessJson(text), SyntaxError);
    assert.throws(() => parseLosslessJson(text, { preserveNumberLexemes: true }), SyntaxError);
  }
  assert.equal(parseLosslessJson('{"1.2":3}')['1.2'], 3);
});
