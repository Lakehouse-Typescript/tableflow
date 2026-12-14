export class LosslessJsonNumber {
  constructor(readonly text: string) {}
}

export function exactInteger(token: string): bigint | undefined {
  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/u.exec(token);
  if (!match) return undefined;
  const fraction = match[3] ?? '';
  let digits = `${match[2]}${fraction}`;
  if (/^0+$/u.test(digits)) return 0n;
  const exponent = Number(match[4] ?? 0) - fraction.length;
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1_000) return undefined;
  if (exponent > 0) {
    digits += '0'.repeat(exponent);
  } else if (exponent < 0) {
    const places = -exponent;
    if (digits.length < places) {
      return /^0+$/u.test(digits) ? 0n : undefined;
    }
    if (/[1-9]/u.test(digits.slice(-places))) return undefined;
    digits = digits.slice(0, -places);
  }
  if (!digits || /^0+$/u.test(digits)) return 0n;
  return BigInt(`${match[1]}${digits}`);
}

export function decimalStringFromNumber(token: string): string {
  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/u.exec(token);
  if (!match) throw new SyntaxError('JSON number cannot be represented as an exact decimal');
  const fraction = match[3] ?? '';
  let digits = `${match[2]}${fraction}`;
  if (/^0+$/u.test(digits)) return '0';
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1_000) {
    throw new RangeError('JSON decimal exponent is outside the supported range');
  }
  let scale = fraction.length - exponent;
  while (scale > 0 && digits.length > 1 && digits.endsWith('0')) {
    digits = digits.slice(0, -1);
    scale -= 1;
  }
  if (scale < 0) {
    digits += '0'.repeat(-scale);
    scale = 0;
  }
  if (digits.length <= scale) digits = `${'0'.repeat(scale + 1 - digits.length)}${digits}`;
  const integer = (scale === 0 ? digits : digits.slice(0, -scale)).replace(/^0+(?=\d)/u, '');
  const decimal = scale === 0 ? integer : `${integer}.${digits.slice(-scale)}`;
  return /^0(?:\.0+)?$/u.test(decimal) ? '0' : `${match[1]}${decimal}`;
}
