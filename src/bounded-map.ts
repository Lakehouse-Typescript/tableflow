/** A map that evicts the least recently used entry when it reaches its limit. */
export class BoundedMap<K, V> extends Map<K, V> {
  constructor(readonly limit: number) {
    super();
    if (!Number.isSafeInteger(limit) || limit < 1)
      throw new RangeError('Map limit must be a positive integer');
  }

  override get(key: K): V | undefined {
    const value = super.get(key);
    if (super.has(key)) {
      super.delete(key);
      super.set(key, value as V);
    }
    return value;
  }

  override set(key: K, value: V): this {
    super.delete(key);
    if (this.size >= this.limit) {
      const oldest = this.keys().next();
      if (!oldest.done) super.delete(oldest.value);
    }
    return super.set(key, value);
  }
}
