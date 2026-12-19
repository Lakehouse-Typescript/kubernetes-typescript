interface IndexInterval {
  first: number;
  last: number;
}

export class IndexIntervals {
  private constructor(private ranges: IndexInterval[]) {}

  static parse(value: unknown, limit: number): IndexIntervals {
    const result = new IndexIntervals([]);
    if (typeof value !== "string" || limit <= 0) return result;
    for (const part of value.split(",")) {
      const match = /^(\d+)(?:-(\d+))?$/.exec(part.trim());
      if (match === null) continue;
      const first = Number(match[1]);
      const last = match[2] === undefined ? first : Number(match[2]);
      if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || first >= limit || last < first) continue;
      result.addRange(first, Math.min(last, limit - 1));
    }
    return result;
  }

  static fromIndexes(indexes: Iterable<number>): IndexIntervals {
    const result = new IndexIntervals([]);
    for (const index of [...indexes].sort((left, right) => left - right)) result.add(index);
    return result;
  }

  get size(): number {
    return this.ranges.reduce((count, range) => count + range.last - range.first + 1, 0);
  }

  clone(): IndexIntervals {
    return new IndexIntervals(this.ranges.map((range) => ({ ...range })));
  }

  private firstEndingAtOrAfter(index: number): number {
    let low = 0;
    let high = this.ranges.length;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      if ((this.ranges[middle]?.last ?? -1) < index) low = middle + 1;
      else high = middle;
    }
    return low;
  }

  has(index: number): boolean {
    const range = this.ranges[this.firstEndingAtOrAfter(index)];
    return range !== undefined && range.first <= index;
  }

  add(index: number): void {
    if (Number.isSafeInteger(index) && index >= 0) this.addRange(index, index);
  }

  private addRange(first: number, last: number): void {
    const start = this.firstEndingAtOrAfter(first - 1);
    let end = start;
    while (end < this.ranges.length) {
      const range = this.ranges[end];
      if (range === undefined || range.first > last + 1) break;
      first = Math.min(first, range.first);
      last = Math.max(last, range.last);
      end += 1;
    }
    this.ranges.splice(start, end - start, { first, last });
  }

  addAll(other: IndexIntervals): void {
    const merged: IndexInterval[] = [];
    let left = 0;
    let right = 0;
    while (left < this.ranges.length || right < other.ranges.length) {
      const a = this.ranges[left];
      const b = other.ranges[right];
      const takeLeft = b === undefined || (a !== undefined && a.first <= b.first);
      const next = takeLeft ? this.ranges[left++] : other.ranges[right++];
      if (next === undefined) break;
      const previous = merged[merged.length - 1];
      if (previous !== undefined && next.first <= previous.last + 1) previous.last = Math.max(previous.last, next.last);
      else merged.push({ ...next });
    }
    this.ranges = merged;
  }

  removeAll(other: IndexIntervals): void {
    const remaining: IndexInterval[] = [];
    let right = 0;
    for (const range of this.ranges) {
      let first = range.first;
      while (right < other.ranges.length && (other.ranges[right]?.last ?? -1) < first) right += 1;
      let cursor = right;
      while (cursor < other.ranges.length) {
        const excluded = other.ranges[cursor];
        if (excluded === undefined || excluded.first > range.last) break;
        if (excluded.first > first) remaining.push({ first, last: excluded.first - 1 });
        first = Math.max(first, excluded.last + 1);
        if (first > range.last) break;
        cursor += 1;
      }
      if (first <= range.last) remaining.push({ first, last: range.last });
      right = cursor;
    }
    this.ranges = remaining;
  }

  intersectionSize(other: IndexIntervals): number {
    let count = 0;
    let left = 0;
    let right = 0;
    while (left < this.ranges.length && right < other.ranges.length) {
      const a = this.ranges[left];
      const b = other.ranges[right];
      if (a === undefined || b === undefined) break;
      count += Math.max(0, Math.min(a.last, b.last) - Math.max(a.first, b.first) + 1);
      if (a.last < b.last) left += 1;
      else right += 1;
    }
    return count;
  }

  nextMissing(start: number, limit: number): number | undefined {
    const range = this.ranges[this.firstEndingAtOrAfter(start)];
    const next = range !== undefined && range.first <= start ? range.last + 1 : start;
    return next < limit ? next : undefined;
  }

  toString(): string {
    return this.ranges.map(({ first, last }) => first === last ? String(first)
      : last === first + 1 ? first + "," + last : first + "-" + last).join(",");
  }
}
