import type { ResourceDefinition } from "../api/resources.js";

export interface EventExpiration {
  key: string;
  deadline: number;
  resource: ResourceDefinition;
  namespace: string | undefined;
  name: string;
  resourceVersion: string | undefined;
}

interface HeapEntry extends EventExpiration {
  index: number;
  sequence: number;
}

// An indexed heap keeps updates and removals bounded by the number of live Events.
export class EventExpirationQueue {
  private readonly heap: HeapEntry[] = [];
  private readonly entries = new Map<string, HeapEntry>();
  private sequence = 0;

  peek(): EventExpiration | undefined {
    return this.heap[0];
  }

  set(expiration: EventExpiration): void {
    const previous = this.entries.get(expiration.key);
    const index = previous?.index ?? this.heap.length;
    const entry = { ...expiration, index, sequence: this.sequence++ };
    this.entries.set(entry.key, entry);
    this.heap[index] = entry;
    this.repair(index);
  }

  delete(key: string): boolean {
    const entry = this.entries.get(key);
    if (entry === undefined) return false;
    this.entries.delete(key);
    const last = this.heap.pop()!;
    if (last !== entry) {
      this.heap[entry.index] = last;
      last.index = entry.index;
      this.repair(entry.index);
    }
    return true;
  }

  clear(): void {
    this.heap.length = 0;
    this.entries.clear();
  }

  private earlier(left: HeapEntry, right: HeapEntry): boolean {
    return left.deadline < right.deadline || left.deadline === right.deadline && left.sequence < right.sequence;
  }

  private swap(left: number, right: number): void {
    const a = this.heap[left]!, b = this.heap[right]!;
    this.heap[left] = b;
    this.heap[right] = a;
    a.index = right;
    b.index = left;
  }

  private repair(index: number): void {
    const parent = (child: number): number => Math.floor((child - 1) / 2);
    if (index > 0 && this.earlier(this.heap[index]!, this.heap[parent(index)]!)) {
      while (index > 0) {
        const next = parent(index);
        if (!this.earlier(this.heap[index]!, this.heap[next]!)) break;
        this.swap(index, next);
        index = next;
      }
      return;
    }
    while (index * 2 + 1 < this.heap.length) {
      let next = index * 2 + 1;
      if (next + 1 < this.heap.length && this.earlier(this.heap[next + 1]!, this.heap[next]!)) next++;
      if (!this.earlier(this.heap[next]!, this.heap[index]!)) break;
      this.swap(index, next);
      index = next;
    }
  }
}
