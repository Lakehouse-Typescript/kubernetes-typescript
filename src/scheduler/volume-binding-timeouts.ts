interface BindingAttempt {
  node: string;
  deadline: number;
}

export class VolumeBindingTimeouts {
  private readonly attempts = new Map<string, BindingAttempt>();
  private timer: NodeJS.Timeout | undefined;

  constructor(private readonly onTimeout: (pod: string, node: string) => void) {}

  nodeFor(pod: string): string | undefined {
    return this.attempts.get(pod)?.node;
  }

  begin(pod: string, node: string, seconds: number): void {
    if (this.attempts.get(pod)?.node === node) return;
    this.attempts.set(pod, { node, deadline: Date.now() + seconds * 1_000 });
    this.arm();
  }

  finish(pod: string): void {
    if (this.attempts.delete(pod)) this.arm();
  }

  retain(pods: Set<string>): void {
    let changed = false;
    for (const pod of this.attempts.keys()) {
      if (!pods.has(pod)) {
        this.attempts.delete(pod);
        changed = true;
      }
    }
    if (changed) this.arm();
  }

  close(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.attempts.clear();
  }

  private arm(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    let deadline = Infinity;
    for (const attempt of this.attempts.values()) deadline = Math.min(deadline, attempt.deadline);
    if (!Number.isFinite(deadline)) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      const now = Date.now();
      for (const [pod, attempt] of this.attempts) {
        if (attempt.deadline > now) continue;
        this.attempts.delete(pod);
        this.onTimeout(pod, attempt.node);
      }
      this.arm();
    }, Math.min(2_147_483_647, Math.max(0, deadline - Date.now())));
  }
}
