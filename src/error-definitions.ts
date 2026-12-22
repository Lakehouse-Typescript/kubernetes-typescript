export class CloudProviderError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

export class CpuManagerAdmissionError extends Error {
  readonly reason: string;
  constructor(message: string) {
    super(message);
    this.name = 'CpuManagerAdmissionError';
    this.reason = message.startsWith('SMT Alignment Error')
      ? 'SMTAlignmentError'
      : 'UnexpectedAdmissionError';
  }
}

export class KubernetesApiError extends Error {
  constructor(
    readonly statusCode: number,
    readonly reason: string,
    message: string,
  ) {
    super(message);
    this.name = 'KubernetesApiError';
  }
}

export class LinuxNetlinkError extends Error {
  constructor(readonly errno: number) {
    super('Linux netlink request failed with errno ' + errno);
  }
}

export class MemoryManagerAdmissionError extends Error {
  constructor(
    message: string,
    readonly reason = 'UnexpectedAdmissionError',
  ) {
    super(message);
    this.name = 'MemoryManagerAdmissionError';
  }
}

export class PodStreamError extends Error {
  constructor(
    readonly statusCode: number,
    message: string,
  ) {
    super(message);
    this.name = 'PodStreamError';
  }
}
