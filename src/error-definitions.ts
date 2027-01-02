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

/** Match KubernetesApiError and optionally narrow its statusCode. */
export function isKubernetesApiError<
  Value extends KubernetesApiError['statusCode'],
>(
  error: unknown, status: Value, ...others: Value[]
): error is KubernetesApiError & { readonly statusCode: Value };
export function isKubernetesApiError(
  error: unknown, ...statuses: KubernetesApiError['statusCode'][]
): error is KubernetesApiError;
export function isKubernetesApiError(
  error: unknown, ...statuses: KubernetesApiError['statusCode'][]
): error is KubernetesApiError {
  return error instanceof KubernetesApiError &&
    (statuses.length === 0 || statuses.includes(error.statusCode));
}

export function isCloudProviderError<Value extends CloudProviderError['code']>(
  error: unknown, code: Value, ...others: Value[]
): error is CloudProviderError & { readonly code: Value };
export function isCloudProviderError(error: unknown, ...codes: CloudProviderError['code'][]): error is CloudProviderError;
export function isCloudProviderError(error: unknown, ...codes: CloudProviderError['code'][]): error is CloudProviderError {
  return error instanceof CloudProviderError &&
    (codes.length === 0 || codes.includes(error.code));
}

export function isCpuManagerAdmissionError(error: unknown): error is CpuManagerAdmissionError {
  return error instanceof CpuManagerAdmissionError;
}

export function isLinuxNetlinkError<Value extends LinuxNetlinkError['errno']>(
  error: unknown, code: Value, ...others: Value[]
): error is LinuxNetlinkError & { readonly errno: Value };
export function isLinuxNetlinkError(error: unknown, ...codes: LinuxNetlinkError['errno'][]): error is LinuxNetlinkError;
export function isLinuxNetlinkError(error: unknown, ...codes: LinuxNetlinkError['errno'][]): error is LinuxNetlinkError {
  return error instanceof LinuxNetlinkError &&
    (codes.length === 0 || codes.includes(error.errno));
}

export function isMemoryManagerAdmissionError(error: unknown): error is MemoryManagerAdmissionError {
  return error instanceof MemoryManagerAdmissionError;
}

export function isPodStreamError<Value extends PodStreamError['statusCode']>(
  error: unknown, status: Value, ...others: Value[]
): error is PodStreamError & { readonly statusCode: Value };
export function isPodStreamError(error: unknown, ...statuses: PodStreamError['statusCode'][]): error is PodStreamError;
export function isPodStreamError(error: unknown, ...statuses: PodStreamError['statusCode'][]): error is PodStreamError {
  return error instanceof PodStreamError &&
    (statuses.length === 0 || statuses.includes(error.statusCode));
}
