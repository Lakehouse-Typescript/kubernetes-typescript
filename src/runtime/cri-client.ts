import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ImageServiceClient } from "./generated/runtime/v1/ImageService.js";
import type { RuntimeServiceClient } from "./generated/runtime/v1/RuntimeService.js";
import type { RuntimeConfigRequest } from "./generated/runtime/v1/RuntimeConfigRequest.js";
import type { RuntimeConfigResponse__Output } from "./generated/runtime/v1/RuntimeConfigResponse.js";
import type { ContainerStatusRequest } from "./generated/runtime/v1/ContainerStatusRequest.js";
import type { ContainerStatusResponse__Output } from "./generated/runtime/v1/ContainerStatusResponse.js";
import type { CreateContainerRequest } from "./generated/runtime/v1/CreateContainerRequest.js";
import type { CreateContainerResponse__Output } from "./generated/runtime/v1/CreateContainerResponse.js";
import type { ExecSyncRequest } from "./generated/runtime/v1/ExecSyncRequest.js";
import type { ExecSyncResponse__Output } from "./generated/runtime/v1/ExecSyncResponse.js";
import type { ExecRequest } from "./generated/runtime/v1/ExecRequest.js";
import type { ExecResponse__Output } from "./generated/runtime/v1/ExecResponse.js";
import type { AttachRequest } from "./generated/runtime/v1/AttachRequest.js";
import type { AttachResponse__Output } from "./generated/runtime/v1/AttachResponse.js";
import type { PortForwardRequest } from "./generated/runtime/v1/PortForwardRequest.js";
import type { PortForwardResponse__Output } from "./generated/runtime/v1/PortForwardResponse.js";
import type { ImageFsInfoRequest } from "./generated/runtime/v1/ImageFsInfoRequest.js";
import type { ImageFsInfoResponse__Output } from "./generated/runtime/v1/ImageFsInfoResponse.js";
import type { ImageStatusRequest } from "./generated/runtime/v1/ImageStatusRequest.js";
import type { ImageStatusResponse__Output } from "./generated/runtime/v1/ImageStatusResponse.js";
import type { ListContainersRequest } from "./generated/runtime/v1/ListContainersRequest.js";
import type { ListContainersResponse__Output } from "./generated/runtime/v1/ListContainersResponse.js";
import type { ListContainerStatsRequest } from "./generated/runtime/v1/ListContainerStatsRequest.js";
import type { ListContainerStatsResponse__Output } from "./generated/runtime/v1/ListContainerStatsResponse.js";
import type { ListPodSandboxStatsRequest } from "./generated/runtime/v1/ListPodSandboxStatsRequest.js";
import type { ListPodSandboxStatsResponse__Output } from "./generated/runtime/v1/ListPodSandboxStatsResponse.js";
import type { ListImagesRequest } from "./generated/runtime/v1/ListImagesRequest.js";
import type { ListImagesResponse__Output } from "./generated/runtime/v1/ListImagesResponse.js";
import type { ListPodSandboxRequest } from "./generated/runtime/v1/ListPodSandboxRequest.js";
import type { ListPodSandboxResponse__Output } from "./generated/runtime/v1/ListPodSandboxResponse.js";
import type { PodSandboxStatusRequest } from "./generated/runtime/v1/PodSandboxStatusRequest.js";
import type { PodSandboxStatusResponse__Output } from "./generated/runtime/v1/PodSandboxStatusResponse.js";
import type { PullImageRequest } from "./generated/runtime/v1/PullImageRequest.js";
import type { PullImageResponse__Output } from "./generated/runtime/v1/PullImageResponse.js";
import type { RemoveContainerRequest } from "./generated/runtime/v1/RemoveContainerRequest.js";
import type { ReopenContainerLogRequest } from "./generated/runtime/v1/ReopenContainerLogRequest.js";
import type { ReopenContainerLogResponse__Output } from "./generated/runtime/v1/ReopenContainerLogResponse.js";
import type { RemoveContainerResponse__Output } from "./generated/runtime/v1/RemoveContainerResponse.js";
import type { RemoveImageRequest } from "./generated/runtime/v1/RemoveImageRequest.js";
import type { RemoveImageResponse__Output } from "./generated/runtime/v1/RemoveImageResponse.js";
import type { RemovePodSandboxRequest } from "./generated/runtime/v1/RemovePodSandboxRequest.js";
import type { RemovePodSandboxResponse__Output } from "./generated/runtime/v1/RemovePodSandboxResponse.js";
import type { RunPodSandboxRequest } from "./generated/runtime/v1/RunPodSandboxRequest.js";
import type { RunPodSandboxResponse__Output } from "./generated/runtime/v1/RunPodSandboxResponse.js";
import type { StartContainerRequest } from "./generated/runtime/v1/StartContainerRequest.js";
import type { StartContainerResponse__Output } from "./generated/runtime/v1/StartContainerResponse.js";
import type { StatusRequest } from "./generated/runtime/v1/StatusRequest.js";
import type { StatusResponse__Output } from "./generated/runtime/v1/StatusResponse.js";
import type { StopContainerRequest } from "./generated/runtime/v1/StopContainerRequest.js";
import type { StopContainerResponse__Output } from "./generated/runtime/v1/StopContainerResponse.js";
import type { StopPodSandboxRequest } from "./generated/runtime/v1/StopPodSandboxRequest.js";
import type { StopPodSandboxResponse__Output } from "./generated/runtime/v1/StopPodSandboxResponse.js";
import type { UpdateContainerResourcesRequest } from "./generated/runtime/v1/UpdateContainerResourcesRequest.js";
import type { UpdateContainerResourcesResponse__Output } from "./generated/runtime/v1/UpdateContainerResourcesResponse.js";
import type { UpdatePodSandboxResourcesRequest } from "./generated/runtime/v1/UpdatePodSandboxResourcesRequest.js";
import type { UpdatePodSandboxResourcesResponse__Output } from "./generated/runtime/v1/UpdatePodSandboxResourcesResponse.js";
import type { VersionResponse__Output } from "./generated/runtime/v1/VersionResponse.js";

export const DEFAULT_CRI_ENDPOINT = "unix:///run/containerd/containerd.sock";

export interface CriCallOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
}

type InternalCriCallOptions = Omit<CriCallOptions, "timeoutMs"> & { timeoutMs?: number | null };

export interface CriV1ClientOptions {
  runtimeEndpoint?: string;
  imageEndpoint?: string;
  requestTimeoutMs?: number;
  clientVersion?: string;
  runtimeCredentials?: grpc.ChannelCredentials;
  imageCredentials?: grpc.ChannelCredentials;
}

type CriRuntimePackage = {
  runtime: {
    v1: {
      RuntimeService: grpc.ServiceClientConstructor;
      ImageService: grpc.ServiceClientConstructor;
    };
  };
};

type UnaryMethod<Request extends object, Response extends object> = (
  request: Request,
  metadata: grpc.Metadata,
  options: grpc.CallOptions,
  callback: grpc.requestCallback<Response>,
) => grpc.ClientUnaryCall;

const protoPath = fileURLToPath(new URL("../../upstream/v1.37/cri-api/runtime/v1/api.proto", import.meta.url));
const packageDefinition = protoLoader.loadSync(protoPath, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  arrays: true,
  objects: true,
  oneofs: true,
});
const criPackage = grpc.loadPackageDefinition(packageDefinition) as unknown as CriRuntimePackage;

// gRPC's own 4 MiB is too small for a full node, and its 2 minute backoff outlasts a runtime restart. 16 MiB is what containerd's
// CRI server accepts and sends, and what its copy of the Kubernetes CRI client receives.
const channelOptions: grpc.ClientOptions = {
  "grpc.max_receive_message_length": 16 * 1024 * 1024,
  "grpc.max_send_message_length": 16 * 1024 * 1024,
  "grpc.initial_reconnect_backoff_ms": 100,
  "grpc.max_reconnect_backoff_ms": 3_000,
};

function normalizeEndpoint(endpoint: string): string {
  const value = endpoint.trim();
  if (value.length === 0) throw new Error("CRI endpoint must not be empty");

  if (value.startsWith("unix://")) {
    const socketPath = value.slice("unix://".length);
    if (socketPath.length === 0) throw new Error("CRI Unix socket endpoint must include a socket path");
    const absolutePath = socketPath.startsWith("/") ? socketPath : resolve(socketPath);
    return `unix://${absolutePath}`;
  }

  if (value.startsWith("unix:")) {
    const socketPath = value.slice("unix:".length).replace(/^\/+/, "");
    if (socketPath.length === 0) throw new Error("CRI Unix socket endpoint must include a socket path");
    return `unix://${resolve("/", socketPath)}`;
  }

  if (value.startsWith("tcp://")) {
    const url = new URL(value);
    if (!url.hostname || !url.port || (url.pathname !== "" && url.pathname !== "/") ||
        url.username || url.password || url.search || url.hash) {
      throw new Error(`CRI TCP endpoint must include a host and port: ${value}`);
    }
    return url.host;
  }

  if (value.startsWith("/")) return `unix://${value}`;
  if (value.includes("://")) throw new Error(`Unsupported CRI endpoint scheme: ${value}`);
  return value;
}

function positiveTimeout(timeoutMs: number): number {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
    throw new Error("CRI request timeout must be a positive integer number of milliseconds");
  }
  return timeoutMs;
}

function runtimeGraceTimeout(seconds: StopContainerRequest["timeout"], baseMs: number, options?: CriCallOptions): CriCallOptions {
  if (options?.timeoutMs !== undefined) return options;
  const grace = Number(seconds?.toString() ?? "0");
  if (!Number.isSafeInteger(grace) || grace < 0) throw new Error("CRI grace period must be a nonnegative integer number of seconds");
  const timeoutMs = baseMs + grace * 1_000;
  if (!Number.isSafeInteger(timeoutMs) || Date.now() + timeoutMs > 8_640_000_000_000_000) {
    throw new Error("CRI grace period exceeds the supported deadline range");
  }
  return { ...options, timeoutMs };
}

export class CriV1Client {
  readonly runtimeEndpoint: string;
  readonly imageEndpoint: string;

  private readonly runtime: RuntimeServiceClient;
  private readonly image: ImageServiceClient;
  private readonly requestTimeoutMs: number;
  private readonly clientVersion: string;
  private versionHandshake?: Promise<VersionResponse__Output>;
  private closed = false;

  constructor(options: CriV1ClientOptions = {}) {
    this.runtimeEndpoint = normalizeEndpoint(options.runtimeEndpoint ?? DEFAULT_CRI_ENDPOINT);
    this.imageEndpoint = normalizeEndpoint(options.imageEndpoint ?? options.runtimeEndpoint ?? DEFAULT_CRI_ENDPOINT);
    this.requestTimeoutMs = positiveTimeout(options.requestTimeoutMs ?? 120_000);
    this.clientVersion = options.clientVersion ?? "v1.37.0";
    if (this.clientVersion.trim().length === 0) throw new Error("CRI client version must not be empty");

    this.runtime = new criPackage.runtime.v1.RuntimeService(
      this.runtimeEndpoint,
      options.runtimeCredentials ?? grpc.credentials.createInsecure(),
      channelOptions,
    ) as unknown as RuntimeServiceClient;
    this.image = new criPackage.runtime.v1.ImageService(
      this.imageEndpoint,
      options.imageCredentials ?? options.runtimeCredentials ?? grpc.credentials.createInsecure(),
      channelOptions,
    ) as unknown as ImageServiceClient;
  }

  async ensureCompatible(): Promise<VersionResponse__Output> {
    this.assertOpen();
    if (!this.versionHandshake) {
      const handshake = this.unary<VersionResponse__Output>(
        this.runtime,
        "Version",
        { version: this.clientVersion },
      ).then((version) => {
        if (version.runtime_api_version !== "v1") {
          throw new Error(
            `CRI runtime ${version.runtime_name || "unknown"} exposes API ${version.runtime_api_version || "unknown"}; expected v1`,
          );
        }
        return version;
      });
      this.versionHandshake = handshake;
      void handshake.catch(() => {
        if (this.versionHandshake === handshake) this.versionHandshake = undefined;
      });
    }
    return this.versionHandshake;
  }

  async runtimeStatus(request: StatusRequest = {}, options?: CriCallOptions): Promise<StatusResponse__Output> {
    return this.callRuntime("Status", request, options);
  }

  async runtimeConfig(request: RuntimeConfigRequest = {}, options?: CriCallOptions): Promise<RuntimeConfigResponse__Output> {
    return this.callRuntime("RuntimeConfig", request, options);
  }

  async runPodSandbox(request: RunPodSandboxRequest, options?: CriCallOptions): Promise<RunPodSandboxResponse__Output> {
    return this.callRuntime("RunPodSandbox", request, options);
  }

  async stopPodSandbox(request: StopPodSandboxRequest, options?: CriCallOptions): Promise<StopPodSandboxResponse__Output> {
    return this.callRuntime("StopPodSandbox", request, options);
  }

  async removePodSandbox(request: RemovePodSandboxRequest, options?: CriCallOptions): Promise<RemovePodSandboxResponse__Output> {
    return this.callRuntime("RemovePodSandbox", request, options);
  }

  async podSandboxStatus(request: PodSandboxStatusRequest, options?: CriCallOptions): Promise<PodSandboxStatusResponse__Output> {
    return this.callRuntime("PodSandboxStatus", request, options);
  }

  async listPodSandboxes(request: ListPodSandboxRequest = {}, options?: CriCallOptions): Promise<ListPodSandboxResponse__Output> {
    return this.callRuntime("ListPodSandbox", request, options);
  }

  async createContainer(request: CreateContainerRequest, options?: CriCallOptions): Promise<CreateContainerResponse__Output> {
    return this.callRuntime("CreateContainer", request, options);
  }

  async startContainer(request: StartContainerRequest, options?: CriCallOptions): Promise<StartContainerResponse__Output> {
    return this.callRuntime("StartContainer", request, options);
  }

  async execSync(request: ExecSyncRequest, options?: CriCallOptions): Promise<ExecSyncResponse__Output> {
    if ((request.timeout == null || request.timeout.toString() === "0") && options?.timeoutMs === undefined) {
      return this.callRuntime("ExecSync", request, { ...options, timeoutMs: null });
    }
    return this.callRuntime("ExecSync", request, runtimeGraceTimeout(request.timeout, this.requestTimeoutMs, options));
  }

  async exec(request: ExecRequest, options?: CriCallOptions): Promise<ExecResponse__Output> {
    return this.callRuntime("Exec", request, options);
  }

  async attach(request: AttachRequest, options?: CriCallOptions): Promise<AttachResponse__Output> {
    return this.callRuntime("Attach", request, options);
  }

  async portForward(request: PortForwardRequest, options?: CriCallOptions): Promise<PortForwardResponse__Output> {
    return this.callRuntime("PortForward", request, options);
  }

  async stopContainer(request: StopContainerRequest, options?: CriCallOptions): Promise<StopContainerResponse__Output> {
    return this.callRuntime("StopContainer", request, runtimeGraceTimeout(request.timeout, this.requestTimeoutMs, options));
  }

  async removeContainer(request: RemoveContainerRequest, options?: CriCallOptions): Promise<RemoveContainerResponse__Output> {
    return this.callRuntime("RemoveContainer", request, options);
  }

  async reopenContainerLog(request: ReopenContainerLogRequest, options?: CriCallOptions): Promise<ReopenContainerLogResponse__Output> {
    return this.callRuntime("ReopenContainerLog", request, options);
  }

  async containerStatus(request: ContainerStatusRequest, options?: CriCallOptions): Promise<ContainerStatusResponse__Output> {
    return this.callRuntime("ContainerStatus", request, options);
  }

  async updateContainerResources(
    request: UpdateContainerResourcesRequest,
    options?: CriCallOptions,
  ): Promise<UpdateContainerResourcesResponse__Output> {
    return this.callRuntime("UpdateContainerResources", request, options);
  }

  async updatePodSandboxResources(
    request: UpdatePodSandboxResourcesRequest,
    options?: CriCallOptions,
  ): Promise<UpdatePodSandboxResourcesResponse__Output> {
    return this.callRuntime("UpdatePodSandboxResources", request, options);
  }

  async listContainers(request: ListContainersRequest = {}, options?: CriCallOptions): Promise<ListContainersResponse__Output> {
    return this.callRuntime("ListContainers", request, options);
  }

  async listContainerStats(request: ListContainerStatsRequest = {}, options?: CriCallOptions): Promise<ListContainerStatsResponse__Output> {
    return this.callRuntime("ListContainerStats", request, options);
  }

  async listPodSandboxStats(request: ListPodSandboxStatsRequest = {}, options?: CriCallOptions): Promise<ListPodSandboxStatsResponse__Output> {
    return this.callRuntime("ListPodSandboxStats", request, options);
  }

  async imageStatus(request: ImageStatusRequest, options?: CriCallOptions): Promise<ImageStatusResponse__Output> {
    return this.callImage("ImageStatus", request, options);
  }

  async listImages(request: ListImagesRequest = {}, options?: CriCallOptions): Promise<ListImagesResponse__Output> {
    return this.callImage("ListImages", request, options);
  }

  async pullImage(request: PullImageRequest, options?: CriCallOptions): Promise<PullImageResponse__Output> {
    return this.callImage("PullImage", request, { ...options, timeoutMs: options?.timeoutMs ?? null });
  }

  async removeImage(request: RemoveImageRequest, options?: CriCallOptions): Promise<RemoveImageResponse__Output> {
    return this.callImage("RemoveImage", request, options);
  }

  async imageFsInfo(request: ImageFsInfoRequest = {}, options?: CriCallOptions): Promise<ImageFsInfoResponse__Output> {
    return this.callImage("ImageFsInfo", request, options);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.runtime.close();
    this.image.close();
  }

  private async callRuntime<Request extends object, Response extends object>(
    method: string,
    request: Request,
    options?: InternalCriCallOptions,
  ): Promise<Response> {
    await this.ensureCompatible();
    return this.unary<Response>(this.runtime, method, request, options);
  }

  private async callImage<Request extends object, Response extends object>(
    method: string,
    request: Request,
    options?: InternalCriCallOptions,
  ): Promise<Response> {
    await this.ensureCompatible();
    return this.unary<Response>(this.image, method, request, options);
  }

  private unary<Response extends object>(
    client: grpc.Client,
    methodName: string,
    request: object,
    options: InternalCriCallOptions = {},
  ): Promise<Response> {
    this.assertOpen();
    const timeoutMs = options.timeoutMs === null ? undefined : positiveTimeout(options.timeoutMs ?? this.requestTimeoutMs);
    const method = (client as unknown as Record<string, UnaryMethod<object, Response>>)[methodName];
    if (!method) throw new Error(`CRI service does not implement ${methodName}`);
    if (options.signal?.aborted) return Promise.reject(new Error(`CRI ${methodName} call was aborted`));

    return new Promise<Response>((resolvePromise, rejectPromise) => {
      let call: grpc.ClientUnaryCall;
      const cleanup = () => options.signal?.removeEventListener("abort", abortCall);
      const abortCall = () => call.cancel();
      const callback: grpc.requestCallback<Response> = (error, response) => {
        cleanup();
        if (error) rejectPromise(error);
        else if (response === undefined) rejectPromise(new Error(`CRI ${methodName} returned an empty response`));
        else resolvePromise(response);
      };

      try {
        call = method.call(
          client,
          request,
          new grpc.Metadata(),
          timeoutMs === undefined ? {} : { deadline: new Date(Date.now() + timeoutMs) },
          callback,
        );
        options.signal?.addEventListener("abort", abortCall, { once: true });
        if (options.signal?.aborted) abortCall();
      } catch (error) {
        cleanup();
        rejectPromise(error);
      }
    });
  }

  private assertOpen(): void {
    if (this.closed) throw new Error("CRI client is closed");
  }
}
