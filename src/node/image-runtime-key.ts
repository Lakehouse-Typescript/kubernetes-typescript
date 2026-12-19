export function imageRuntimeKey(imageId: string, runtimeHandler = ""): string {
  return runtimeHandler === "" ? imageId : JSON.stringify([imageId, runtimeHandler]);
}
