export function buildVersionInfo(environment: NodeJS.ProcessEnv = process.env): Record<string, string> {
  const commit = environment.KUBERNETES_GIT_COMMIT ?? "0".repeat(40);
  if (!/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(commit)) {
    throw new Error("KUBERNETES_GIT_COMMIT must be a lowercase hexadecimal Git object ID");
  }
  const treeState = environment.KUBERNETES_GIT_TREE_STATE ?? "unknown";
  if (!["clean", "dirty", "unknown"].includes(treeState)) {
    throw new Error("KUBERNETES_GIT_TREE_STATE must be clean, dirty, or unknown");
  }
  const buildDate = environment.KUBERNETES_BUILD_DATE ?? new Date(0).toISOString();
  if (!Number.isFinite(Date.parse(buildDate))) throw new Error("KUBERNETES_BUILD_DATE must be a valid date");
  const architecture: Record<string, string> = { x64: "amd64", ia32: "386", arm64: "arm64", arm: "arm" };
  return {
    major: "1",
    minor: "37",
    gitVersion: "v1.37.0-typescript",
    gitCommit: commit,
    gitTreeState: treeState,
    buildDate,
    goVersion: "not-applicable",
    compiler: "TypeScript",
    platform: process.platform + "/" + (architecture[process.arch] ?? process.arch),
  };
}
