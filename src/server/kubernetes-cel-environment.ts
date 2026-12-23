import { Environment } from "@marcbachmann/cel-js";
import { registerKubernetesFormatCel } from "./kubernetes-format-cel.js";
import { registerKubernetesListsCel } from "./kubernetes-lists-cel.js";
import { registerKubernetesMacrosCel } from "./kubernetes-macros-cel.js";
import { registerKubernetesNetworkCel } from "./kubernetes-network-cel.js";
import { registerKubernetesQuantityCel } from "./kubernetes-quantity-cel.js";
import { registerKubernetesRegexCel } from "./kubernetes-regex-cel.js";
import { registerKubernetesSemverCel } from "./kubernetes-semver-cel.js";
import { registerKubernetesSetsCel } from "./kubernetes-sets-cel.js";
import { registerKubernetesStringsCel } from "./kubernetes-strings-cel.js";
import { registerKubernetesTimeCel } from "./kubernetes-time-cel.js";
import { registerKubernetesTypesCel } from "./kubernetes-types-cel.js";
import { registerKubernetesURLCel } from "./kubernetes-url-cel.js";
import { registerKubernetesValuesCel } from "./kubernetes-values-cel.js";

let base: Environment | undefined;

/** A new environment with the libraries that upstream gives to every CEL expression. */
export function kubernetesCELEnvironment(): Environment {
  if (base === undefined) {
    base = new Environment({
      unlistedVariablesAreDyn: true,
      homogeneousAggregateLiterals: false,
      enableOptionalTypes: true,
      limits: {
        maxAstNodes: 4_096,
        maxDepth: 128,
        maxListElements: 1_000,
        maxMapEntries: 1_000,
        maxCallArguments: 32,
      },
    });
    for (const register of [registerKubernetesQuantityCel, registerKubernetesSemverCel, registerKubernetesNetworkCel,
      registerKubernetesListsCel, registerKubernetesRegexCel, registerKubernetesURLCel, registerKubernetesFormatCel,
      registerKubernetesSetsCel, registerKubernetesStringsCel, registerKubernetesMacrosCel, registerKubernetesTimeCel,
      registerKubernetesValuesCel, registerKubernetesTypesCel]) register(base);
  }
  return base.clone();
}
