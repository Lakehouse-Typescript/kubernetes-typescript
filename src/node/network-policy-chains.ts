import type { NetfilterPlan } from "./network-policy-agent.js";

const policyChain = /^KNP-([IE])-[A-F0-9]{18}$/;
const maxGroups = 2_048;
const maxSignatureCharacters = 4_194_304;
const maxGroupsPerSignature = 8;

interface ChainGroup {
  name: string;
  rules: string[];
}

function sameRules(left: string[], right: string[]): boolean {
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index++) if (left[index] !== right[index]) return false;
  return true;
}

// Identical policy chains can serve several Pods. Keep the smallest chain name
// so the installed rules remain stable across list order changes.
export function shareNetworkPolicyChains(plan: NetfilterPlan): NetfilterPlan {
  const groups = new Map<string, ChainGroup[]>(), members = new Map<string, ChainGroup>();
  let groupCount = 0, signatureCharacters = 0;
  for (const [name, rules] of plan.chains) {
    const direction = policyChain.exec(name)?.[1];
    if (direction === undefined || rules.length > 16_384) continue;
    // A few rules narrow the candidates. Every match still compares all rules.
    const sample = [rules[0], rules[1], rules[Math.floor(rules.length / 2)], rules.at(-2), rules.at(-1)];
    if (sample.some((rule) => rule !== undefined && rule.length > 4_096)) continue;
    const key = JSON.stringify([direction, rules.length, ...sample]);
    let bucket = groups.get(key), group = bucket?.find((candidate) => sameRules(candidate.rules, rules));
    if (group === undefined) {
      if (groupCount >= maxGroups || (bucket?.length ?? 0) >= maxGroupsPerSignature ||
        signatureCharacters + key.length > maxSignatureCharacters) continue;
      if (bucket === undefined) { bucket = []; groups.set(key, bucket); }
      group = { name, rules };
      bucket.push(group);
      groupCount++;
      signatureCharacters += key.length;
    } else {
      if (name < group.name) group.name = name;
    }
    members.set(name, group);
  }

  const aliases = new Map<string, string>();
  for (const [name, group] of members) if (name !== group.name) aliases.set(name, group.name);
  if (aliases.size === 0) return plan;

  const chains = new Map<string, string[]>();
  for (const [name, rules] of plan.chains) {
    if (aliases.has(name)) continue;
    if (name !== "KNP-IN" && name !== "KNP-OUT" && name !== "KNP-FWD") {
      chains.set(name, rules);
      continue;
    }
    chains.set(name, rules.map((rule) => {
      const jump = rule.lastIndexOf(" -j ");
      if (jump < 0) return rule;
      const target = rule.slice(jump + 4), replacement = aliases.get(target);
      return replacement === undefined ? rule : rule.slice(0, jump + 4) + replacement;
    }));
  }
  return { family: plan.family, chains };
}
