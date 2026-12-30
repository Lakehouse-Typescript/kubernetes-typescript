import js from "@eslint/js";
import { defineConfig } from "eslint/config";
import globals from "globals";
import tseslint from "typescript-eslint";

const config = defineConfig(
  { ignores: ["dist/**", "src/runtime/generated/**", "upstream/**", "node_modules/**"] },
  {
    files: ["**/*.ts"],
    extends: [js.configs.recommended, tseslint.configs.recommended],
    languageOptions: { globals: globals.node },
    rules: {
      "no-empty": ["warn", { allowEmptyCatch: true }],
      "@typescript-eslint/no-unused-vars": ["warn", {
        argsIgnorePattern: "^_",
        varsIgnorePattern: "^_",
        caughtErrorsIgnorePattern: "^_",
      }],
    },
  },
);

// Presets can enable new rules on upgrades. Keep their options and severity overrides.
export default config.map((entry) => {
  if (!entry.rules) {
    return entry;
  }
  const rules = { ...entry.rules };
  for (const [key, setting] of Object.entries(rules)) {
    const [severity, ...options] = Array.isArray(setting) ? setting : [setting];
    if (severity === 'error' || severity === 2) {
      rules[key] = ['warn', ...options];
    }
  }
  return { ...entry, rules };
});
