import type { ASTNode } from "@marcbachmann/cel-js";

interface TypeChecker {
  check(node: ASTNode, context: unknown): unknown;
  getType(name: string): unknown;
}

interface HasMacro {
  args: ASTNode[];
  /** The selected fields from the outside in, followed by the expression that they start from. */
  macroHasProps?: ASTNode[];
  typeCheck(checker: TypeChecker, macro: HasMacro, context: unknown): unknown;
}

function checkHas(original: HasMacro["typeCheck"]): HasMacro["typeCheck"] {
  return (checker, macro, context) => {
    const selection = macro.args[0];
    // Only a field selection can be tested. The library reports anything else.
    if (selection?.op !== ".") return original(checker, macro, context);
    if (macro.macroHasProps === undefined) {
      const nodes: ASTNode[] = [];
      let node: ASTNode = selection;
      while (node.op === "." || node.op === ".?") {
        nodes.push(node);
        node = node.args[0];
      }
      checker.check(selection, context);
      macro.macroHasProps = [...nodes, node];
    }
    return checker.getType("bool");
  };
}

/**
 * Lets has() test a field of any expression, such as has(self.items[0].name). The library only accepts fields
 * that are selected from a variable, and it does not check that a typed object declares them.
 */
export function adaptHas(node: ASTNode): void {
  if (node.op !== "call" || node.args[0] !== "has") return;
  const macro = (node as ASTNode & { meta?: { macro?: HasMacro } }).meta?.macro;
  if (macro !== undefined) macro.typeCheck = checkHas(macro.typeCheck);
}
