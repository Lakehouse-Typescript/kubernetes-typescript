import type { Environment } from "@marcbachmann/cel-js";

const types: Record<string, Record<string, string>> = {
  net: { IP: "ip('0.0.0.0')", CIDR: "cidr('0.0.0.0/0')" },
  kubernetes: { Quantity: "quantity('0')", URL: "url('http://localhost')", Semver: "semver('0.0.0')", NamedFormat: "format.uuid()" },
};

/** Names the types of the Kubernetes libraries, so that rules can compare them as in type(x) == net.IP. */
export function registerKubernetesTypesCel(environment: Environment): void {
  for (const [namespace, members] of Object.entries(types)) {
    const values = Object.entries(members).map(([name, example]): [string, unknown] => [name, environment.parse(`type(${example})`)({})]);
    environment.registerConstant(namespace, "map<string, type>", Object.fromEntries(values));
  }
}
