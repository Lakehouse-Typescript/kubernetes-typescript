// Exports the Kubernetes bootstrap policy for a selected emulation version.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/util/version"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	_ "k8s.io/kubernetes/pkg/features"
	bootstrap "k8s.io/kubernetes/plugin/pkg/auth/authorizer/rbac/bootstrappolicy"
)

func main() {
	emulation := flag.String("version", "1.37", "Kubernetes emulation version")
	generic := flag.Bool("generic-workload", false, "Enable GenericWorkload")
	composite := flag.Bool("composite-pod-group", false, "Enable CompositePodGroup")
	flag.Parse()
	if err := utilfeature.DefaultMutableFeatureGate.SetEmulationVersion(version.MustParse(*emulation)); err != nil {
		panic(err)
	}
	gates := []string{}
	if *generic {
		gates = append(gates, "GenericWorkload=true")
	}
	if *composite {
		gates = append(gates, "TopologyAwareWorkloadScheduling=true", "CompositePodGroup=true")
	}
	if len(gates) > 0 {
		if err := utilfeature.DefaultMutableFeatureGate.Set(strings.Join(gates, ",")); err != nil {
			panic(fmt.Errorf("set feature gates: %w", err))
		}
	}
	data := map[string]any{
		"clusterRoles":        append(bootstrap.ClusterRoles(), bootstrap.ControllerRoles()...),
		"clusterRoleBindings": append(bootstrap.ClusterRoleBindings(), bootstrap.ControllerRoleBindings()...),
		"roles":               bootstrap.NamespaceRoles(),
		"roleBindings":        bootstrap.NamespaceRoleBindings(),
	}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		panic(err)
	}
}
