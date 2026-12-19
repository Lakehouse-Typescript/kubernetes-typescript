// Run from a Go module with k8s.io/api, apimachinery and
// apiextensions-apiserver at v0.37.0. The output is Kubernetes wire-format data.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"time"

	authentication "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	extensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

type message interface {
	Marshal() ([]byte, error)
	Unmarshal([]byte) error
}

func main() {
	now := meta.NewTime(time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC))
	port := intstr.FromString("http")
	schema := extensions.JSONSchemaProps{
		Type: "object",
		Properties: map[string]extensions.JSONSchemaProps{
			"spec": {Type: "object", Properties: map[string]extensions.JSONSchemaProps{
				"value": {Type: "string", Default: &extensions.JSON{Raw: []byte(`"example"`)}},
			}},
		},
	}
	objects := map[string]struct {
		version, kind string
		object        message
	}{
		"tokenreview": {"authentication.k8s.io/v1", "TokenReview", &authentication.TokenReview{
			Status: authentication.TokenReviewStatus{Authenticated: true, User: authentication.UserInfo{
				Username: "system:serviceaccount:default:app", UID: "account-uid",
				Extra: map[string]authentication.ExtraValue{
					"authentication.kubernetes.io/credential-id": {"JTI=token-id"},
					"authentication.kubernetes.io/pod-name":      {"pod"},
				},
			}},
		}},
		"namespace": {"v1", "Namespace", &core.Namespace{ObjectMeta: meta.ObjectMeta{
			Name: "example", Labels: map[string]string{"team": "platform"}, CreationTimestamp: now,
		}}},
		"pod": {"v1", "Pod", &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "example", Namespace: "default"},
			Spec: core.PodSpec{Containers: []core.Container{{Name: "web", Image: "example/image",
				Resources: core.ResourceRequirements{Requests: core.ResourceList{
					core.ResourceCPU: resource.MustParse("250m"), core.ResourceMemory: resource.MustParse("64Mi"),
				}}, LivenessProbe: &core.Probe{ProbeHandler: core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Port: port}}},
			}}}}},
		"ephemeral": {"v1", "Pod", &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "example", Namespace: "default"},
			Spec: core.PodSpec{Containers: []core.Container{{Name: "web", Image: "example/image"}},
				EphemeralContainers: []core.EphemeralContainer{{EphemeralContainerCommon: core.EphemeralContainerCommon{
					Name: "debugger", Image: "example/debug", Command: []string{"/bin/sh"}, Stdin: true, TTY: true,
				}, TargetContainerName: "web"}}}}},
		"secret": {"v1", "Secret", &core.Secret{ObjectMeta: meta.ObjectMeta{Name: "example", Namespace: "default"},
			Data: map[string][]byte{"token": {0, 1, 254, 255}}}},
		"crd": {"apiextensions.k8s.io/v1", "CustomResourceDefinition", &extensions.CustomResourceDefinition{
			ObjectMeta: meta.ObjectMeta{Name: "examples.example.org"},
			Spec: extensions.CustomResourceDefinitionSpec{Group: "example.org",
				Versions: []extensions.CustomResourceDefinitionVersion{{Name: "v1", Served: true, Storage: true,
					Schema: &extensions.CustomResourceValidation{OpenAPIV3Schema: &schema}}},
			},
		}},
	}
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		var wires map[string]string
		if err := json.NewDecoder(os.Stdin).Decode(&wires); err != nil {
			panic(err)
		}
		for name, wire := range wires {
			item, ok := objects[name]
			if !ok {
				panic("unknown fixture " + name)
			}
			data, err := base64.StdEncoding.DecodeString(wire)
			if err != nil {
				panic(err)
			}
			var envelope runtime.Unknown
			if !bytes.HasPrefix(data, []byte{'k', '8', 's', 0}) {
				panic("invalid prefix")
			}
			if err := envelope.Unmarshal(data[4:]); err != nil {
				panic(err)
			}
			if envelope.TypeMeta.APIVersion != item.version || envelope.TypeMeta.Kind != item.kind {
				panic("invalid type metadata")
			}
			decoded := reflect.New(reflect.TypeOf(item.object).Elem()).Interface().(message)
			if err := decoded.Unmarshal(envelope.Raw); err != nil {
				panic(err)
			}
			expected, err := json.Marshal(item.object)
			if err != nil {
				panic(err)
			}
			actual, err := json.Marshal(decoded)
			if err != nil {
				panic(err)
			}
			if !bytes.Equal(actual, expected) {
				panic(name + " differs: " + string(actual) + " expected " + string(expected))
			}
		}
		fmt.Fprintln(os.Stdout, "Upstream Go decoder accepted", len(wires), "fixtures")
		return
	}
	type fixture struct {
		Wire   string         `json:"wire"`
		Object map[string]any `json:"object"`
	}
	fixtures := map[string]fixture{}
	for name, item := range objects {
		raw, err := item.object.Marshal()
		if err != nil {
			panic(err)
		}
		envelope := runtime.Unknown{TypeMeta: runtime.TypeMeta{APIVersion: item.version, Kind: item.kind}, Raw: raw}
		wire, err := envelope.Marshal()
		if err != nil {
			panic(err)
		}
		jsonObject, err := json.Marshal(item.object)
		if err != nil {
			panic(err)
		}
		var object map[string]any
		if err := json.Unmarshal(jsonObject, &object); err != nil {
			panic(err)
		}
		object["apiVersion"], object["kind"] = item.version, item.kind
		fixtures[name] = fixture{
			Wire:   base64.StdEncoding.EncodeToString(append([]byte{'k', '8', 's', 0}, wire...)),
			Object: object,
		}
	}
	output, err := json.MarshalIndent(fixtures, "", "  ")
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(os.Stdout, string(output))
}
