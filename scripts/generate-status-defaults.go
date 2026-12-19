package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsv1beta1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	apiregistrationv1beta1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1beta1"
)

func main() {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		scheme.AddToScheme, apiextensionsv1.AddToScheme, apiextensionsv1beta1.AddToScheme,
		apiregistrationv1.AddToScheme, apiregistrationv1beta1.AddToScheme,
	} {
		if err := add(s); err != nil {
			panic(err)
		}
	}
	defaults := map[string]json.RawMessage{}
	for gvk, t := range s.AllKnownTypes() {
		if t.Kind() != reflect.Struct || gvk.Version == "" || strings.HasSuffix(gvk.Kind, "List") {
			continue
		}
		field, ok := t.FieldByName("Status")
		if !ok || strings.Split(field.Tag.Get("json"), ",")[0] != "status" {
			continue
		}
		encoded, err := json.Marshal(reflect.New(t).Interface())
		if err != nil {
			panic(err)
		}
		var object map[string]json.RawMessage
		if err := json.Unmarshal(encoded, &object); err != nil {
			panic(err)
		}
		if status, ok := object["status"]; ok {
			key := gvk.Version + "/" + gvk.Kind
			if gvk.Group != "" {
				key = gvk.Group + "/" + key
			}
			defaults[key] = status
		}
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(defaults); err != nil {
		panic(fmt.Errorf("encode status defaults: %w", err))
	}
}
