// Copyright 2026 The Kubernetes TypeScript Authors.
// SPDX-License-Identifier: Apache-2.0

// Describes the Go fields used by Kubernetes' PodTemplateSpec hash.
package main

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/dump"
)

type field struct {
	Name    string `json:"name"`
	JSON    string `json:"json"`
	Type    int    `json:"type"`
	Inline  bool   `json:"inline,omitempty"`
	Ignored bool   `json:"ignored,omitempty"`
	Empty   bool   `json:"empty,omitempty"`
	Zero    bool   `json:"zero,omitempty"`
}

type typeInfo struct {
	Name    string  `json:"name"`
	Kind    string  `json:"kind"`
	Elem    int     `json:"elem,omitempty"`
	Key     int     `json:"key,omitempty"`
	Fields  []field `json:"fields,omitempty"`
	Special string  `json:"special,omitempty"`
	Zero    string  `json:"zero,omitempty"`
}

var ids = map[reflect.Type]int{}
var types = []typeInfo{}

func addType(t reflect.Type) int {
	if id, ok := ids[t]; ok {
		return id
	}
	id := len(types)
	ids[t] = id
	types = append(types, typeInfo{})
	v := typeInfo{Name: t.String(), Kind: t.Kind().String()}
	switch t.PkgPath() + "." + t.Name() {
	case "k8s.io/apimachinery/pkg/api/resource.Quantity":
		v.Special = "quantity"
	case "k8s.io/apimachinery/pkg/util/intstr.IntOrString":
		v.Special = "intOrString"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.Time":
		v.Special = "time"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.FieldsV1":
		v.Special = "fields"
	}
	if v.Special != "" {
		v.Zero = dump.ForHash(reflect.Zero(t).Interface())
		types[id] = v
		return id
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		v.Elem = addType(t.Elem())
	case reflect.Map:
		v.Elem, v.Key = addType(t.Elem()), addType(t.Key())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			options := strings.Split(f.Tag.Get("json"), ",")
			tag := options[0]
			inline := tag == "" && f.Anonymous
			ignored := tag == "-" || f.PkgPath != ""
			var empty, zero bool
			for _, option := range options[1:] {
				empty = empty || option == "omitempty"
				zero = zero || option == "omitzero"
			}
			if tag == "" && !inline {
				tag = f.Name
			}
			v.Fields = append(v.Fields, field{f.Name, tag, addType(f.Type), inline, ignored, empty, zero})
		}
	}
	types[id] = v
	return id
}

func main() {
	root := addType(reflect.TypeOf(corev1.PodTemplateSpec{}))
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"root": root, "types": types}); err != nil {
		panic(err)
	}
}
