// Copyright 2026 The Kubernetes TypeScript Authors.
// SPDX-License-Identifier: Apache-2.0

// Records what Kubernetes makes of sequences of applies and updates, for tests/api/schema/managed-fields-upstream.test.ts.
// Usage: generate-managed-fields-fixture <OpenAPI v3 documents>... < sequences.jsonl
// Every input line is {"group", "version", "kind", "steps": [{"op", "manager", "force", "object"}]}.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/apimachinery/pkg/util/managedfields/managedfieldstest"
	"k8s.io/kube-openapi/pkg/validation/spec"
)

type step struct {
	Op      string                     `json:"op"`
	Manager string                     `json:"manager"`
	Force   bool                       `json:"force"`
	Object  *unstructured.Unstructured `json:"object"`
}
type sequence struct {
	Group, Version, Kind string
	Steps                []step `json:"steps"`
}

func main() {
	definitions := map[string]*spec.Schema{}
	for _, name := range os.Args[1:] {
		data, err := os.ReadFile(name)
		if err != nil {
			panic(err)
		}
		document := struct {
			Components struct {
				Schemas map[string]*spec.Schema `json:"schemas"`
			} `json:"components"`
		}{}
		if err := json.Unmarshal(data, &document); err != nil {
			panic(err)
		}
		for k, v := range document.Components.Schemas {
			definitions[k] = v
		}
	}
	converter, err := managedfields.NewTypeConverter(definitions, false)
	if err != nil {
		panic(err)
	}
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<28)
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	for in.Scan() {
		s := sequence{}
		if err := json.Unmarshal(in.Bytes(), &s); err != nil {
			panic(err)
		}
		m := managedfieldstest.NewTestFieldManager(converter, schema.GroupVersionKind{Group: s.Group, Version: s.Version, Kind: s.Kind})
		results := []any{}
		for _, st := range s.Steps {
			var err error
			if st.Op == "apply" {
				err = m.Apply(st.Object, st.Manager, st.Force)
			} else {
				err = m.Update(st.Object, st.Manager)
			}
			r := map[string]any{"object": m.Live()}
			if err != nil {
				r["error"] = err.Error()
			}
			b, _ := json.Marshal(r)
			results = append(results, json.RawMessage(b))
		}
		b, _ := json.Marshal(results)
		fmt.Fprintln(out, string(b))
	}
}
