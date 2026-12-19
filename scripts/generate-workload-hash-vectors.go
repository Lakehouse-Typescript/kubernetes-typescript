// Copyright 2026 The Kubernetes TypeScript Authors.
// SPDX-License-Identifier: Apache-2.0

// Computes reference hashes using the upstream Go types and hash formatting.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/dump"
)

type vector struct {
	Template       json.RawMessage   `json:"template"`
	Hashes         map[string]string `json:"hashes"`
	Encoded        json.RawMessage   `json:"encoded"`
	Revision       json.RawMessage   `json:"revision"`
	RevisionHashes map[string]string `json:"revisionHashes"`
	WatchHashes    map[string]string `json:"watchHashes"`
}

func main() {
	var vectors []vector
	if err := json.NewDecoder(os.Stdin).Decode(&vectors); err != nil {
		panic(err)
	}
	for i := range vectors {
		var template corev1.PodTemplateSpec
		var compact bytes.Buffer
		if err := json.Compact(&compact, vectors[i].Template); err != nil {
			panic(err)
		}
		if err := json.Unmarshal(compact.Bytes(), &template); err != nil {
			panic(err)
		}
		encoded, err := json.Marshal(template)
		if err != nil {
			panic(err)
		}
		vectors[i].Encoded = encoded
		var templateMap map[string]any
		if err := json.Unmarshal(encoded, &templateMap); err != nil {
			panic(err)
		}
		templateMap["$patch"] = "replace"
		revision, err := json.Marshal(map[string]any{"spec": map[string]any{"template": templateMap}})
		if err != nil {
			panic(err)
		}
		vectors[i].Revision = revision
		vectors[i].RevisionHashes = map[string]string{}
		vectors[i].WatchHashes = map[string]string{}
		var watched corev1.PodTemplateSpec
		if err := json.Unmarshal(encoded, &watched); err != nil {
			panic(err)
		}
		vectors[i].Hashes = map[string]string{}
		for _, count := range []string{"nil", "0", "1"} {
			hash := fnv.New32a()
			fmt.Fprint(hash, dump.ForHash(template))
			if count != "nil" {
				number, _ := strconv.ParseUint(count, 10, 32)
				var bytes [8]byte
				binary.LittleEndian.PutUint32(bytes[:], uint32(number))
				hash.Write(bytes[:])
			}
			vectors[i].Hashes[count] = rand.SafeEncodeString(fmt.Sprint(hash.Sum32()))
			watchHash := fnv.New32a()
			fmt.Fprint(watchHash, dump.ForHash(watched))
			if count != "nil" {
				number, _ := strconv.ParseUint(count, 10, 32)
				var bytes [8]byte
				binary.LittleEndian.PutUint32(bytes[:], uint32(number))
				watchHash.Write(bytes[:])
			}
			vectors[i].WatchHashes[count] = rand.SafeEncodeString(fmt.Sprint(watchHash.Sum32()))
			revisionHash := fnv.New32()
			revisionHash.Write(revision)
			if count != "nil" {
				revisionHash.Write([]byte(count))
			}
			vectors[i].RevisionHashes[count] = rand.SafeEncodeString(fmt.Sprint(revisionHash.Sum32()))
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(vectors); err != nil {
		panic(err)
	}
}
