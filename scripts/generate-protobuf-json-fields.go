// Reads upstream Go struct tags to describe Kubernetes Protobuf JSON encoding.
package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strconv"
	"strings"
)

type source struct {
	Directory string
	Package   string
}

type field struct {
	Name      string `json:"name"`
	OmitEmpty bool   `json:"omitEmpty,omitempty"`
	Pointer   bool   `json:"pointer,omitempty"`
	Inline    bool   `json:"inline,omitempty"`
}

func main() {
	var sources []source
	if err := json.NewDecoder(os.Stdin).Decode(&sources); err != nil {
		panic(err)
	}
	result := map[string]map[string]field{}
	for _, source := range sources {
		packages, err := parser.ParseDir(token.NewFileSet(), source.Directory, func(info os.FileInfo) bool {
			return !strings.HasSuffix(info.Name(), "_test.go") && !strings.HasSuffix(info.Name(), ".pb.go")
		}, 0)
		if err != nil {
			panic(err)
		}
		for _, pkg := range packages {
			for _, file := range pkg.Files {
				for _, declaration := range file.Decls {
					group, ok := declaration.(*ast.GenDecl)
					if !ok || group.Tok != token.TYPE {
						continue
					}
					for _, spec := range group.Specs {
						typeSpec, ok := spec.(*ast.TypeSpec)
						if !ok {
							continue
						}
						structure, ok := typeSpec.Type.(*ast.StructType)
						if !ok {
							continue
						}
						fields := map[string]field{}
						for _, member := range structure.Fields.List {
							if member.Tag == nil {
								continue
							}
							tag, err := strconv.Unquote(member.Tag.Value)
							if err != nil {
								panic(err)
							}
							tags := reflect.StructTag(tag)
							proto := tags.Get("protobuf")
							if proto == "" {
								continue
							}
							protoName := ""
							for _, option := range strings.Split(proto, ",") {
								if strings.HasPrefix(option, "name=") {
									protoName = strings.TrimPrefix(option, "name=")
								}
							}
							if protoName == "" && len(member.Names) == 0 && proto != "-" {
								if embedded, ok := member.Type.(*ast.Ident); ok && embedded.Name != "" {
									protoName = strings.ToLower(embedded.Name[:1]) + embedded.Name[1:]
								}
							}
							if protoName == "" {
								continue
							}
							parts := strings.Split(tags.Get("json"), ",")
							name := parts[0]
							if name == "-" {
								continue
							}
							inline := name == "" && len(member.Names) == 0
							if name == "" && !inline && len(member.Names) > 0 {
								name = member.Names[0].Name
							}
							_, pointer := member.Type.(*ast.StarExpr)
							omit := false
							for _, option := range parts[1:] {
								if option == "omitempty" {
									omit = true
								}
							}
							fields[protoName] = field{Name: name, OmitEmpty: omit, Pointer: pointer, Inline: inline}
						}
						if len(fields) > 0 {
							result[source.Package+"."+typeSpec.Name.Name] = fields
						}
					}
				}
			}
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}
