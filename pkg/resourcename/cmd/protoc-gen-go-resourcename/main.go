package main

import (
	"os"

	"github.com/go-kratos/kratos-layout/pkg/resourcename"
	"google.golang.org/protobuf/compiler/protogen"
)

func main() {
	protogen.Options{}.Run(func(p *protogen.Plugin) error {
		return resourcename.Generate(p, os.Stderr)
	})
}
