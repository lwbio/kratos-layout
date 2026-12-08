# protomcp annotations

`v1/annotations.proto` and `LICENSE` are copied unchanged from
https://github.com/lwbio/protomcp/tree/e6cd10a28262fa73e7acfc3bedc4a4fdb8683698.

The runtime and `protoc-gen-mcp` tool use the same revision through the pinned
`github.com/gdsoumya/protomcp` replacement in the root go.mod. Update these files
and that replacement together. The module name and annotation go_package remain
upstream names; do not rewrite the generated imports.
