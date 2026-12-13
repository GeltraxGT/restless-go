package restless

import (
	"encoding/json"
	"reflect"
	"testing"
)

func mustJSON(t *testing.T, s string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestApplyPatch(t *testing.T) {
	cases := []struct{ name, doc, patch, want string }{
		{"set nested", `{"tasks":[{"done":false}],"count":1}`,
			`[{"op":"set","path":["tasks",0,"done"],"value":true},{"op":"set","path":["count"],"value":2}]`,
			`{"tasks":[{"done":true}],"count":2}`},
		{"append via set at len", `{"items":[1,2]}`,
			`[{"op":"set","path":["items",2],"value":3}]`, `{"items":[1,2,3]}`},
		{"root replace", `{"a":1}`, `[{"op":"set","path":[],"value":[1]}]`, `[1]`},
		{"delete key", `{"a":1,"b":2}`, `[{"op":"delete","path":["b"]}]`, `{"a":1}`},
		{"delete array element shifts", `{"items":[1,2,3]}`,
			`[{"op":"delete","path":["items",0]}]`, `{"items":[2,3]}`},
		{"splice insert", `{"items":[1,3]}`,
			`[{"op":"splice","path":["items"],"index":1,"deleteCount":0,"items":[2]}]`,
			`{"items":[1,2,3]}`},
		{"splice clamp deleteCount", `{"items":[1,2]}`,
			`[{"op":"splice","path":["items"],"index":1,"deleteCount":99,"items":[]}]`,
			`{"items":[1]}`},
		{"numeric segment into object coerces", `{"0":"a"}`,
			`[{"op":"set","path":[0],"value":"b"}]`, `{"0":"b"}`},
		{"empty patch", `{"a":1}`, `[]`, `{"a":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var patch []PatchOp
			if err := json.Unmarshal([]byte(tc.patch), &patch); err != nil {
				t.Fatal(err)
			}
			got, err := ApplyPatch(mustJSON(t, tc.doc), patch)
			if err != nil {
				t.Fatal(err)
			}
			if want := mustJSON(t, tc.want); !reflect.DeepEqual(got, want) {
				t.Fatalf("got %v want %v", got, want)
			}
		})
	}
}

func TestApplyPatchPureAndInvalid(t *testing.T) {
	doc := mustJSON(t, `{"items":[1,2]}`)
	var patch []PatchOp
	_ = json.Unmarshal([]byte(`[{"op":"splice","path":["items"],"index":2,"deleteCount":0,"items":[3]}]`), &patch)
	if _, err := ApplyPatch(doc, patch); err != nil {
		t.Fatal(err)
	}
	if got := mustJSON(t, `{"items":[1,2]}`); !reflect.DeepEqual(doc, got) {
		t.Fatalf("input mutated: %v", doc)
	}
	for _, bad := range []string{
		`[{"op":"delete","path":[]}]`,
		`[{"op":"set","path":["items",5],"value":1}]`,
		`[{"op":"set","path":["items","x"],"value":1}]`,
		`[{"op":"set","path":["nope","x"],"value":1}]`,
		`[{"op":"splice","path":["items"],"index":9,"deleteCount":0,"items":[]}]`,
		`[{"op":"bogus","path":[]}]`,
	} {
		var p []PatchOp
		_ = json.Unmarshal([]byte(bad), &p)
		if _, err := ApplyPatch(doc, p); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}
