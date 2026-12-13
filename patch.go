package restless

import (
	"encoding/json"
	"fmt"
)

// PatchOp is one diff operation (SPEC.md: Patch operations).
type PatchOp struct {
	Op          string `json:"op"`
	Path        []any  `json:"path"`
	Value       any    `json:"value,omitempty"`
	Index       *int   `json:"index,omitempty"`
	DeleteCount *int   `json:"deleteCount,omitempty"`
	Items       []any  `json:"items,omitempty"`
}

// ApplyPatch applies patch ops in order and returns the new document.
// It is pure: doc is never mutated. A structurally invalid op returns
// an error; the replica has diverged and must re-subscribe (SPEC.md).
func ApplyPatch(doc any, patch []PatchOp) (any, error) {
	root := deepCopy(doc)
	var err error
	for _, op := range patch {
		root, err = applyOp(root, op)
		if err != nil {
			return nil, err
		}
	}
	return root, nil
}

func applyOp(root any, op PatchOp) (any, error) {
	switch op.Op {
	case "set":
		if len(op.Path) == 0 {
			return deepCopy(op.Value), nil
		}
		parent, err := navigate(root, op.Path[:len(op.Path)-1])
		if err != nil {
			return nil, err
		}
		last := op.Path[len(op.Path)-1]
		switch p := parent.(type) {
		case map[string]any:
			key, err := segKey(last)
			if err != nil {
				return nil, err
			}
			p[key] = deepCopy(op.Value)
			return root, nil
		case []any:
			i, err := segIndex(last)
			if err != nil {
				return nil, err
			}
			if i < 0 || i > len(p) {
				return nil, fmt.Errorf("restless: set index %d out of range %d", i, len(p))
			}
			if i == len(p) { // set at len == append
				return replaceAt(root, op.Path[:len(op.Path)-1], append(p, deepCopy(op.Value)))
			}
			p[i] = deepCopy(op.Value)
			return root, nil
		default:
			return nil, fmt.Errorf("restless: set parent is not a container")
		}
	case "delete":
		if len(op.Path) == 0 {
			return nil, fmt.Errorf("restless: delete of root is invalid")
		}
		parent, err := navigate(root, op.Path[:len(op.Path)-1])
		if err != nil {
			return nil, err
		}
		last := op.Path[len(op.Path)-1]
		switch p := parent.(type) {
		case map[string]any:
			key, err := segKey(last)
			if err != nil {
				return nil, err
			}
			delete(p, key)
			return root, nil
		case []any:
			i, err := segIndex(last)
			if err != nil {
				return nil, err
			}
			if i < 0 || i >= len(p) {
				return nil, fmt.Errorf("restless: delete index %d out of range %d", i, len(p))
			}
			next := make([]any, 0, len(p)-1)
			next = append(next, p[:i]...)
			next = append(next, p[i+1:]...)
			return replaceAt(root, op.Path[:len(op.Path)-1], next)
		default:
			return nil, fmt.Errorf("restless: delete parent is not a container")
		}
	case "splice":
		if op.Index == nil || op.DeleteCount == nil || op.Items == nil {
			return nil, fmt.Errorf("restless: splice requires index, deleteCount, items")
		}
		targetAny, err := navigate(root, op.Path)
		if err != nil {
			return nil, err
		}
		target, ok := targetAny.([]any)
		if !ok {
			return nil, fmt.Errorf("restless: splice target is not an array")
		}
		i, del := *op.Index, *op.DeleteCount
		if i < 0 || i > len(target) || del < 0 {
			return nil, fmt.Errorf("restless: splice index/deleteCount out of range")
		}
		if i+del > len(target) {
			del = len(target) - i // clamped, as JS splice
		}
		next := make([]any, 0, len(target)-del+len(op.Items))
		next = append(next, target[:i]...)
		for _, it := range op.Items {
			next = append(next, deepCopy(it))
		}
		next = append(next, target[i+del:]...)
		return replaceAt(root, op.Path, next)
	default:
		return nil, fmt.Errorf("restless: unknown patch op %q", op.Op)
	}
}

func navigate(root any, path []any) (any, error) {
	cur := root
	for _, seg := range path {
		switch c := cur.(type) {
		case map[string]any:
			key, err := segKey(seg)
			if err != nil {
				return nil, err
			}
			v, ok := c[key]
			if !ok {
				return nil, fmt.Errorf("restless: path segment %q does not exist", key)
			}
			cur = v
		case []any:
			i, err := segIndex(seg)
			if err != nil {
				return nil, err
			}
			if i < 0 || i >= len(c) {
				return nil, fmt.Errorf("restless: path index %d out of range %d", i, len(c))
			}
			cur = c[i]
		default:
			return nil, fmt.Errorf("restless: path traverses a non-container")
		}
	}
	return cur, nil
}

// replaceAt writes value back at path; slices are values in Go, so a
// spliced/deleted/appended array must be stored into its parent.
func replaceAt(root any, path []any, value any) (any, error) {
	if len(path) == 0 {
		return value, nil
	}
	parent, err := navigate(root, path[:len(path)-1])
	if err != nil {
		return nil, err
	}
	last := path[len(path)-1]
	switch p := parent.(type) {
	case map[string]any:
		key, err := segKey(last)
		if err != nil {
			return nil, err
		}
		p[key] = value
	case []any:
		i, err := segIndex(last)
		if err != nil {
			return nil, err
		}
		if i < 0 || i >= len(p) {
			return nil, fmt.Errorf("restless: replace index %d out of range", i)
		}
		p[i] = value
	default:
		return nil, fmt.Errorf("restless: replace parent is not a container")
	}
	return root, nil
}

// segKey: a numeric segment into an object coerces to its string key.
func segKey(seg any) (string, error) {
	switch s := seg.(type) {
	case string:
		return s, nil
	case float64:
		return fmt.Sprintf("%v", int64(s)), nil
	case json.Number:
		return s.String(), nil
	default:
		return "", fmt.Errorf("restless: invalid path segment %T", seg)
	}
}

// segIndex: a string segment into an array is invalid.
func segIndex(seg any) (int, error) {
	switch s := seg.(type) {
	case float64:
		return int(s), nil
	case json.Number:
		n, err := s.Int64()
		return int(n), err
	default:
		return 0, fmt.Errorf("restless: array path segment must be a number, got %T", seg)
	}
}

func deepCopy(v any) any {
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return v
	}
	return out
}
