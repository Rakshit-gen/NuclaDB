package gateway

import (
	"strings"

	"github.com/Rakshit-gen/nucladb/internal/engine"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// protoJSON turns a response message into plain JSON values. Unlike
// encoding/json on the generated structs it keeps zero values (a score of
// 0 is an exact match, a count of 0 is an answer), and unlike protojson it
// keeps int64 as a number and writes enums as the short lowercase names
// requests take ("cosine", not "DISTANCE_METRIC_COSINE" or 1).
func protoJSON(m protoreflect.Message) map[string]any {
	out := map[string]any{}
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		v := m.Get(fd)
		switch {
		case fd.IsList():
			l := v.List()
			if l.Len() == 0 && fd.Name() == "values" && m.Descriptor().Name() == "ScoredVector" {
				continue // asked for only with with_vectors
			}
			if l.Len() == 0 && fd.Name() == "groups" {
				continue // only with group_by
			}
			items := make([]any, l.Len())
			for j := range items {
				items[j] = protoValue(fd, l.Get(j))
			}
			out[string(fd.Name())] = items
		case fd.IsMap() && fd.Name() == "named_vectors":
			if v.Map().Len() == 0 {
				continue
			}
			mm := map[string]any{} // name -> plain list, as requests send it
			v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
				mm[k.String()] = protoJSON(mv.Message())["values"]
				return true
			})
			out[string(fd.Name())] = mm
		case fd.IsMap():
			mm := map[string]any{}
			v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
				if fd.Name() == "metadata" && fd.MapValue().Kind() == protoreflect.StringKind {
					mm[k.String()] = engine.JSONValue(mv.String()) // typed values back as JSON types
				} else {
					mm[k.String()] = protoValue(fd.MapValue(), mv)
				}
				return true
			})
			out[string(fd.Name())] = mm
		case !m.Has(fd) && (fd.Name() == "sparse" || fd.Name() == "text"):
			continue // optional; vectors without them read as before
		default:
			out[string(fd.Name())] = protoValue(fd, v)
		}
	}
	return out
}

func protoValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) any {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return protoJSON(v.Message())
	case protoreflect.EnumKind:
		return enumName(fd.Enum(), v.Enum())
	default:
		return v.Interface()
	}
}

// enumName is "cosine" for DISTANCE_METRIC_COSINE: the value's name
// without the prefix every value of its enum shares, lowercased.
func enumName(ed protoreflect.EnumDescriptor, n protoreflect.EnumNumber) string {
	ev := ed.Values().ByNumber(n)
	if ev == nil {
		return ""
	}
	name := string(ev.Name())
	prefix := string(ed.Values().Get(0).Name())
	for i := 1; i < ed.Values().Len(); i++ {
		other := string(ed.Values().Get(i).Name())
		for !strings.HasPrefix(other, prefix) {
			prefix = prefix[:len(prefix)-1]
		}
	}
	if i := strings.LastIndexByte(prefix, '_'); i >= 0 {
		prefix = prefix[:i+1]
	} else {
		prefix = ""
	}
	return strings.ToLower(strings.TrimPrefix(name, prefix))
}
