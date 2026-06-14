package blendstate

import (
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func scValJSONRaw(v xdr.ScVal) json.RawMessage {
	b, err := json.Marshal(scValJSON(v))
	if err != nil {
		return []byte(`{"type":"unknown"}`)
	}
	return b
}

func sanitizeJSONText(s string) string {
	if strings.IndexByte(s, 0) < 0 {
		return s
	}
	return strings.ReplaceAll(s, "\x00", "")
}

func scValJSON(v xdr.ScVal) map[string]any {
	out := map[string]any{
		"type":   v.Type.String(),
		"string": sanitizeJSONText(v.String()),
	}
	switch v.Type {
	case xdr.ScValTypeScvBool:
		if v.B != nil {
			out["value"] = *v.B
		}
	case xdr.ScValTypeScvU32:
		if v.U32 != nil {
			out["value"] = uint32(*v.U32)
		}
	case xdr.ScValTypeScvI32:
		if v.I32 != nil {
			out["value"] = int32(*v.I32)
		}
	case xdr.ScValTypeScvU64:
		if v.U64 != nil {
			out["value"] = uint64(*v.U64)
		}
	case xdr.ScValTypeScvI64:
		if v.I64 != nil {
			out["value"] = int64(*v.I64)
		}
	case xdr.ScValTypeScvTimepoint:
		if v.Timepoint != nil {
			out["value"] = uint64(*v.Timepoint)
		}
	case xdr.ScValTypeScvDuration:
		if v.Duration != nil {
			out["value"] = uint64(*v.Duration)
		}
	case xdr.ScValTypeScvU128:
		if v.U128 != nil {
			out["value"] = u128String(*v.U128)
		}
	case xdr.ScValTypeScvI128:
		if v.I128 != nil {
			out["value"] = i128String(*v.I128)
		}
	case xdr.ScValTypeScvString:
		if v.Str != nil {
			out["value"] = sanitizeJSONText(string(*v.Str))
		}
	case xdr.ScValTypeScvSymbol:
		if v.Sym != nil {
			out["value"] = sanitizeJSONText(string(*v.Sym))
		}
	case xdr.ScValTypeScvBytes:
		if v.Bytes != nil {
			out["value"] = hex.EncodeToString(*v.Bytes)
		}
	case xdr.ScValTypeScvAddress:
		if v.Address != nil {
			if s, err := v.Address.String(); err == nil {
				out["address"] = s
			}
		}
	case xdr.ScValTypeScvVec:
		vec, ok := v.GetVec()
		if ok && vec != nil {
			items := make([]any, 0, len(*vec))
			for _, item := range *vec {
				items = append(items, scValJSON(item))
			}
			out["items"] = items
		}
	case xdr.ScValTypeScvMap:
		m, ok := v.GetMap()
		if ok && m != nil {
			entries := make([]any, 0, len(*m))
			for _, entry := range *m {
				entries = append(entries, map[string]any{
					"key":   scValJSON(entry.Key),
					"value": scValJSON(entry.Val),
				})
			}
			out["entries"] = entries
		}
	case xdr.ScValTypeScvContractInstance:
		inst, ok := v.GetInstance()
		if ok {
			out["executable_type"] = inst.Executable.Type.String()
			if h, ok := inst.Executable.GetWasmHash(); ok {
				out["wasm_hash"] = hex.EncodeToString(h[:])
			}
		}
	}
	return out
}
