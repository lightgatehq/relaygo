package blendstate

import (
	"math/big"
	"strconv"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func decodeScValBase64(raw string) (xdr.ScVal, bool) {
	if raw == "" {
		return xdr.ScVal{}, false
	}
	var out xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(raw, &out); err != nil {
		return xdr.ScVal{}, false
	}
	return out, true
}

func scSymbol(v xdr.ScVal) (string, bool) {
	if sym, ok := v.GetSym(); ok {
		return string(sym), true
	}
	if str, ok := v.GetStr(); ok {
		return string(str), true
	}
	return "", false
}

func scAddress(v xdr.ScVal) (string, bool) {
	address, ok := v.GetAddress()
	if !ok {
		return "", false
	}
	encoded, err := address.String()
	if err != nil {
		return "", false
	}
	return encoded, true
}

func scBool(v xdr.ScVal) (bool, bool) {
	return v.GetB()
}

func scInt64(v xdr.ScVal) (int64, bool) {
	switch v.Type {
	case xdr.ScValTypeScvU32:
		value, ok := v.GetU32()
		return int64(value), ok
	case xdr.ScValTypeScvI32:
		value, ok := v.GetI32()
		return int64(value), ok
	case xdr.ScValTypeScvU64:
		value, ok := v.GetU64()
		if !ok || uint64(value) > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(value), true
	case xdr.ScValTypeScvI64:
		value, ok := v.GetI64()
		return int64(value), ok
	case xdr.ScValTypeScvU128:
		value, ok := scIntString(v)
		if !ok {
			return 0, false
		}
		parsed, err := strconv.ParseInt(value, 10, 64)
		return parsed, err == nil
	case xdr.ScValTypeScvI128:
		value, ok := scIntString(v)
		if !ok {
			return 0, false
		}
		parsed, err := strconv.ParseInt(value, 10, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}

func scInt32(v xdr.ScVal) (int32, bool) {
	value, ok := scInt64(v)
	if !ok || value < -2147483648 || value > 2147483647 {
		return 0, false
	}
	return int32(value), true
}

func scIntString(v xdr.ScVal) (string, bool) {
	switch v.Type {
	case xdr.ScValTypeScvU32:
		value, ok := v.GetU32()
		if !ok {
			return "", false
		}
		return strconv.FormatUint(uint64(value), 10), true
	case xdr.ScValTypeScvI32:
		value, ok := v.GetI32()
		if !ok {
			return "", false
		}
		return strconv.FormatInt(int64(value), 10), true
	case xdr.ScValTypeScvU64, xdr.ScValTypeScvTimepoint, xdr.ScValTypeScvDuration:
		var value uint64
		var ok bool
		if v.Type == xdr.ScValTypeScvTimepoint {
			raw, found := v.GetTimepoint()
			value, ok = uint64(raw), found
		} else if v.Type == xdr.ScValTypeScvDuration {
			raw, found := v.GetDuration()
			value, ok = uint64(raw), found
		} else {
			raw, found := v.GetU64()
			value, ok = uint64(raw), found
		}
		if !ok {
			return "", false
		}
		return strconv.FormatUint(value, 10), true
	case xdr.ScValTypeScvI64:
		value, ok := v.GetI64()
		if !ok {
			return "", false
		}
		return strconv.FormatInt(int64(value), 10), true
	case xdr.ScValTypeScvU128:
		value, ok := v.GetU128()
		if !ok {
			return "", false
		}
		return u128String(value), true
	case xdr.ScValTypeScvI128:
		value, ok := v.GetI128()
		if !ok {
			return "", false
		}
		return i128String(value), true
	default:
		return "", false
	}
}

func scMapFields(v xdr.ScVal) map[string]xdr.ScVal {
	raw, ok := v.GetMap()
	if !ok || raw == nil {
		return nil
	}
	out := map[string]xdr.ScVal{}
	for _, entry := range *raw {
		name, ok := scSymbol(entry.Key)
		if !ok {
			continue
		}
		out[name] = entry.Val
	}
	return out
}

func scVariant(v xdr.ScVal) (string, []xdr.ScVal, bool) {
	vec, ok := v.GetVec()
	if !ok || vec == nil || len(*vec) == 0 {
		return "", nil, false
	}
	name, ok := scSymbol((*vec)[0])
	if !ok {
		return "", nil, false
	}
	return name, []xdr.ScVal((*vec)[1:]), true
}

func scVec(v xdr.ScVal) ([]xdr.ScVal, bool) {
	vec, ok := v.GetVec()
	if !ok || vec == nil {
		return nil, false
	}
	return []xdr.ScVal(*vec), true
}

func fieldAddress(fields map[string]xdr.ScVal, name string) (string, bool) {
	if fields == nil {
		return "", false
	}
	return scAddress(fields[name])
}

func fieldIntString(fields map[string]xdr.ScVal, name string) (string, bool) {
	if fields == nil {
		return "", false
	}
	return scIntString(fields[name])
}

func fieldInt32(fields map[string]xdr.ScVal, name string) (int32, bool) {
	if fields == nil {
		return 0, false
	}
	return scInt32(fields[name])
}

func fieldBool(fields map[string]xdr.ScVal, name string) (bool, bool) {
	if fields == nil {
		return false, false
	}
	return scBool(fields[name])
}

func u128String(parts xdr.UInt128Parts) string {
	hi := new(big.Int).SetUint64(uint64(parts.Hi))
	hi.Lsh(hi, 64)
	lo := new(big.Int).SetUint64(uint64(parts.Lo))
	return hi.Add(hi, lo).String()
}

func i128String(parts xdr.Int128Parts) string {
	hi := big.NewInt(int64(parts.Hi))
	hi.Lsh(hi, 64)
	lo := new(big.Int).SetUint64(uint64(parts.Lo))
	return hi.Add(hi, lo).String()
}
