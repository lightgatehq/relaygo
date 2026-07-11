package relay

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/orion/lightgate-relay/internal/models"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func rawContractEventsFromMeta(rawMeta []byte) ([]models.RawContractEvent, error) {
	var lcm xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(rawMeta, &lcm); err != nil {
		return nil, fmt.Errorf("decode LedgerCloseMeta: %w", err)
	}
	return rawContractEventsFromLedgerCloseMeta(lcm)
}

func rawContractEventsFromLedgerCloseMeta(lcm xdr.LedgerCloseMeta) ([]models.RawContractEvent, error) {
	out := make([]models.RawContractEvent, 0, 16)
	for i := 0; i < lcm.CountTransactions(); i++ {
		txHash := lcm.TransactionHash(i)
		hexHash := hex.EncodeToString(txHash[:])
		eventIndex := 0
		for _, event := range contractEventsFromTransactionMeta(lcm.TxApplyProcessing(i)) {
			rawEvent, err := event.MarshalBinary()
			if err != nil {
				return nil, fmt.Errorf("marshal contract event %d in tx %s: %w", eventIndex, hexHash, err)
			}
			out = append(out, models.RawContractEvent{
				TransactionHash: hexHash,
				EventIndex:      eventIndex,
				ContractID:      contractID(event),
				Topic:           eventTopic(event),
				Raw:             rawEvent,
			})
			eventIndex++
		}
	}
	return out, nil
}

func contractEventsFromTransactionMeta(meta xdr.TransactionMeta) []xdr.ContractEvent {
	switch meta.V {
	case 3:
		if meta.V3 != nil && meta.V3.SorobanMeta != nil {
			return meta.V3.SorobanMeta.Events
		}
	case 4:
		if meta.V4 == nil {
			return nil
		}
		var out []xdr.ContractEvent
		for _, op := range meta.V4.Operations {
			out = append(out, op.Events...)
		}
		return out
	}
	return nil
}

func contractID(event xdr.ContractEvent) string {
	if event.ContractId == nil {
		return ""
	}
	id, err := strkey.Encode(strkey.VersionByteContract, event.ContractId[:])
	if err != nil {
		return ""
	}
	return id
}

func eventTopic(event xdr.ContractEvent) string {
	v0, ok := event.Body.GetV0()
	if !ok {
		return event.Type.String()
	}
	readable := make([]string, 0, len(v0.Topics))
	topicsXDR := make([]string, 0, len(v0.Topics))
	for _, topic := range v0.Topics {
		readable = append(readable, topic.String())
		if encoded, err := xdr.MarshalBase64(topic); err == nil {
			topicsXDR = append(topicsXDR, encoded)
		}
	}
	dataXDR, _ := xdr.MarshalBase64(v0.Data)
	payload, err := json.Marshal(map[string]any{
		"type":       event.Type.String(),
		"topics":     readable,
		"topics_xdr": topicsXDR,
		"data":       v0.Data.String(),
		"data_xdr":   dataXDR,
	})
	if err != nil {
		return strings.Join(readable, " ")
	}
	return string(payload)
}
