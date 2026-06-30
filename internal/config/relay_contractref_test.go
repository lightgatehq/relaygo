package config

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// TestContractRefUnmarshalStringAndObject proves both entry forms parse: a plain
// scalar string stays an unpinned ref (back-compat), an object carries its pin,
// and MinDeployLedgerPin returns the smallest positive pin across both lists.
func TestContractRefUnmarshalStringAndObject(t *testing.T) {
	const doc = `
enabled: true
contract_ids:
  - CPLAINPOOL
  - id: CPINNEDPOOL
    deploy_ledger_pin: 3294000
oracle_contracts:
  - id: CPINNEDORACLE
    deploy_ledger_pin: 3300000
  - CPLAINORACLE
`
	var b RelayBlendConfig
	if err := yaml.Unmarshal([]byte(doc), &b); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if got := b.ContractIDs[0]; got != (ContractRef{ID: "CPLAINPOOL"}) {
		t.Fatalf("plain string entry: got %+v, want unpinned CPLAINPOOL", got)
	}
	if got := b.ContractIDs[1]; got != (ContractRef{ID: "CPINNEDPOOL", DeployLedgerPin: 3294000}) {
		t.Fatalf("object entry: got %+v", got)
	}
	if got := b.OracleContracts[0]; got != (ContractRef{ID: "CPINNEDORACLE", DeployLedgerPin: 3300000}) {
		t.Fatalf("object oracle entry: got %+v", got)
	}
	if got := b.OracleContracts[1]; got != (ContractRef{ID: "CPLAINORACLE"}) {
		t.Fatalf("plain oracle entry: got %+v, want unpinned CPLAINORACLE", got)
	}

	// Smallest positive pin across BOTH lists (3294000 < 3300000).
	if got := b.MinDeployLedgerPin(); got != 3294000 {
		t.Fatalf("MinDeployLedgerPin = %d, want 3294000", got)
	}
}

// TestContractRefUnmarshalBackCompatAllStrings pins the back-compat guarantee: a
// pre-pin config where every entry is a plain string still loads, every entry is
// unpinned, and MinDeployLedgerPin is 0 (no floor derived).
func TestContractRefUnmarshalBackCompatAllStrings(t *testing.T) {
	const doc = `
contract_ids:
  - CA
  - CB
oracle_contracts:
  - CO
`
	var b RelayBlendConfig
	if err := yaml.Unmarshal([]byte(doc), &b); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(b.ContractIDs) != 2 || len(b.OracleContracts) != 1 {
		t.Fatalf("lengths: contract_ids=%d oracle_contracts=%d", len(b.ContractIDs), len(b.OracleContracts))
	}
	for _, ref := range append(append([]ContractRef{}, b.ContractIDs...), b.OracleContracts...) {
		if ref.ID == "" || ref.DeployLedgerPin != 0 {
			t.Fatalf("string entry not unpinned: %+v", ref)
		}
	}
	if got := b.MinDeployLedgerPin(); got != 0 {
		t.Fatalf("MinDeployLedgerPin with no pins = %d, want 0", got)
	}
}

// TestContractRefsHelper covers the construction helper used by tests and the
// conformance harness.
func TestContractRefsHelper(t *testing.T) {
	refs := ContractRefs("X", "Y")
	if len(refs) != 2 || refs[0] != (ContractRef{ID: "X"}) || refs[1] != (ContractRef{ID: "Y"}) {
		t.Fatalf("ContractRefs: got %+v", refs)
	}
	if got := ContractRefs(); len(got) != 0 {
		t.Fatalf("ContractRefs() empty: got %+v", got)
	}
}
