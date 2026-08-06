// Command reconcile-positions performs a read-only, full-tuple bidirectional
// census over two immutable exports at one common ledger boundary.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/orion/lightgate-relay/internal/reconciliation"
)

var errResidual = errors.New("position census contains residuals")

func main() {
	err := run(os.Args[1:])
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, err)
	if errors.Is(err, errResidual) {
		os.Exit(2)
	}
	os.Exit(1)
}

func run(args []string) error {
	fs := flag.NewFlagSet("reconcile-positions", flag.ContinueOnError)
	var onChainPath, goldPath, outputPath string
	var failOnResidual bool
	fs.StringVar(&onChainPath, "on-chain", "", "immutable on-chain leg export JSON")
	fs.StringVar(&goldPath, "gold", "", "immutable candidate-gold leg export JSON")
	fs.StringVar(&outputPath, "output", "", "deterministic census report JSON")
	fs.BoolVar(&failOnResidual, "fail-on-residual", true, "exit 2 when any residual or unresolved row exists")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if onChainPath == "" || goldPath == "" || outputPath == "" {
		return errors.New("--on-chain, --gold, and --output are required")
	}
	onChain, err := readInput(onChainPath)
	if err != nil {
		return fmt.Errorf("read on-chain input: %w", err)
	}
	gold, err := readInput(goldPath)
	if err != nil {
		return fmt.Errorf("read gold input: %w", err)
	}
	report, err := reconciliation.Census(onChain, gold)
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := atomicWrite(outputPath, encoded); err != nil {
		return err
	}
	if failOnResidual && report.HasResidual() {
		return errResidual
	}
	return nil
}

func readInput(path string) (reconciliation.Input, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return reconciliation.Input{}, err
	}
	var input reconciliation.Input
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return reconciliation.Input{}, err
	}
	return input, nil
}

func atomicWrite(path string, data []byte) error {
	clean := filepath.Clean(path)
	tmp, err := os.CreateTemp(filepath.Dir(clean), ".position-census-*.tmp")
	if err != nil {
		return fmt.Errorf("create report temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write report: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync report: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close report: %w", err)
	}
	if err := os.Rename(tmpName, clean); err != nil {
		return fmt.Errorf("publish report: %w", err)
	}
	return nil
}
