// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/neopen/neoflow/internal/definition"
)

// validateDefinition 校验 YAML 文件并输出结构化 JSON；失败时返回错误使进程以非零码退出。
func validateDefinition(out io.Writer, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: neoflow validate <file>")
	}
	data, err := os.ReadFile(args[0]) // #nosec G703 -- CLI intentionally reads the operator-supplied path.
	if err != nil {
		return fmt.Errorf("read definition: %w", err)
	}

	report := definition.Validate(data)
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	if !report.Valid {
		return errors.New("definition is invalid")
	}
	return nil
}
