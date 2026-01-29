// Package indexmap handles NSE Index name to token mapping
package indexmap

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
)

// IndexMapper maps index names to tokens
type IndexMapper struct {
	nameToToken map[string]uint32
	tokenToName map[uint32]string
	mu          sync.RWMutex
}

// globalMapper is the singleton instance
var globalMapper *IndexMapper
var once sync.Once

// GetMapper returns the global IndexMapper instance
func GetMapper() *IndexMapper {
	once.Do(func() {
		globalMapper = &IndexMapper{
			nameToToken: make(map[string]uint32),
			tokenToName: make(map[uint32]string),
		}
	})
	return globalMapper
}

// LoadFromCSV loads the index mapping from a CSV file
// Expected format: id,index_name,token,created_at
func (m *IndexMapper) LoadFromCSV(filepath string) error {
	file, err := os.Open(filepath)
	if err != nil {
		return fmt.Errorf("failed to open index master file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(bufio.NewReader(file))

	// Read header
	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("failed to read header: %w", err)
	}

	// Find column indices
	nameIdx := -1
	tokenIdx := -1
	for i, col := range header {
		colLower := strings.ToLower(strings.TrimSpace(col))
		if colLower == "index_name" {
			nameIdx = i
		} else if colLower == "token" {
			tokenIdx = i
		}
	}

	if nameIdx == -1 || tokenIdx == -1 {
		return fmt.Errorf("required columns 'index_name' and 'token' not found in CSV")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	count := 0
	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}

		if len(record) <= nameIdx || len(record) <= tokenIdx {
			continue
		}

		name := strings.TrimSpace(record[nameIdx])
		tokenStr := strings.TrimSpace(record[tokenIdx])

		token, err := strconv.ParseUint(tokenStr, 10, 32)
		if err != nil {
			continue
		}

		// Store mappings (case-insensitive for name lookup)
		normalizedName := strings.ToLower(name)
		m.nameToToken[normalizedName] = uint32(token)
		m.nameToToken[name] = uint32(token) // Also store original case
		m.tokenToName[uint32(token)] = name
		count++
	}

	log.Printf("✅ Loaded %d NSE index mappings from %s", count, filepath)
	return nil
}

// GetTokenByName returns the token for a given index name
func (m *IndexMapper) GetTokenByName(name string) (uint32, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Try exact match first
	if token, ok := m.nameToToken[name]; ok {
		return token, true
	}

	// Try case-insensitive match
	normalizedName := strings.ToLower(strings.TrimSpace(name))
	token, ok := m.nameToToken[normalizedName]
	return token, ok
}

// GetNameByToken returns the index name for a given token
func (m *IndexMapper) GetNameByToken(token uint32) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	name, ok := m.tokenToName[token]
	return name, ok
}

// Count returns the number of mappings loaded
func (m *IndexMapper) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.tokenToName)
}

// GetAllMappings returns all token to name mappings
func (m *IndexMapper) GetAllMappings() map[uint32]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[uint32]string, len(m.tokenToName))
	for token, name := range m.tokenToName {
		result[token] = name
	}
	return result
}
