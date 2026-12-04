package aerospike

import (
	"context"
	"encoding/json"
	"fmt"

	as "github.com/aerospike/aerospike-client-go"
	"github.com/viant/sqlx/io/read/cache"
)

// Older readers classify this marker as incomplete.
const populationPrefix = "groups:"

type indexedPopulation map[string]bool

func newIndexPopulation(column string, options []any) (indexedPopulation, error) {
	var result indexedPopulation
	for _, option := range options {
		p, ok := option.(*cache.IndexPopulation)
		if !ok {
			continue
		}
		if column == "" || p == nil || result != nil {
			return nil, fmt.Errorf("indexed population requires one declaration and a scalar index")
		}
		result = make(indexedPopulation, len(p.Values))
		for _, value := range p.Values {
			key, err := json.Marshal(value)
			if err != nil {
				return nil, fmt.Errorf("encode indexed population key: %w", err)
			}
			if string(key) == "null" {
				return nil, fmt.Errorf("indexed population cannot contain a null key")
			}
			result[string(key)] = false
		}
	}
	return result, nil
}

func (p indexedPopulation) seen(value any) error {
	key, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, ok := p[string(key)]; !ok {
		return fmt.Errorf("indexed fill returned a group outside its declared population")
	}
	p[string(key)] = true
	return nil
}

func (p indexedPopulation) writeEmpty(ctx context.Context, c *Cache, column, url string) (int, error) {
	written := 0
	for encoded, present := range p {
		if present {
			continue
		}
		if err := ctx.Err(); err != nil {
			return written, err
		}
		key, err := c.key(c.columnValueURL(column, []byte(encoded), url))
		if err != nil {
			return written, err
		}
		if err := c.put(key, as.BinMap{dataBin: ""}); err != nil {
			return written, err
		}
		written++
	}
	return written, nil
}
