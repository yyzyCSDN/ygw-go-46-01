package disttx

import (
	"fmt"

	"dbproxy/internal/model"
)

// Recover reconciles in-doubt transactions after a restart.  Prepared
// transactions are completed according to the durable decision log; anything
// still active with no decision is aborted.
func (c *Coordinator) Recover() ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	recovered := make([]string, 0, len(c.participants))
	for _, participant := range c.participants {
		phase := participant.Phase()
		switch phase {
		case model.TxnPrepared:
			decision, ok := c.decision.Decision(c.tx.ID)
			if !ok {
				return nil, fmt.Errorf("disttx: no decision for prepared transaction %s", c.tx.ID)
			}
			if decision == model.TxnCommitted {
				if err := participant.Commit(); err != nil {
					return nil, err
				}
			} else {
				if err := participant.Rollback(); err != nil {
					return nil, err
				}
			}
			recovered = append(recovered, participant.ShardIDName())
		case model.TxnActive:
			if err := participant.Rollback(); err != nil {
				return nil, err
			}
			recovered = append(recovered, participant.ShardIDName())
		}
	}
	if c.tx.Phase != model.TxnCommitted {
		c.tx.Phase = model.TxnAborted
	}
	return recovered, nil
}
