package wire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeBatchRejectsNegativeLimit(t *testing.T) {
	encoded := EncodeBatch([]BatchMessage{
		{Instance: "inst-1", Expires: 12345, Data: []byte("hello")},
	})

	_, err := DecodeBatch(encoded, -1)
	require.Error(t, err)
}
