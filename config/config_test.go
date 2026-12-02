package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadGOCFLConfig_Default(t *testing.T) {
	// Loading with empty filename should return default embedded config when no default file exists on disk
	conf, err := LoadGOCFLConfig("")
	require.NoError(t, err)
	require.NotNil(t, conf)
	require.Equal(t, "content", conf.DefaultArea)
}

func TestLoadGOCFLConfig_Internal(t *testing.T) {
	conf, err := LoadGOCFLConfig("internal")
	require.NoError(t, err)
	require.NotNil(t, conf)
	require.Equal(t, "content", conf.DefaultArea)
}

func TestLoadGOCFLConfig_NonExistent(t *testing.T) {
	conf, err := LoadGOCFLConfig("non_existent_config_file_12345.toml")
	require.Error(t, err)
	require.Nil(t, conf)
}
