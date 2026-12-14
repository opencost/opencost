package config

import (
	"sync"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/storage"
)

//--------------------------------------------------------------------------
//  ConfigFileManager
//--------------------------------------------------------------------------

// ConfigFileManager is a fascade for a central API used to create and watch
// config files.
type ConfigFileManager struct {
	lock  sync.Mutex
	store storage.Storage
	files map[string]*ConfigFile
}

// NewConfigFileManager creates a new backing storage and configuration file manager. With a nil
// configStore, files are addressed by absolute path and writes are confined to the config
// directory (CONFIG_PATH).
func NewConfigFileManager(configStore storage.Storage) *ConfigFileManager {
	if configStore == nil {
		// Configuration files can carry cloud credentials (custom pricing service keys, client secrets), so they
		// are written readable by their owner only.
		configStore = storage.NewPrivateFileStorageWithin("/", coreenv.GetConfigPath())
	}

	return &ConfigFileManager{
		store: configStore,
		files: make(map[string]*ConfigFile),
	}
}

// ConfigFileAt returns an existing configuration file for the provided path if it exists. Otherwise,
// a new instance is created and returned. Note that the path does not have to exist in order for the
// instance to be created. It can exist as a potential file path on the storage, and be written to
// later
func (cfm *ConfigFileManager) ConfigFileAt(path string) *ConfigFile {
	cfm.lock.Lock()
	defer cfm.lock.Unlock()
	if cf, ok := cfm.files[path]; ok {
		return cf
	}

	cf := NewConfigFile(cfm.store, path)
	cfm.files[path] = cf
	return cf
}
