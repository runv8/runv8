//go:build linux && amd64

package wiring

import (
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/settings"
)

func publishConfigCopy(directoryFD int, content []byte) error {
	return settings.PublishCopy(directoryFD, configCopyName, configCopyStagingName, content)
}

func readConfigCopy(directoryFD int, directory string) (configFile, error) {
	file, err := settings.ReadCopy(directoryFD, directory, configCopyName)
	if err != nil {
		return configFile{}, refusedConfigFile(filepath.Join(directory, configCopyName), err)
	}
	return file, nil
}
