package cmd

import (
	"bufio"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"emperror.dev/errors"
	"github.com/BurntSushi/toml"
	"github.com/ocfl-archive/filesystem/pkg/writefs"
	"github.com/ocfl-archive/gocfl-cli/internal"
	"github.com/ocfl-archive/gocfl-extensions/pkg/extension/ext_NNNN_thumbnail"
	"github.com/ocfl-archive/gocfl/v3/pkg/ocfl/util"
	"github.com/spf13/cobra"
	"go.ub.unibas.ch/config/pkg/types"
)

var initConfigCmd = &cobra.Command{
	Use:     "initconfig [path to config folder]",
	Aliases: []string{},
	Short:   "store configuration of gocfl in toml format",
	//Long:    "an utterly useless command for testing",
	Example: "gocfl initconfig ~/gocfl",
	Args:    cobra.MaximumNArgs(1),
	RunE:    doInitConfig,
}

func initInitConfig() {
	initConfigCmd.Flags().String("toml", "", "name of toml config file")
	initConfigCmd.Flags().String("extension-folder", "", "folder for extension templates")
	initConfigCmd.Flags().String("script-folder", "", "folder for extension scripts")
	initConfigCmd.Flags().Bool("fullconfig", false, "store all configuration options instead of minimal configuration")
	initConfigCmd.Flags().Bool("extensions", false, "extract extension templates")
	initConfigCmd.Flags().Bool("scripts", false, "extract extension scripts")
}

// doInitConfigConf updates the configuration based on the command line flags for the 'initconfig' command.
func doInitConfigConf(cmd *cobra.Command) error {
	if str := getFlagString(cmd, "toml"); str != "" {
		conf.InitConfig.TOMLFile = str
	}
	if str := getFlagString(cmd, "extension-folder"); str != "" {
		conf.InitConfig.ExtensionFolder = str
	}
	if str := getFlagString(cmd, "script-folder"); str != "" {
		conf.InitConfig.ScriptFolder = str
	}
	if b, ok := getFlagBool(cmd, "fullconfig"); ok {
		conf.InitConfig.FullConfig = b
	}
	if b, ok := getFlagBool(cmd, "extensions"); ok {
		conf.InitConfig.Extensions = b
	}
	if b, ok := getFlagBool(cmd, "scripts"); ok {
		conf.InitConfig.Scripts = b
	}
	return nil
}

func promptConfigFolder(in io.Reader, out io.Writer) (string, error) {
	homeDir, homeErr := os.UserHomeDir()
	homeOption := ""
	if homeErr == nil && homeDir != "" {
		homeOption = filepath.ToSlash(filepath.Join(homeDir, "gocfl"))
	}
	cwd, cwdErr := os.Getwd()
	cwdOption := ""
	if cwdErr == nil && cwd != "" {
		cwdOption = filepath.ToSlash(cwd)
	}

	_, _ = fmt.Fprintln(out, "No config folder specified. Where should the configuration files be saved?")
	if homeOption != "" {
		_, _ = fmt.Fprintf(out, "  1) Home folder: %s\n", homeOption)
	} else {
		_, _ = fmt.Fprintln(out, "  1) Home folder (unavailable)")
	}
	if cwdOption != "" {
		_, _ = fmt.Fprintf(out, "  2) Current folder: %s\n", cwdOption)
	} else {
		_, _ = fmt.Fprintln(out, "  2) Current folder (unavailable)")
	}
	_, _ = fmt.Fprintln(out, "  3) Custom path")
	_, _ = fmt.Fprintln(out, "  4) Cancel")
	_, _ = fmt.Fprint(out, "Select an option [1-4] or enter a path: ")

	reader := bufio.NewReader(in)
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", errors.Wrap(err, "cannot read config folder selection")
	}
	choice := strings.TrimSpace(line)
	if choice == "" {
		return "", errors.New("no config folder specified; provide a path argument: gocfl initconfig <path>")
	}

	switch choice {
	case "1":
		if homeOption == "" {
			return "", errors.New("cannot determine home directory; please specify a path argument: gocfl initconfig <path>")
		}
		return homeOption, nil
	case "2":
		if cwdOption == "" {
			return "", errors.New("cannot determine current directory; please specify a path argument: gocfl initconfig <path>")
		}
		return cwdOption, nil
	case "3":
		_, _ = fmt.Fprint(out, "Enter config folder path: ")
		customLine, err := reader.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return "", errors.Wrap(err, "cannot read custom config folder path")
		}
		customPath := strings.TrimSpace(customLine)
		if customPath == "" {
			return "", errors.New("no config folder path entered; aborting")
		}
		return customPath, nil
	case "4", "q", "Q", "quit", "cancel":
		return "", errors.New("initconfig aborted by user")
	default:
		return choice, nil
	}
}

// doInitConfig is the main function for the 'initconfig' command.
// It stores the current configuration of gocfl in TOML format and optionally extracts extension templates and scripts.
func doInitConfig(cmd *cobra.Command, args []string) error {
	// Update configuration based on flags
	if err := doInitConfigConf(cmd); err != nil {
		return err
	}

	var configFolder string
	var err error
	if len(args) > 0 && args[0] != "" {
		configFolder = args[0]
	} else {
		configFolder = conf.InitConfig.ConfigFolder
	}
	if configFolder == "" {
		configFolder, err = promptConfigFolder(cmd.InOrStdin(), cmd.OutOrStdout())
		if err != nil {
			return err
		}
	}
	configFolder, err = util.Fullpath(configFolder)
	if err != nil {
		logger.Error().Err(err).Msgf("cannot get full path to config folder '%s'", configFolder)
		return errors.Wrapf(err, "cannot get full path to config folder '%s'", configFolder)
	}
	configFolder = filepath.ToSlash(configFolder)
	logger.Info().Msgf("Config Folder: %s", configFolder)

	var scriptFolder = conf.InitConfig.ScriptFolder
	var extensionFolder = conf.InitConfig.ExtensionFolder
	var tomlPath = conf.InitConfig.TOMLFile
	if !filepath.IsAbs(scriptFolder) {
		scriptFolder = filepath.ToSlash(filepath.Join(configFolder, scriptFolder))
	}
	logger.Info().Msgf("Script Folder: %s", scriptFolder)
	if !filepath.IsAbs(extensionFolder) {
		extensionFolder = filepath.ToSlash(filepath.Join(configFolder, extensionFolder))
	}
	logger.Info().Msgf("Extension Folder: %s", extensionFolder)
	if !filepath.IsAbs(tomlPath) {
		tomlPath = filepath.ToSlash(filepath.Join(configFolder, tomlPath))
	}
	logger.Info().Msgf("TOML File: %s", tomlPath)

	//	scripts := []string{}
	newMiniConfig := types.MiniConfig{
		"log.level":      conf.Log.Level,
		"add.user":       conf.Add.User,
		"add.message":    conf.Add.Message,
		"update.user":    conf.Update.User,
		"update.message": conf.Update.Message,
	}

	if conf.InitConfig.Extensions {
		if err := os.MkdirAll(extensionFolder, 0755); err != nil {
			logger.Error().Err(err).Msgf("cannot create extension folder: %s", extensionFolder)
			return errors.Wrapf(err, "cannot create extension folder: %s", extensionFolder)
		}
		extFS, err := writefs.Sub(internal.FS, "extensions")
		if err != nil {
			logger.Error().Err(err).Msg("cannot create subfs for internal:extensions")
			return errors.Wrap(err, "cannot create subfs for internal:extensions")
		}
		if err := fs.WalkDir(extFS, ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return errors.WithStack(err)
			}
			if d.IsDir() {
				return nil
			}
			target := filepath.Join(extensionFolder, path)
			if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
				return errors.Wrapf(err, "cannot create directory: %s", filepath.Dir(target))
			}
			src, err := extFS.Open(path)
			if err != nil {
				return errors.Wrapf(err, "cannot open file: internal:%s", path)
			}
			defer func(src fs.File) {
				err := src.Close()
				if err != nil {
					logger.Error().Err(err).Msgf("cannot close file: internal:%s", path)
				}
			}(src)
			out, err := os.Create(target)
			if err != nil {
				return errors.Wrapf(err, "cannot create file: %s", target)
			}
			defer func(out *os.File) {
				err := out.Close()
				if err != nil {
					logger.Error().Err(err).Msgf("cannot close file: %s", target)
				}
			}(out)
			logger.Info().Msgf("copying extension config: internal:%s -> %s", path, target)
			if _, err := io.Copy(out, src); err != nil {
				return errors.Wrapf(err, "cannot copy file: internal:%s -> %s", path, target)
			}
			return nil
		}); err != nil {
			logger.Error().Err(err).Msg("cannot walk internal:extensions")
			return errors.Wrap(err, "cannot walk internal:extensions")
		}

		if err := conf.Init.StorageRootExtensionFolder.UnmarshalText([]byte(filepath.ToSlash(filepath.Join(extensionFolder, "storageroot")))); err != nil {
			logger.Error().Err(err).Msgf("invalid storagerootextensions '%s' for flag 'storagerootextensions' or 'Init.StorageRootExtensionFolder' config file entry", filepath.ToSlash(filepath.Join(extensionFolder, "storageroot")))
			return errors.Wrapf(err, "invalid storagerootextensions '%s'", filepath.ToSlash(filepath.Join(extensionFolder, "storageroot")))
		}
		newMiniConfig["init.storagerootextensions"] = conf.Init.StorageRootExtensionFolder

		if err := conf.Add.ObjectExtensionFolder.UnmarshalText([]byte(filepath.ToSlash(filepath.Join(extensionFolder, "object")))); err != nil {
			logger.Error().Err(err).Msgf("invalid objectextensions '%s' for flag 'objectextensions' or 'Add.ObjectExtensionFolder' config file entry", filepath.ToSlash(filepath.Join(extensionFolder, "object")))
			return errors.Wrapf(err, "invalid objectextensions '%s'", filepath.ToSlash(filepath.Join(extensionFolder, "object")))
		}
		newMiniConfig["add.objectextensions"] = conf.Add.ObjectExtensionFolder
	}
	thumbConf, thumbMiniconfig, err := ext_NNNN_thumbnail.InitConfig(conf.Thumbnail, scriptFolder, logger.Logger())
	if err != nil {
		logger.Error().Err(err).Msg("cannot init thumbnail")
		return errors.Wrap(err, "cannot init thumbnail")
	}
	for k, v := range thumbMiniconfig {
		newMiniConfig["thumbnail."+k] = v
	}

	conf.Thumbnail = thumbConf
	if err := os.MkdirAll(filepath.Dir(tomlPath), 0755); err != nil {
		logger.Error().Err(err).Msgf("cannot create thumbnail directory: %s", filepath.Dir(tomlPath))
		return errors.Wrapf(err, "cannot create thumbnail directory: %s", filepath.Dir(tomlPath))
	}
	fp, err := os.Create(tomlPath)
	if err != nil {
		logger.Error().Err(err).Msgf("cannot create config file: %v", err)
		return errors.Wrapf(err, "cannot create config file: %s", tomlPath)
	}
	defer func(fp *os.File) {
		err := fp.Close()
		if err != nil {
			logger.Error().Msgf("cannot close config file: %v", err)
		}
	}(fp)
	maps.Copy(miniConfig, newMiniConfig)
	var buf []byte
	if conf.InitConfig.FullConfig {
		buf, err = toml.Marshal(conf)
		if err != nil {
			logger.Error().Err(err).Msgf("cannot encode config: %v", err)
			return errors.Wrapf(err, "cannot encode config")
		}
	} else {
		buf, err = toml.Marshal(miniConfig)
		if err != nil {
			logger.Error().Err(err).Msgf("cannot encode config: %v", err)
			return errors.Wrapf(err, "cannot encode config")
		}
	}
	if err := os.WriteFile(tomlPath, buf, 0644); err != nil {
		return errors.Wrapf(err, "cannot write config file: %s", tomlPath)
	}
	return nil
}
