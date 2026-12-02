package config

import (
	"io/fs"
	"os"

	"emperror.dev/errors"
	"github.com/BurntSushi/toml"
	"github.com/je4/utils/v2/pkg/checksum"
	configutil "github.com/je4/utils/v2/pkg/config"
	"github.com/je4/utils/v2/pkg/stashconfig"
	"github.com/ocfl-archive/filesystem/pkg/vfsrw"
	"github.com/ocfl-archive/gocfl-cli/internal"
	"github.com/ocfl-archive/gocfl-extensions/pkg/extension/ext_NNNN_migration"
	"github.com/ocfl-archive/gocfl-extensions/pkg/extension/ext_NNNN_thumbnail"
	"github.com/ocfl-archive/gocfl/v3/pkg/ocfl/util"
	"github.com/ocfl-archive/indexer/v3/pkg/indexer"
	"github.com/rs/zerolog/log"
)

//const DefaultPath = "~/gocfl/gocfl.toml"

var DefaultPath = []string{"~/gocfl/gocfl.toml", "/etc/gocfl.toml", "/opt/gocfl/gocfl.toml"}

type InitConfig struct {
	OCFLVersion                string                   `toml:"ocflversion"`
	StorageRootExtensionFolder configutil.Path          `toml:"storagerootextensions"`
	Digest                     checksum.DigestAlgorithm `toml:"digest"`
}

type AddConfig struct {
	Deduplicate           bool                     `toml:"deduplicate"`
	NoCompress            bool                     `toml:"nocompress"`
	ObjectExtensionFolder configutil.Path          `toml:"objectextensions"`
	User                  *UserConfig              `toml:"user"`
	Digest                checksum.DigestAlgorithm `toml:"digest"`
	Fixity                []string                 `toml:"fixity"`
	Message               string                   `toml:"message"`
}

type UpdateConfig struct {
	Deduplicate bool                     `toml:"deduplicate"`
	NoCompress  bool                     `toml:"nocompress"`
	User        *UserConfig              `toml:"user"`
	Echo        bool                     `toml:"echo"`
	Message     string                   `toml:"message"`
	Digest      checksum.DigestAlgorithm `toml:"digest"`
}

type AESConfig struct {
	Enable       bool                 `toml:"enable"`
	Key          configutil.EnvString `toml:"key"`
	KeepassFile  configutil.Path      `toml:"keepassfile"`
	KeepassEntry configutil.EnvString `toml:"keepassentry"`
	KeepassKey   configutil.EnvString `toml:"keepasskey"`
	IV           configutil.EnvString `toml:"iv"`
}

type DisplayConfig struct {
	Addr        string          `toml:"addr"`
	AddrExt     string          `toml:"addrext"`
	CertFile    configutil.Path `toml:"certfile"`
	KeyFile     configutil.Path `toml:"keyfile"`
	Templates   configutil.Path `toml:"templates"`
	Obfuscate   bool            `toml:"obfuscate"`
	Report      configutil.Path `toml:"report"`
	Id          string          `toml:"id"`
	ReportAreas []string        `toml:"reportareas"`
}
type ExtractConfig struct {
	Manifest   bool            `toml:"manifest"`
	Version    string          `toml:"version"`
	ObjectPath configutil.Path `toml:"objectpath"`
	ObjectID   string          `toml:"objectid"`
	Area       string          `toml:"area"`
}

type ValidateConfig struct {
	ObjectPath configutil.Path `toml:"objectpath"`
	ObjectID   string          `toml:"objectid"`
}

type ExtractMetaConfig struct {
	Version    string          `toml:"version"`
	Format     string          `toml:"format"`
	Output     string          `toml:"output"`
	ObjectPath configutil.Path `toml:"objectpath"`
	ObjectID   string          `toml:"objectid"`
	Obfuscate  bool            `toml:"obfuscate"`
}

type StatConfig struct {
	Info       []string        `toml:"info"`
	ObjectPath configutil.Path `toml:"objectpath"`
	ObjectID   string          `toml:"objectid"`
}

type TestConfig struct {
	FixturePath configutil.Path `toml:"fixturepath"`
	ObjectPath  configutil.Path `toml:"objectpath"`
}

type UserConfig struct {
	Name    string `toml:"name"`
	Address string `toml:"address"`
}

type S3Config struct {
	Endpoint    configutil.EnvString `toml:"endpoint"`
	AccessKeyID configutil.EnvString `toml:"accesskeyid"`
	AccessKey   configutil.EnvString `toml:"accesskey"`
	Region      configutil.EnvString `toml:"region"`
}

type InitConfigConfig struct {
	ConfigFolder    configutil.Path `toml:"configfolder"`
	TOMLFile        configutil.Path `toml:"tomlfile"`
	ExtensionFolder configutil.Path `toml:"extensionfolder"`
	ScriptFolder    configutil.Path `toml:"scriptfolder"`
	FullConfig      bool            `toml:"fullconfig"`
	Extensions      bool            `toml:"extensions"`
	Scripts         bool            `toml:"scripts"`
}

type GOCFLConfig struct {
	LazyExtensionConfig bool                                `toml:"lazyextensionconfig" json:"lazyextensionconfig,omitempty"`
	ErrorTemplate       string                              `toml:"errortemplate"`
	ErrorConfig         string                              `toml:"errorconfig"`
	AccessLog           string                              `toml:"accesslog"`
	Autoconfig          bool                                `toml:"autoconfig"`
	Extension           map[string]map[string]string        `toml:"extension"`
	Indexer             *indexer.IndexerConfig              `toml:"indexer"`
	Thumbnail           *ext_NNNN_thumbnail.ConfigThumbnail `toml:"thumbnail"`
	Migration           ext_NNNN_migration.ConfigMigration  `toml:"migration"`
	AES                 AESConfig                           `toml:"aes"`
	Init                InitConfig                          `toml:"init"`
	Add                 AddConfig                           `toml:"add"`
	Update              UpdateConfig                        `toml:"update"`
	Display             DisplayConfig                       `toml:"display"`
	Extract             ExtractConfig                       `toml:"extract"`
	ExtractMeta         ExtractMetaConfig                   `toml:"extractmeta"`
	Stat                StatConfig                          `toml:"stat"`
	Test                TestConfig                          `toml:"test"`
	Validate            ValidateConfig                      `toml:"validate"`
	InitConfig          InitConfigConfig                    `toml:"initconfig"`
	S3                  S3Config                            `toml:"s3"`
	DefaultArea         string                              `toml:"defaultarea"`
	VFS                 vfsrw.Config                        `toml:"vfs"`
	Log                 stashconfig.Config                  `toml:"log"`
}

func LoadGOCFLConfig(filename string) (*GOCFLConfig, error) {
	var err error
	var conf = &GOCFLConfig{
		Indexer:   indexer.GetDefaultConfig(),
		Thumbnail: &ext_NNNN_thumbnail.ConfigThumbnail{},
	}
	if _, err := toml.Decode(defaultConfig, conf); err != nil {
		return nil, errors.Wrap(err, "error decoding GOCFL default configuration")
	}
	if filename == "" {
		for _, def := range DefaultPath {
			full, err := util.Fullpath(def)
			if err == nil {
				if _, err := os.Stat(full); err == nil {
					filename = full
					break
				}
			}
		}

	}
	if filename == "" {
		return conf, nil
	}
	var configData []byte
	if filename == "internal" {
		configData, err = fs.ReadFile(internal.InternalFS, "default.toml")
	} else {
		filename, err = util.Fullpath(filename)
		if err != nil {
			return nil, errors.Wrapf(err, "error getting fullpath for '%s'", filename)
		}
		configData, err = os.ReadFile(filename)
	}
	if err != nil {
		log.Error().Msgf("error reading configuration file %s", filename)
		return nil, errors.Wrapf(err, "error reading configuration file %s", filename)
	} else {
		if _, err := toml.Decode(string(configData), conf); err != nil {
			return nil, errors.Wrapf(err, "error decoding configuration file %s", filename)
		}
	}
	/*
		if conf.Indexer.Optimize {
			err := indexerutil.OptimizeConfig(conf.Indexer, nil)
			if err != nil {
				return nil, errors.Wrap(err, "error optimizing indexer")
			}
		}
	*/
	return conf, nil
}
