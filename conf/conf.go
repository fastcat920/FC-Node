package conf

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/fastcat920/fcnv3"
	"github.com/spf13/viper"
)

const DefaultNodeRetryCount = 1
const DefaultNodeTimeout = 15

type Conf struct {
	LogConfig   LogConfig    `mapstructure:"Log"`
	NodeConfigs []NodeConfig `mapstructure:"Nodes"`
	PprofPort   int          `mapstructure:"PprofPort"`
}

type LogConfig struct {
	Level  string `mapstructure:"Level"`
	Output string `mapstructure:"Output"`
	Access string `mapstructure:"Access"`
}

type GeoSource struct {
	URL    string
	SHA256 string
}
type GeoConfig struct {
	GeoSite         GeoSource
	GeoIP           GeoSource
	RefreshInterval time.Duration
}
type DNSUpstream struct {
	Address string   `json:"address"`
	Port    uint16   `json:"port"`
	Domains []string `json:"domains"`
	Via     string   `json:"via"`
}
type NodeConfig struct {
	FCNV3            fcnv3.ConnectionLimits
	GeoData          GeoConfig
	DNS              []DNSUpstream
	TrafficDir       string
	MaxUserStaleness time.Duration
	APIHost          string `mapstructure:"ApiHost"`
	NodeID           int    `mapstructure:"NodeID"`
	Key              string `mapstructure:"ApiKey"`
	Timeout          int    `mapstructure:"Timeout"`
	RetryCount       *int   `mapstructure:"RetryCount"`
}

func New() *Conf {
	return &Conf{
		LogConfig: LogConfig{
			Level:  "info",
			Output: "",
			Access: "none",
		},
	}
}

func (p *Conf) LoadFromPath(filePath string) error {
	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open config file error: %s", err)
	}
	defer f.Close()
	v := viper.New()
	v.SetConfigFile(filePath)
	if err := v.ReadInConfig(); err != nil {
		return fmt.Errorf("read config file error: %s", err)
	}
	if v.IsSet("FastCatV2") {
		return fmt.Errorf("FastCat v2 has been retired; configure a supported panel node under Nodes")
	}
	if err := v.Unmarshal(p); err != nil {
		return fmt.Errorf("unmarshal config error: %s", err)
	}
	for i := range p.NodeConfigs {
		n := &p.NodeConfigs[i]
		if _, err := n.FCNV3.WithDefaults(); err != nil {
			return fmt.Errorf("node %d: %w", n.NodeID, err)
		}
		if n.GeoData.RefreshInterval < 0 {
			return fmt.Errorf("negative Geo refresh interval")
		}
		if n.MaxUserStaleness < 0 {
			return fmt.Errorf("negative MaxUserStaleness for node %d", n.NodeID)
		}
		if n.TrafficDir == "" {
			n.TrafficDir = "traffic"
		}
		if !filepath.IsAbs(n.TrafficDir) {
			n.TrafficDir = filepath.Join(filepath.Dir(filePath), n.TrafficDir)
		}
		if p.NodeConfigs[i].RetryCount == nil {
			p.NodeConfigs[i].RetryCount = intPtr(DefaultNodeRetryCount)
		}
	}
	return nil
}

func intPtr(v int) *int {
	return &v
}
