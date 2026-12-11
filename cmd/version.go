package cmd

import (
	"context"
	"fmt"
	"github.com/fastcat920/FC-Node/internal/manager"
	"os"
	"runtime/debug"

	"github.com/spf13/cobra"
)

var (
	version  = "TempVersion" //use ldflags replace
	codename = "FC-Node"
	intro    = "A V2board backend based on modified xray-core"
)

var versionCommand = cobra.Command{
	Use:   "version",
	Short: "Print version info",
	Args:  cobra.NoArgs,
	RunE: func(_ *cobra.Command, _ []string) error {
		showVersion()
		if versionAll {
			if err := manager.New().Versions(context.Background()); err != nil {
				return err
			}
		}
		return nil
	},
}

var versionAll bool

func init() {
	versionCommand.Flags().BoolVar(&versionAll, "all", false, "查看所有已安装实例版本")
	command.AddCommand(&versionCommand)
}

func showVersion() {
	fmt.Printf("%s %s (%s) \n", codename, version, intro)
	if executable, err := os.Executable(); err == nil {
		fmt.Println("程序路径", executable)
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision", "vcs.time", "vcs.modified":
				fmt.Println(setting.Key, setting.Value)
			}
		}
	}
}
