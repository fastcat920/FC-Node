package cmd

import (
	"fmt"

	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/node"
	"github.com/spf13/cobra"
)

func init() {
	var path string
	check := &cobra.Command{Use: "check", Short: "检查节点配置、面板连接、证书和路由", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		c := conf.New()
		if err := c.LoadFromPath(path); err != nil {
			return err
		}
		if len(c.NodeConfigs) == 0 {
			return fmt.Errorf("配置中没有节点")
		}
		for _, n := range c.NodeConfigs {
			prepared, err := node.Prepare(n, c.LogConfig, func() {}, nil)
			if err != nil {
				return fmt.Errorf("节点 %d 检查失败: %w", n.NodeID, err)
			}
			if err = prepared.ClosePrepared(); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "节点 %d 配置检查通过\n", n.NodeID)
		}
		return nil
	}}
	check.Flags().StringVarP(&path, "config", "c", "", "节点配置文件")
	_ = check.MarkFlagRequired("config")
	command.AddCommand(check)
}
