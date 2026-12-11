package cmd

import (
	"github.com/fastcat920/FC-Node/internal/manager"
	log "github.com/sirupsen/logrus"
	"os"

	"github.com/spf13/cobra"
)

var command = &cobra.Command{
	Use: "fc-node",
}

func Run() {
	manager.New().Register(command, version)
	err := command.Execute()
	if err != nil {
		log.WithField("err", err).Error("Execute command failed")
		os.Exit(1)
	}
}
