package core

import (
	"fmt"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/fcnv3"
)

func (v *V2Core) AddNode(tag string, info *panel.NodeInfo) error {
	return v.AddNodeWithLimits(tag, info, fcnv3.ConnectionLimits{})
}

func (v *V2Core) AddNodeWithLimits(tag string, info *panel.NodeInfo, limits fcnv3.ConnectionLimits) error {
	if info.Type == "fcn-v3" {
		return v.addFCNV3(tag, info, limits)
	}
	if isFCN(info.Type) {
		return v.addFCN(tag, info)
	}
	inBoundConfig, err := buildInbound(info, tag)
	if err != nil {
		return fmt.Errorf("build inbound error: %s", err)
	}
	err = v.addInbound(inBoundConfig)
	if err != nil {
		return fmt.Errorf("add inbound error: %s", err)
	}
	return nil
}

func (v *V2Core) DelNode(tag string) error {
	if v.delFCNV3(tag) || v.delFCN(tag) {
		return nil
	}
	err := v.removeInbound(tag)
	if err != nil {
		return fmt.Errorf("remove in error: %s", err)
	}
	return nil
}

func ValidateInbound(info *panel.NodeInfo) error {
	if info.Type == "fcn-v3" {
		_, err := fcnV3Certificate(info.Common.CertInfo)
		return err
	}
	if isFCN(info.Type) {
		_, err := fcnCertificateConfig(info.Common.CertInfo)
		return err
	}
	_, err := buildInbound(info, info.Tag)
	return err
}
