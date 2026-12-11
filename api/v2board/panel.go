package panel

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/go-resty/resty/v2"
	"github.com/fastcat920/FC-Node/conf"
)

// Panel is the interface for different panel's api.

type Client struct {
	trafficClient    *resty.Client
	client           *resty.Client
	APIHost          string
	Token            string
	NodeId           int
	nodeEtag         string
	userEtag         string
	responseBodyHash string
	UserList         *UserListBody
	AliveMap         *AliveMap
}

func New(c *conf.NodeConfig) (*Client, error) {
	retryCount := conf.DefaultNodeRetryCount
	if c.RetryCount != nil {
		retryCount = *c.RetryCount
	}
	client := newHTTPClient(c)
	client.SetRetryCount(retryCount)
	traffic := newHTTPClient(c)
	traffic.GetClient().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.OnError(func(req *resty.Request, err error) {
		var v *resty.ResponseError
		if errors.As(err, &v) {
			// v.Response contains the last response from the server
			// v.Err contains the original error
			logrus.Error(v.Err)
		}
	})
	return &Client{
		client: client, trafficClient: traffic,
		Token:    c.Key,
		APIHost:  c.APIHost,
		NodeId:   c.NodeID,
		UserList: &UserListBody{},
		AliveMap: &AliveMap{},
	}, nil
}

func newHTTPClient(c *conf.NodeConfig) *resty.Client {
	client := resty.New()
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = conf.DefaultNodeTimeout
	}
	client.SetTimeout(time.Duration(timeout) * time.Second)
	client.SetHeader("User-Agent", fmt.Sprintf("FC-Node go-resty/%s (https://github.com/go-resty/resty)", resty.Version))
	client.SetBaseURL(c.APIHost)
	// set params
	client.SetQueryParams(map[string]string{
		"node_type": "v2node",
		"node_id":   strconv.Itoa(c.NodeID),
		"token":     c.Key,
	})
	return client
}
