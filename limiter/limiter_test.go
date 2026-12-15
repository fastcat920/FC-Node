package limiter

import (
	"fmt"
	"sync"
	"testing"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/format"
)

func TestForwardedSourcesOnlyAffectReporting(t *testing.T) {
	Init()
	user := panel.UserInfo{Id: 42, Uuid: "account", DeviceLimit: 1, SpeedLimit: 8}
	l := AddLimiter("fcn-v3", "hk", []panel.UserInfo{user})
	key := format.UserTag("hk", user.Uuid)
	for round := 0; round < 2; round++ {
		for _, ip := range []string{"192.0.2.1", "::ffff:192.0.2.1", "192.0.2.2", "2001:db8::1"} {
			bucket, err := l.CheckLimit(key, ip, true)
			if err != nil || bucket == nil || bucket.Get().Capacity() != 1000000 {
				t.Fatalf("source %s: bucket=%v, err=%v", ip, bucket, err)
			}
		}
		users := l.DrainOnlineUsers()
		if len(users) != 3 || len(l.DrainOnlineUsers()) != 0 {
			t.Fatalf("unexpected online report: %v", users)
		}
		for _, u := range users {
			if u.UID != 42 {
				t.Fatalf("unexpected UID %d", u.UID)
			}
		}
	}
	l.UpdateUser("hk", nil, []panel.UserInfo{user}, nil)
	if _, err := l.CheckLimit(key, "192.0.2.1", true); err != ErrUserUnknown {
		t.Fatalf("removed user: %v", err)
	}
	if len(l.DrainOnlineUsers()) != 0 {
		t.Fatal("reported rejected user")
	}
}

func TestExpiredTemporaryRateKeepsUserAndNodeLimit(t *testing.T) {
	Init()
	l := AddLimiter("fcn-v3", "hk", []panel.UserInfo{{Id: 1, Uuid: "account"}})
	l.SpeedLimit = 4
	if err := l.UpdateDynamicSpeedLimit("hk", "account", 1, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		bucket, err := l.CheckLimit(format.UserTag("hk", "account"), "192.0.2.1", false)
		if err != nil || bucket == nil || bucket.Get().Capacity() != 500000 {
			t.Fatalf("node rate not preserved: %v, %v", bucket, err)
		}
	}
}

func TestConcurrentOnlineReport(t *testing.T) {
	Init()
	l := AddLimiter("fcn-v3", "hk", []panel.UserInfo{{Id: 42, Uuid: "account", DeviceLimit: 1}})
	key := format.UserTag("hk", "account")
	var writers sync.WaitGroup
	for i := 1; i <= 64; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			if _, err := l.CheckLimit(key, fmt.Sprintf("192.0.2.%d", i), true); err != nil {
				t.Error(err)
			}
		}()
	}
	first := l.DrainOnlineUsers()
	writers.Wait()
	if got := len(first) + len(l.DrainOnlineUsers()); got != 64 {
		t.Fatalf("reported %d of 64 sources", got)
	}
}
