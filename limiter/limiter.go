package limiter

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/format"
	"github.com/fastcat920/FC-Node/common/rate"
)

var limitLock sync.RWMutex
var limiter map[string]*Limiter

func Init() {
	limiter = map[string]*Limiter{}
}

type Limiter struct {
	mu            sync.Mutex
	UserDeadline  atomic.Int64
	Nodetype      string                    // Node type, e.g. "v2ray", "trojan", "shadowsocks"
	SpeedLimit    int                       // Node speed limit in Mbps
	online        map[string]map[string]int // Reporting only, drained each interval under mu.
	UUIDtoUID     map[string]int            // Key: UUID, value: Uid
	UserLimitInfo *sync.Map                 // Key: TagUUID value: UserLimitInfo
	SpeedLimiter  *sync.Map                 // key: TagUUID, value: *DynamicBucket
}

type UserLimitInfo struct {
	UID               int
	SpeedLimit        int
	DynamicSpeedLimit int
	ExpireTime        int64
}

func AddLimiter(nodetype string, tag string, users []panel.UserInfo) *Limiter {
	l := &Limiter{
		Nodetype:      nodetype,
		online:        make(map[string]map[string]int),
		UserLimitInfo: new(sync.Map),
		SpeedLimiter:  new(sync.Map),
	}
	uuidmap := make(map[string]int)
	for i := range users {
		uuidmap[users[i].Uuid] = users[i].Id
		userLimit := &UserLimitInfo{UID: users[i].Id, SpeedLimit: users[i].SpeedLimit}
		l.UserLimitInfo.Store(format.UserTag(tag, users[i].Uuid), userLimit)
	}
	l.UUIDtoUID = uuidmap
	limitLock.Lock()
	limiter[tag] = l
	limitLock.Unlock()
	return l
}

func GetLimiter(tag string) (info *Limiter, err error) {
	limitLock.RLock()
	info, ok := limiter[tag]
	limitLock.RUnlock()
	if !ok {
		return nil, errors.New("not found")
	}
	return info, nil
}

func DeleteLimiter(tag string) {
	limitLock.Lock()
	delete(limiter, tag)
	limitLock.Unlock()
}

func (l *Limiter) UpdateUser(tag string, added []panel.UserInfo, deleted []panel.UserInfo, modified []panel.UserInfo) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range deleted {
		l.UserLimitInfo.Delete(format.UserTag(tag, deleted[i].Uuid))
		delete(l.online, format.UserTag(tag, deleted[i].Uuid))
		l.SpeedLimiter.Delete(format.UserTag(tag, deleted[i].Uuid))
		delete(l.UUIDtoUID, deleted[i].Uuid)

	}
	for i := range modified {
		if v, ok := l.UserLimitInfo.Load(format.UserTag(tag, modified[i].Uuid)); ok {
			u := v.(*UserLimitInfo)
			u.SpeedLimit = modified[i].SpeedLimit
			l.UserLimitInfo.Store(format.UserTag(tag, modified[i].Uuid), u)
		}
		limit := int64(determineSpeedLimit(l.SpeedLimit, modified[i].SpeedLimit)) * 1000000 / 8
		if limit > 0 {
			if v, ok := l.SpeedLimiter.Load(format.UserTag(tag, modified[i].Uuid)); ok {
				d := v.(*rate.DynamicBucket)
				d.Update(limit)
			} else {
				d := rate.NewDynamicBucket(limit)
				l.SpeedLimiter.Store(format.UserTag(tag, modified[i].Uuid), d)
			}
		} else {
			l.SpeedLimiter.Delete(format.UserTag(tag, modified[i].Uuid))
		}
	}
	for i := range added {
		userLimit := &UserLimitInfo{UID: added[i].Id, SpeedLimit: added[i].SpeedLimit}
		l.UserLimitInfo.Store(format.UserTag(tag, added[i].Uuid), userLimit)
		l.UUIDtoUID[added[i].Uuid] = added[i].Id
	}
}

func (l *Limiter) UpdateDynamicSpeedLimit(tag, uuid string, limit int, expire time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if v, ok := l.UserLimitInfo.Load(format.UserTag(tag, uuid)); ok {
		info := v.(*UserLimitInfo)
		info.DynamicSpeedLimit = limit
		info.ExpireTime = expire.Unix()
	} else {
		return errors.New("not found")
	}
	return nil
}

var (
	ErrUserListStale = errors.New("user list freshness deadline exceeded")
	ErrUserUnknown   = errors.New("user missing from node authorization list")
)

func (l *Limiter) CheckLimit(taguuid, ip string, reportSource bool) (*rate.DynamicBucket, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if deadline := l.UserDeadline.Load(); deadline != 0 && time.Now().UnixNano() >= deadline {
		return nil, ErrUserListStale
	}
	value, ok := l.UserLimitInfo.Load(taguuid)
	if !ok {
		return nil, ErrUserUnknown
	}
	u := value.(*UserLimitInfo)
	if u.ExpireTime != 0 && u.ExpireTime <= time.Now().Unix() {
		u.DynamicSpeedLimit = 0
		u.ExpireTime = 0
		l.SpeedLimiter.Delete(taguuid)
	}
	// A forwarding address may represent many devices or change mid-session.
	// Never use it for admission. Device quotas belong to the device gateway.
	if reportSource || l.Nodetype == "hysteria2" || l.Nodetype == "tuic" {
		if l.online[taguuid] == nil {
			l.online[taguuid] = make(map[string]int)
		}
		l.online[taguuid][strings.TrimPrefix(ip, "::ffff:")] = u.UID
	}
	userLimit := determineSpeedLimit(u.SpeedLimit, u.DynamicSpeedLimit)
	limit := int64(determineSpeedLimit(l.SpeedLimit, userLimit)) * 1000000 / 8
	if limit > 0 {
		if v, ok := l.SpeedLimiter.Load(taguuid); ok {
			return v.(*rate.DynamicBucket), nil
		} else {
			d := rate.NewDynamicBucket(limit)
			l.SpeedLimiter.Store(taguuid, d)
			return d, nil
		}
	} else {
		return nil, nil
	}
}

func (l *Limiter) DrainOnlineUsers() []panel.OnlineUser {
	l.mu.Lock()
	online := l.online
	l.online = make(map[string]map[string]int)
	l.mu.Unlock()
	var users []panel.OnlineUser
	for _, ips := range online {
		for ip, uid := range ips {
			users = append(users, panel.OnlineUser{UID: uid, IP: ip})
		}
	}
	return users
}
