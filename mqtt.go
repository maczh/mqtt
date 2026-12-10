package mqtt

import (
	"crypto/hmac"
	cryptorand "crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/sadlil/gologger"
)

type mqtt struct {
	mu          sync.RWMutex
	configData  []byte
	conf        *koanf.Koanf
	client      paho.Client
	multi       bool
	tags        []string
	connections map[string]*connection
}
type connection struct {
	mu                                                      sync.RWMutex
	reconnectMu                                             sync.Mutex
	Client                                                  paho.Client
	Broker, ClientId, Username, Password                    string
	Topics                                                  []SubTopics
	Aliyun                                                  bool
	AccessKey, SecretKey, Instance, Region, Group, DeviceID string
	AllowedTopics, Actions, Token                           string
	TokenExpired                                            time.Duration
	TokenExpiresAt                                          time.Time
}
type SubTopics struct {
	Topic       string
	Qos         byte
	HandlerFunc *paho.MessageHandler
}

var MQTT = &mqtt{}
var logger = gologger.GetLogger()

func (m *mqtt) Init(data []byte) {
	conf := koanf.New(".")
	if err := conf.Load(rawbytes.Provider(data), yaml.Parser()); err != nil {
		logger.Error("load config failed, err: " + err.Error())
		return
	}
	m.Close()
	m.mu.Lock()
	m.configData = append([]byte(nil), data...)
	m.conf = conf
	m.multi = conf.Bool("go.data.mqtt.multi")
	m.connections = make(map[string]*connection)
	m.tags = nil
	if m.multi {
		for _, raw := range strings.Split(conf.String("go.data.mqtt.conns"), ",") {
			if tag := strings.TrimSpace(raw); tag != "" {
				m.tags = append(m.tags, tag)
			}
		}
	}
	tags := append([]string(nil), m.tags...)
	multi := m.multi
	m.mu.Unlock()
	if !multi {
		tags = []string{"0"}
	}
	for _, tag := range tags {
		prefix := "go.data.mqtt."
		if multi {
			prefix += tag + "."
		}
		c, err := connectionFromConfig(conf, prefix, multi)
		if err != nil {
			logger.Error("configure mqtt connection failed, tag: " + tag + ", err: " + err.Error())
			continue
		}
		m.initConnectionValue(tag, c)
	}
}
func connectionFromConfig(conf *koanf.Koanf, prefix string, multi bool) (*connection, error) {
	c := &connection{Broker: conf.String(prefix + "broker"), ClientId: conf.String(prefix + "clientId"), Username: conf.String(prefix + "username"), Password: conf.String(prefix + "password"), Topics: make([]SubTopics, 0)}
	if conf.Bool(prefix + "aliyun") {
		c.Aliyun = true
		c.AccessKey = configSecret(conf.String(prefix + "accessKey"))
		c.SecretKey = configSecret(conf.String(prefix + "secretKey"))
		c.Instance = conf.String(prefix + "instance")
		c.Region = conf.String(prefix + "region")
		c.Group = conf.String(prefix + "group")
		c.DeviceID = conf.String(prefix + "deviceId")
		c.AllowedTopics = conf.String(prefix + "allow_topics")
		c.Actions = conf.String(prefix + "actions")
		if c.Actions == "" {
			c.Actions = "R,W"
		}
		minutes := conf.Int(prefix + "token_expired")
		if minutes <= 0 {
			minutes = 60
		}
		c.TokenExpired = time.Duration(minutes) * time.Minute
		if c.DeviceID == "" {
			c.DeviceID = generateRandHexString(6)
		} else if strings.HasSuffix(c.DeviceID, "+") {
			c.DeviceID = strings.TrimSuffix(c.DeviceID, "+") + "_" + generateRandHexString(6)
		}
		c.ClientId = c.Group + "@@@" + c.DeviceID
		c.Username = "Token|" + c.AccessKey + "|" + c.Instance
		if err := c.refreshToken(); err != nil {
			logger.Error("request aliyun mqtt token failed, err: " + err.Error())
			return nil, err
		}
	}
	if multi && !c.Aliyun {
		c.ClientId += "-" + generateRandHexString(4)
	}
	return c, nil
}

func configSecret(value string) string {
	if strings.HasPrefix(value, "${") && strings.HasSuffix(value, "}") {
		return os.Getenv(strings.TrimSuffix(strings.TrimPrefix(value, "${"), "}"))
	}
	return value
}
func (m *mqtt) initConnection(tag, broker, id, user, password string) {
	c := &connection{Broker: broker, ClientId: id + "-" + generateRandHexString(4), Username: user, Password: password, Topics: make([]SubTopics, 0)}
	m.initConnectionValue(tag, c)
}
func (m *mqtt) initConnectionValue(tag string, c *connection) {
	m.mu.Lock()
	if m.connections == nil {
		m.connections = make(map[string]*connection)
	}
	m.connections[tag] = c
	m.mu.Unlock()
	if _, err := c.connect(); err != nil {
		logger.Error("connect mqtt broker failed, tag: " + tag + ", err: " + err.Error())
	}
}
func (c *connection) newClient() paho.Client {
	options := paho.NewClientOptions().SetCleanSession(c.Aliyun).SetAutoReconnect(true).AddBroker(c.Broker).SetClientID(c.ClientId).SetUsername(c.Username).SetPassword(c.Password).SetOnConnectHandler(c.onConnectHandler)
	return paho.NewClient(options)
}
func (c *connection) refreshToken() error {
	if c.AccessKey == "" || c.SecretKey == "" || c.Instance == "" || c.Region == "" {
		return errors.New("aliyun mqtt requires accessKey, secretKey, instance and region")
	}
	nonce := make([]byte, 16)
	if _, err := cryptorand.Read(nonce); err != nil {
		return fmt.Errorf("generate token nonce: %w", err)
	}
	now := time.Now().UTC()
	params := map[string]string{"AccessKeyId": c.AccessKey, "Action": "ApplyToken", "Actions": c.Actions, "ExpireTime": fmt.Sprintf("%d", now.Add(c.TokenExpired).UnixMilli()), "Format": "JSON", "InstanceId": c.Instance, "RegionId": c.Region, "Resources": c.AllowedTopics, "SignatureMethod": "HMAC-SHA1", "SignatureNonce": hex.EncodeToString(nonce), "SignatureVersion": "1.0", "Timestamp": now.Format("2006-01-02T15:04:05Z"), "Version": "2020-04-20"}
	params["Signature"] = signAliyunRequest(params, c.SecretKey)
	query := url.Values{}
	for key, value := range params {
		query.Set(key, value)
	}
	req, err := http.NewRequest(http.MethodPost, "https://onsmqtt."+c.Region+".aliyuncs.com/?"+query.Encode(), nil)
	if err != nil {
		return fmt.Errorf("build ApplyToken request: %w", err)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("request ApplyToken: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read ApplyToken response: %w", err)
	}
	var result struct {
		Token   string
		Code    string
		Message string
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("decode ApplyToken response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || result.Token == "" {
		return fmt.Errorf("ApplyToken failed (HTTP %s, code %s): %s", resp.Status, result.Code, result.Message)
	}
	c.Token = "RW|" + result.Token
	c.Password = c.Token
	c.TokenExpiresAt = now.Add(c.TokenExpired)
	return nil
}
func signAliyunRequest(params map[string]string, secret string) string {
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, aliyunEscape(key)+"="+aliyunEscape(params[key]))
	}
	mac := hmac.New(sha1.New, []byte(secret+"&"))
	_, _ = io.WriteString(mac, "POST&%2F&"+aliyunEscape(strings.Join(pairs, "&")))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
func aliyunEscape(value string) string {
	value = strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
	return strings.ReplaceAll(value, "%7E", "~")
}
func (c *connection) currentClient() paho.Client { c.mu.RLock(); defer c.mu.RUnlock(); return c.Client }
func (c *connection) connect() (paho.Client, error) {
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	c.mu.RLock()
	old := c.Client
	c.mu.RUnlock()
	if old != nil && old.IsConnected() {
		return old, nil
	}
	client := c.newClient()
	token := client.Connect()
	if !token.Wait() {
		return nil, errors.New("mqtt connect did not complete")
	}
	if err := token.Error(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.Client = client
	c.mu.Unlock()
	return client, nil
}
func (c *connection) onConnectHandler(client paho.Client) {
	if client == nil {
		return
	}
	c.mu.RLock()
	topics := append([]SubTopics(nil), c.Topics...)
	c.mu.RUnlock()
	for _, t := range topics {
		if t.HandlerFunc == nil {
			continue
		}
		token := client.Subscribe(t.Topic, t.Qos, safeHandler(*t.HandlerFunc))
		if token.Wait() && token.Error() != nil {
			logger.Error("resubscribe topic failed, topic: " + t.Topic + ", err: " + token.Error().Error())
		}
	}
}
func (c *connection) trackSubscription(topic string, qos byte, handler paho.MessageHandler) {
	if topic == "" || handler == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.Topics {
		if c.Topics[i].Topic == topic {
			h := handler
			c.Topics[i] = SubTopics{topic, qos, &h}
			return
		}
	}
	h := handler
	c.Topics = append(c.Topics, SubTopics{topic, qos, &h})
}
func (c *connection) removeSubscriptions(topics ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(topics) == 0 {
		c.Topics = nil
		return
	}
	wanted := make(map[string]struct{}, len(topics))
	for _, t := range topics {
		wanted[t] = struct{}{}
	}
	kept := c.Topics[:0]
	for _, s := range c.Topics {
		if _, ok := wanted[s.Topic]; !ok {
			kept = append(kept, s)
		}
	}
	c.Topics = kept
}
func (m *mqtt) get(tag string) (*connection, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.connections == nil {
		return nil, errors.New("mqtt is not initialized")
	}
	if !m.multi {
		tag = "0"
	} else if tag == "" {
		return nil, errors.New("tag is required for multi connections")
	}
	c := m.connections[tag]
	if c == nil {
		return nil, errors.New("connection not found for tag: " + tag)
	}
	return c, nil
}
func (m *mqtt) GetConnection(tags ...string) (*connection, error) {
	tag := ""
	if len(tags) > 0 {
		tag = tags[0]
	}
	c, err := m.get(tag)
	if err != nil {
		return nil, err
	}
	_, err = c.connect()
	return c, err
}
func (m *mqtt) Close() {
	m.mu.Lock()
	conns := m.connections
	m.connections = nil
	m.mu.Unlock()
	for _, c := range conns {
		if c == nil {
			continue
		}
		c.mu.RLock()
		client := c.Client
		topics := append([]SubTopics(nil), c.Topics...)
		c.mu.RUnlock()
		if client != nil {
			if len(topics) > 0 {
				names := make([]string, 0, len(topics))
				for _, t := range topics {
					names = append(names, t.Topic)
				}
				client.Unsubscribe(names...)
			}
			client.Disconnect(0)
		}
	}
}
func (m *mqtt) Check() error {
	m.mu.RLock()
	conns := make([]*connection, 0, len(m.connections))
	for _, c := range m.connections {
		conns = append(conns, c)
	}
	m.mu.RUnlock()
	var first error
	for _, c := range conns {
		if c.Aliyun && (c.TokenExpiresAt.IsZero() || time.Until(c.TokenExpiresAt) <= 5*time.Minute) {
			c.reconnectMu.Lock()
			c.mu.RLock()
			old := c.Client
			c.mu.RUnlock()
			if old != nil {
				old.Disconnect(250)
			}
			if err := c.refreshToken(); err != nil {
				if first == nil {
					first = err
				}
				c.reconnectMu.Unlock()
				continue
			}
			c.mu.Lock()
			c.Client = nil
			c.mu.Unlock()
			c.reconnectMu.Unlock()
		}
		if _, err := c.connect(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
func safeHandler(handler paho.MessageHandler) paho.MessageHandler {
	return func(client paho.Client, msg paho.Message) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("mqtt message handler panic: " + fmt.Sprint(r))
			}
		}()
		if handler != nil {
			handler(client, msg)
		}
	}
}
func (m *mqtt) Subscribe(tag, topic string, qos byte, handler paho.MessageHandler) error {
	c, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if topic == "" || handler == nil {
		return errors.New("topic and handler are required")
	}
	client := c.currentClient()
	if client == nil {
		return errors.New("mqtt client is unavailable")
	}
	token := client.Subscribe(topic, qos, safeHandler(handler))
	if !token.Wait() {
		return errors.New("mqtt subscribe did not complete")
	}
	if err := token.Error(); err != nil {
		return err
	}
	c.trackSubscription(topic, qos, handler)
	return nil
}
func (m *mqtt) SubscribeMultiple(tag string, filters map[string]byte, callback paho.MessageHandler) error {
	c, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if len(filters) == 0 || callback == nil {
		return errors.New("filters and callback are required")
	}
	client := c.currentClient()
	if client == nil {
		return errors.New("mqtt client is unavailable")
	}
	token := client.SubscribeMultiple(filters, safeHandler(callback))
	if !token.Wait() {
		return errors.New("mqtt subscribe did not complete")
	}
	if err := token.Error(); err != nil {
		return err
	}
	for topic, qos := range filters {
		c.trackSubscription(topic, qos, callback)
	}
	return nil
}
func (m *mqtt) Publish(tag, topic string, qos byte, retained bool, payload interface{}) error {
	c, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if topic == "" {
		return errors.New("topic is required")
	}
	client := c.currentClient()
	if client == nil {
		return errors.New("mqtt client is unavailable")
	}
	token := client.Publish(topic, qos, retained, payload)
	if !token.Wait() {
		return errors.New("mqtt publish did not complete")
	}
	return token.Error()
}
func (m *mqtt) UnSubscribe(tag string, topics ...string) error {
	c, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	if len(topics) == 0 {
		return errors.New("topics are required")
	}
	client := c.currentClient()
	if client == nil {
		return errors.New("mqtt client is unavailable")
	}
	token := client.Unsubscribe(topics...)
	if !token.Wait() {
		return errors.New("mqtt unsubscribe did not complete")
	}
	if err := token.Error(); err != nil {
		return err
	}
	c.removeSubscriptions(topics...)
	return nil
}
func generateRandHexString(sl int) string {
	source := []byte("0123456789abcdef")
	result := make([]byte, sl)
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := range result {
		result[i] = source[r.Intn(len(source))]
	}
	return string(result)
}
