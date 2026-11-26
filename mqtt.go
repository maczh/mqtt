package mqtt

import (
	"errors"
	"fmt"
	"math/rand"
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
	mu                                   sync.RWMutex
	reconnectMu                          sync.Mutex
	Client                               paho.Client
	Broker, ClientId, Username, Password string
	Topics                               []SubTopics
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
	if multi {
		for _, tag := range tags {
			m.initConnection(tag, conf.String("go.data.mqtt."+tag+".broker"), conf.String("go.data.mqtt."+tag+".clientId"), conf.String("go.data.mqtt."+tag+".username"), conf.String("go.data.mqtt."+tag+".password"))
		}
	} else {
		m.initConnection("0", conf.String("go.data.mqtt.broker"), conf.String("go.data.mqtt.clientId"), conf.String("go.data.mqtt.username"), conf.String("go.data.mqtt.password"))
	}
}
func (m *mqtt) initConnection(tag, broker, id, user, password string) {
	c := &connection{Broker: broker, ClientId: id + "-" + generateRandHexString(4), Username: user, Password: password, Topics: make([]SubTopics, 0)}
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
	return paho.NewClient(paho.NewClientOptions().SetCleanSession(false).SetAutoReconnect(true).AddBroker(c.Broker).SetClientID(c.ClientId).SetUsername(c.Username).SetPassword(c.Password).SetOnConnectHandler(c.onConnectHandler))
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
