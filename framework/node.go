package framework

import (
	"fmt"
	"reflect"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/Exgene/dslabs-go/framework/deep"
)

// Node is implemented by pointers to structs that embed BaseNode and define
// an Init method. See the package documentation.
type Node interface {
	// Init takes any initialization steps necessary (potentially sending
	// messages and setting timers). It is called once, after the node is
	// configured and before any handler runs. Nodes must not send messages or
	// set timers in their constructors.
	Init()

	base() *BaseNode
}

// Environment is how a root Node sends messages and sets timers. It is
// provided by the test harness.
type Environment interface {
	Send(message Message, from, to Address)
	Broadcast(message Message, from Address, to []Address)
	Set(timer Timer, destination Address, minDuration, maxDuration time.Duration)
	// HandlePanic is given a value recovered from a panicking handler. It
	// returns whether the panic was consumed; if not, it is re-raised.
	HandlePanic(recovered any, stack []byte) bool
}

// Settings configures a root Node.
type Settings struct {
	// LogExceptions controls whether panics in handlers are logged.
	LogExceptions bool
}

// DefaultSettings are used for nodes that were never configured.
var DefaultSettings = Settings{LogExceptions: true}

// BaseNode holds the framework's per-node state and provides the methods
// nodes use to communicate. Embed it (by value) in every node struct and
// initialize it with NewBaseNode.
type BaseNode struct {
	address  Address         `dslabs:"hide"`
	env      Environment     `dslabs:"transient"`
	settings *Settings       `dslabs:"transient"`
	parent   Node            `dslabs:"ignore"`
	self     Node            `dslabs:"ignore"`
	subNodes map[string]Node `dslabs:"omitempty"`
}

// NewBaseNode returns a BaseNode for a node with the given address.
func NewBaseNode(address Address) BaseNode {
	if address == nil {
		panic("framework: node address must not be nil")
	}
	return BaseNode{address: address}
}

func (b *BaseNode) base() *BaseNode { return b }

// Address returns this node's address.
func (b *BaseNode) Address() Address { return b.address }

func (b *BaseNode) root() *BaseNode {
	r := b
	for r.parent != nil {
		r = r.parent.base()
	}
	return r
}

func (b *BaseNode) environment() Environment { return b.root().env }

func (b *BaseNode) nodeSettings() Settings {
	r := b.root()
	if r.settings == nil {
		return DefaultSettings
	}
	return *r.settings
}

// AddSubNode registers sub as a sub-Node of this node. sub's address must be
// a sub-address of this node's address (see NewSubAddress). The sub-Node is
// not initialized automatically: call its Init method after registering it
// (and after this node has been initialized), e.g. from this node's Init:
//
//	subAddr := framework.NewSubAddress(n.Address(), "paxos")
//	p := paxos.NewPaxosServer(subAddr, servers, app)
//	n.AddSubNode(p)
//	p.Init()
//
// Nodes should not keep references to their sub-Nodes; they should
// communicate with them through HandleMessageLocally using their addresses.
func (b *BaseNode) AddSubNode(sub Node) {
	if sub == nil {
		panic("framework: cannot add nil sub-node")
	}
	sb := sub.base()
	sa, ok := sb.address.(SubAddress)
	if !ok || sa.Parent != b.address {
		panic("framework: attempting to add sub-node with address that isn't a sub-address of this node")
	}
	if sb.env != nil {
		panic("framework: cannot configure node as sub-node; already configured as root node")
	}
	if _, exists := b.subNodes[sa.ID]; exists {
		panic("framework: node already has sub-node with id " + sa.ID)
	}
	if b.subNodes == nil {
		b.subNodes = make(map[string]Node)
	}
	if b.self == nil {
		Logf(LevelSevere, "AddSubNode called on %v before the node was configured", b.address)
	}
	sb.parent = b.self
	sb.self = sub
	sb.settings = nil
	b.subNodes[sa.ID] = sub
}

// Send sends a message to the node with the given address. The message is
// copied immediately, so later changes to data it references have no effect.
func (b *BaseNode) Send(message Message, to Address) {
	if message == nil {
		Logf(LevelSevere, "Attempting to send nil message from %v to %v, not sending", b.address, to)
		return
	}
	if to == nil {
		Logf(LevelSevere, "Attempting to send %v from %v to nil address, not sending", show{message}, b.address)
		return
	}
	env := b.environment()
	if env == nil {
		Logf(LevelSevere, "Attempting to send %v from %v to %v before node configured, not sending", show{message}, b.address, to)
		return
	}
	Logf(LevelFinest, "MessageSend(%v -> %v, %v)", b.address, to, show{message})
	env.Send(message, b.address, to)
}

// Broadcast sends a message to every address in to.
func (b *BaseNode) Broadcast(message Message, to []Address) {
	if message == nil {
		Logf(LevelSevere, "Attempting to send nil message from %v to %v, not sending", b.address, to)
		return
	}
	for _, a := range to {
		if a == nil {
			Logf(LevelSevere, "Attempting to send %v from %v to set of nodes including nil, not sending message to any recipient", show{message}, b.address)
			return
		}
	}
	env := b.environment()
	if env == nil {
		Logf(LevelSevere, "Attempting to send %v from %v to %v before node configured, not sending", show{message}, b.address, to)
		return
	}
	Logf(LevelFinest, "MessageSend(%v -> %v, %v)", b.address, to, show{message})
	env.Broadcast(message, b.address, append([]Address(nil), to...))
}

// Set sets a timer which will be redelivered to this node (to its On<Timer>
// handler) after the given duration. Once set, a timer is always delivered.
func (b *BaseNode) Set(timer Timer, d time.Duration) {
	b.SetRange(timer, d, d)
}

// SetRange sets a timer which will be redelivered after a duration chosen
// uniformly at random from [min, max].
func (b *BaseNode) SetRange(timer Timer, min, max time.Duration) {
	if min > max {
		panic("framework: minimum timer length greater than maximum timer length")
	}
	if min < time.Millisecond {
		panic("framework: minimum timer length < 1ms")
	}
	if timer == nil {
		Logf(LevelSevere, "Attempting to set nil timer for %v, not setting", b.address)
		return
	}
	env := b.environment()
	if env == nil {
		Logf(LevelSevere, "Attempting to set %v from %v before node configured, not setting", show{timer}, b.address)
		return
	}
	Logf(LevelFinest, "TimerSet(-> %v, %v)", b.address, show{timer})
	env.Set(timer, b.address, min, max)
}

// HandleMessageLocally immediately delivers a message to a node in the same
// hierarchy (this node, its parent or one of its sub-Nodes), returning the
// handler's return value if it has one. The message is NOT copied. Panics in
// the handler propagate to the caller.
func (b *BaseNode) HandleMessageLocally(message Message, destination Address) any {
	return handleMessageInternal(b.rootNode(), message, b.address, destination, false)
}

// FireTimerLocally immediately invokes this node's handler for timer, rather
// than setting the timer. The timer is not copied.
func (b *BaseNode) FireTimerLocally(timer Timer) {
	onTimerInternal(b.rootNode(), timer, b.address, false)
}

func (b *BaseNode) rootNode() Node {
	r := b.root()
	if r.self == nil {
		panic("framework: node used before being configured")
	}
	return r.self
}

// Configure sets the environment and settings of a root node. Used by the
// test harness.
func Configure(n Node, env Environment, settings Settings) {
	b := n.base()
	if b.parent != nil {
		Logf(LevelSevere, "Cannot configure node already configured as sub-node.")
		return
	}
	b.self = n
	b.env = env
	s := settings
	b.settings = &s
}

// InitNode runs the node's Init method, holding the node's lock if it has
// one. Used by the test harness.
func InitNode(n Node) {
	if l, ok := n.(sync.Locker); ok {
		l.Lock()
		defer l.Unlock()
	}
	n.Init()
}

// DeliverMessage delivers a message to the handler of the destination node
// within root's hierarchy. Panics in the handler are passed to the
// environment. Used by the test harness.
func DeliverMessage(root Node, message Message, sender, destination Address) {
	if l, ok := root.(sync.Locker); ok {
		l.Lock()
		defer l.Unlock()
	}
	handleMessageInternal(root, message, sender, destination, true)
}

// DeliverTimer delivers a timer to the handler of the destination node within
// root's hierarchy. Used by the test harness.
func DeliverTimer(root Node, timer Timer, destination Address) {
	if l, ok := root.(sync.Locker); ok {
		l.Lock()
		defer l.Unlock()
	}
	onTimerInternal(root, timer, destination, true)
}

func handleMessageInternal(root Node, message Message, sender, destination Address, handleExceptions bool) any {
	if message == nil {
		Logf(LevelSevere, "Attempting to deliver nil message from %v to %v", sender, destination)
		return nil
	}
	if destination == nil || root.base().address.RootAddress() != destination.RootAddress() {
		Logf(LevelSevere, "Attempting to deliver message with destination %v to node %v, not delivering", destination, root.base().address)
		return nil
	}
	Logf(LevelFiner, "MessageReceive(%v -> %v, %v)", sender, destination, show{message})
	return callHandler(root, destination, "Handle", message, sender, handleExceptions)
}

func onTimerInternal(root Node, timer Timer, destination Address, handleExceptions bool) {
	if timer == nil {
		Logf(LevelSevere, "Attempting to deliver nil timer to %v", destination)
		return
	}
	if destination == nil || root.base().address.RootAddress() != destination.RootAddress() {
		Logf(LevelSevere, "Attempting to deliver timer with destination %v to node %v, not delivering", destination, root.base().address)
		return
	}
	Logf(LevelFiner, "TimerReceive(-> %v, %v)", destination, show{timer})
	callHandler(root, destination, "On", timer, nil, handleExceptions)
}

type handlerKey struct {
	nodeType reflect.Type
	argType  reflect.Type
	prefix   string
}

type handlerInfo struct {
	name   string
	method reflect.Method
	found  bool
	err    string
}

var handlers sync.Map // handlerKey -> *handlerInfo

// TypeName returns the name used to look up handlers for a message or timer:
// the name of its type, ignoring one level of pointer indirection.
func TypeName(v any) string {
	t := reflect.TypeOf(v)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.Name()
}

func lookupHandler(nodeType, argType reflect.Type, prefix string) *handlerInfo {
	key := handlerKey{nodeType, argType, prefix}
	if h, ok := handlers.Load(key); ok {
		return h.(*handlerInfo)
	}
	name := argType.Name()
	if argType.Kind() == reflect.Pointer {
		name = argType.Elem().Name()
	}
	// Handlers must be exported, so unexported type names are capitalized:
	// a message of type fooMsg is handled by HandleFooMsg.
	if name != "" {
		name = strings.ToUpper(name[:1]) + name[1:]
	}
	h := &handlerInfo{name: prefix + name}
	m, ok := nodeType.MethodByName(h.name)
	switch {
	case !ok:
		h.err = fmt.Sprintf("could not find method %s on %v (handlers must be exported methods)", h.name, nodeType)
	case prefix == "Handle" && (m.Type.NumIn() != 3 || !argType.AssignableTo(m.Type.In(1)) || !reflect.TypeOf((*Address)(nil)).Elem().AssignableTo(m.Type.In(2))):
		h.err = fmt.Sprintf("method %s on %v has the wrong signature %v; expected func(%v, framework.Address)", h.name, nodeType, m.Type, argType)
	case prefix == "On" && (m.Type.NumIn() != 2 || !argType.AssignableTo(m.Type.In(1))):
		h.err = fmt.Sprintf("method %s on %v has the wrong signature %v; expected func(%v)", h.name, nodeType, m.Type, argType)
	default:
		h.method = m
		h.found = true
	}
	actual, _ := handlers.LoadOrStore(key, h)
	return actual.(*handlerInfo)
}

func callHandler(root Node, destination Address, prefix string, arg any, sender Address, handleExceptions bool) (ret any) {
	n := root
	if sa, ok := destination.(SubAddress); ok {
		var path []string
		var d Address = sa
		for {
			s, ok := d.(SubAddress)
			if !ok {
				break
			}
			path = append(path, s.ID)
			d = s.Parent
		}
		for i := len(path) - 1; i >= 0; i-- {
			next, ok := n.base().subNodes[path[i]]
			if !ok {
				Logf(LevelSevere, "Could not find sub-node %s of %v", path[i], n.base().address)
				return nil
			}
			n = next
		}
	}

	nv := reflect.ValueOf(n)
	h := lookupHandler(nv.Type(), reflect.TypeOf(arg), prefix)
	if !h.found {
		Logf(LevelSevere, "%s", h.err)
		return nil
	}

	if handleExceptions {
		defer func() {
			if p := recover(); p != nil {
				stack := debug.Stack()
				b := n.base()
				if b.nodeSettings().LogExceptions {
					Logf(LevelSevere, "Error invoking %s on %v with argument %v: %v\n%s", h.name, b.address, show{arg}, p, stack)
				}
				env := b.environment()
				if env == nil || !env.HandlePanic(p, stack) {
					panic(p)
				}
				ret = nil
			}
		}()
	}

	args := []reflect.Value{nv, reflect.ValueOf(arg)}
	if prefix == "Handle" {
		args = append(args, reflect.ValueOf(&sender).Elem())
	}
	out := h.method.Func.Call(args)
	if len(out) > 0 {
		return out[0].Interface()
	}
	return nil
}

// show defers rendering a value with deep.String until a log message is
// actually written, so disabled log levels cost nothing.
type show struct{ v any }

func (s show) String() string { return deep.String(s.v) }
